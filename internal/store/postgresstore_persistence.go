package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/jsonsemantic"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

// PersistAuthFiles stores the provided auth file changes in PostgreSQL.
func (s *PostgresStore) PersistAuthFiles(ctx context.Context, _ string, paths ...string) error {
	if len(paths) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cleanAuthDir := filepath.Clean(s.authDir)
	authRoot, errAuthRoot := os.OpenRoot(cleanAuthDir)
	if errAuthRoot != nil {
		return fmt.Errorf("postgres store: open auth root for persistence: %w", errAuthRoot)
	}
	defer func() {
		if errClose := authRoot.Close(); errClose != nil {
			log.WithError(errClose).Error("postgres store: close auth root after persistence")
		}
	}()
	unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(ctx, authRoot)
	if errMutationLock != nil {
		return fmt.Errorf("postgres store: lock auth root for persistence: %w", errMutationLock)
	}
	defer func() {
		if errUnlock := unlockRootMutation(); errUnlock != nil {
			log.WithError(errUnlock).Error("postgres store: unlock auth root after persistence")
		}
	}()
	for _, p := range paths {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			continue
		}
		relID, err := s.relativeAuthID(trimmed)
		if err != nil {
			// Attempt to resolve absolute path under authDir.
			abs := trimmed
			if !filepath.IsAbs(abs) {
				abs = filepath.Join(s.authDir, trimmed)
			}
			relID, err = s.relativeAuthID(abs)
			if err != nil {
				log.WithError(err).Warnf("postgres store: ignoring auth path %s", trimmed)
				continue
			}
		}
		path, errPath := s.absoluteAuthPath(relID)
		if errPath != nil {
			return errPath
		}
		unlockPath, errPathLock := authfileguard.LockContext(ctx, path)
		if errPathLock != nil {
			return fmt.Errorf("postgres store: lock auth path for persistence: %w", errPathLock)
		}
		snapshotPath := filepath.FromSlash(relID)
		if errMkdir := mkdirAuthDirectoriesAtRoot(authRoot, filepath.Dir(snapshotPath), 0o700); errMkdir != nil {
			unlockPath()
			return fmt.Errorf("postgres store: create auth target parent for persistence: %w", errMkdir)
		}
		unlockTarget, errTargetLock := authfileguard.LockRootTargetContext(ctx, authRoot, snapshotPath)
		if errTargetLock != nil {
			unlockPath()
			return fmt.Errorf("postgres store: lock persistent auth target for persistence: %w", errTargetLock)
		}
		errSnapshot := s.persistAuthFileSnapshot(ctx, authRoot, snapshotPath, path, relID)
		errSnapshot = errors.Join(errSnapshot, unlockTarget())
		unlockPath()
		if errSnapshot != nil {
			return errSnapshot
		}
	}
	return nil
}

func (s *PostgresStore) persistAuthFileSnapshot(ctx context.Context, root *os.Root, snapshotPath, path, relID string) error {
	retiredSnapshot := authfileguard.CaptureRetired(path)
	tx, errTx := s.beginAuthRecordMutation(ctx, relID)
	if errTx != nil {
		return errTx
	}
	defer rollbackAuthRecordMutation(tx)

	remoteData, remoteRevision, remoteExists, errRemote := s.readAuthRecordGenerationTx(ctx, tx, relID)
	if errRemote != nil {
		return errRemote
	}
	snapshot, errSnapshot := captureAuthFileSnapshot(root, snapshotPath)
	if errSnapshot == nil {
		errSnapshot = authfileguard.ValidatePersistSnapshot(ctx, snapshot.data, snapshot.exists)
	}
	if errSnapshot == nil {
		errSnapshot = snapshot.rejectRetiredGeminiCLIAuthPersistence()
	}
	if errors.Is(errSnapshot, cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly) {
		authfileguard.MarkRetired(path)
		if remoteExists && !cliproxyauth.IsRetiredGeminiCLIAuthFileData(remoteData) {
			return removeAuthFileAtRootTransactionTargetLockedContext(ctx, root, snapshotPath)
		}
		return errSnapshot
	}
	if errSnapshot != nil {
		return errSnapshot
	}
	if snapshot.exists && cliproxyauth.IsRetiredGeminiCLIAuthFileData(remoteData) {
		authfileguard.MarkRetired(path)
		return fmt.Errorf("postgres store: %w", cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly)
	}
	deleteMutation := !snapshot.exists || len(snapshot.data) == 0
	persistedRevision := ""
	if deleteMutation {
		if !remoteExists && authfileguard.DeleteGenerationFromContext(ctx) != nil {
			// Absence is terminal: no backend row remains to compare or delete.
			authfileguard.ClearRetiredSnapshot(retiredSnapshot)
			return nil
		}
		identity := "missing"
		if remoteExists {
			identity = remoteRevision
		}
		switch matchExpectedAuthDeleteGeneration(ctx, "postgres:"+relID, identity, true, remoteData) {
		case authDeleteGenerationUncertain:
			return authfileguard.ErrDeleteGenerationUncertain
		case authDeleteGenerationReplaced:
			if remoteExists {
				if errRestore := writeAuthFileAtomicallyAtRootTransactionTargetLockedContext(ctx, root, snapshotPath, remoteData, &snapshot); errRestore != nil {
					return fmt.Errorf("postgres store: restore remote auth replacement %s: %w", relID, errRestore)
				}
			}
			if !remoteExists || !cliproxyauth.IsRetiredGeminiCLIAuthFileData(remoteData) {
				authfileguard.ClearRetiredSnapshot(retiredSnapshot)
			}
			return nil
		}
		if errDelete := s.deleteAuthRecordTx(ctx, tx, relID); errDelete != nil {
			return errDelete
		}
	} else {
		if errPersist := s.persistAuth(ctx, tx, relID, snapshot.data); errPersist != nil {
			if errors.Is(errPersist, cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly) {
				authfileguard.MarkRetired(path)
			}
			return errPersist
		}
		persistedData, revision, exists, errPersisted := s.readAuthRecordGenerationTx(ctx, tx, relID)
		if errPersisted != nil {
			return errPersisted
		}
		if !exists || !jsonsemantic.Equal(persistedData, snapshot.data) {
			return errors.New("postgres store: persisted auth generation is missing or changed")
		}
		persistedRevision = revision
	}
	if errCommit := tx.Commit(); errCommit != nil {
		commitErr := fmt.Errorf("postgres store: commit auth record persistence: %w", errCommit)
		currentData, currentRevision, currentExists, errProbe := s.readAuthRecordGeneration(ctx, relID)
		if errProbe != nil {
			return errors.Join(commitErr, fmt.Errorf("postgres store: verify auth persistence: %w", errProbe))
		}
		if deleteMutation {
			if !currentExists {
				authfileguard.ClearRetiredSnapshot(retiredSnapshot)
				return nil
			}
			if remoteExists && currentRevision == remoteRevision && jsonsemantic.Equal(currentData, remoteData) {
				return commitErr
			}
			return errors.Join(commitErr, authfileguard.ErrDeleteGenerationUncertain)
		}
		if currentExists && currentRevision == persistedRevision && jsonsemantic.Equal(currentData, snapshot.data) {
			return nil
		}
		return commitErr
	}
	if deleteMutation {
		authfileguard.ClearRetiredSnapshot(retiredSnapshot)
	}
	return nil
}

// PersistConfig uploads one validated configuration snapshot.
func (s *PostgresStore) PersistConfig(ctx context.Context) error {
	if err := s.configMirror.persist(ctx, s.configPath, s); err != nil {
		return fmt.Errorf("postgres store: persist configuration: %w", err)
	}
	return nil
}

func (s *PostgresStore) syncConfigFromDatabase(ctx context.Context, exampleConfigPath string) error {
	if err := s.configMirror.sync(ctx, s.configPath, exampleConfigPath, s); err != nil {
		return fmt.Errorf("postgres store: synchronize configuration: %w", err)
	}
	return nil
}

func (s *PostgresStore) readConfigVersion(ctx context.Context) (*remoteConfigVersion, error) {
	query := fmt.Sprintf("SELECT content FROM %s WHERE id = $1", s.fullTableName(s.cfg.ConfigTable))
	var content []byte
	err := s.db.QueryRowContext(ctx, query, defaultConfigKey).Scan(&content)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.Join(errors.New("cannot read configuration row"), ctx.Err())
	}
	return &remoteConfigVersion{data: content}, nil
}

// The existing TEXT column preserves all UTF-8 line endings. A bytewise
// comparison also detects comment-only and trailing-document-only changes.
func (s *PostgresStore) writeConfigVersion(ctx context.Context, previous *remoteConfigVersion, data []byte) (*remoteConfigVersion, error) {
	if !utf8.Valid(data) || bytes.IndexByte(data, 0) >= 0 {
		return nil, fmt.Errorf("%w: PostgreSQL TEXT requires UTF-8 configuration without NUL bytes", errConfigUploadRejected)
	}
	table := s.fullTableName(s.cfg.ConfigTable)
	var result sql.Result
	var err error
	if previous == nil {
		query := fmt.Sprintf("INSERT INTO %s (id,content,created_at,updated_at) VALUES ($1,$2,NOW(),NOW()) ON CONFLICT (id) DO NOTHING", table)
		result, err = s.db.ExecContext(ctx, query, defaultConfigKey, string(data))
	} else {
		query := fmt.Sprintf("UPDATE %s SET content = $2, updated_at = NOW() WHERE id = $1 AND content COLLATE \"C\" = $3", table)
		result, err = s.db.ExecContext(ctx, query, defaultConfigKey, string(data), string(previous.data))
	}
	if err != nil {
		return nil, errors.Join(errors.New("cannot write configuration row"), ctx.Err())
	}
	n, err := result.RowsAffected()
	if err != nil {
		return nil, errors.New("configuration write outcome unknown")
	}
	if n != 1 {
		return nil, errRemoteConfigChanged
	}
	return &remoteConfigVersion{data: data}, nil
}

// syncAuthFromDatabase populates the local auth directory from PostgreSQL data.
func (s *PostgresStore) syncAuthFromDatabase(ctx context.Context) error {
	if err := os.MkdirAll(s.authDir, 0o700); err != nil {
		return fmt.Errorf("postgres store: create auth directory: %w", err)
	}
	root, errRoot := os.OpenRoot(s.authDir)
	if errRoot != nil {
		return fmt.Errorf("postgres store: open auth mirror root: %w", errRoot)
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.WithError(errClose).Error("postgres store: close auth mirror root after sync")
		}
	}()
	s.mu.Lock()
	defer s.mu.Unlock()
	unlockRootRebuild, errRebuildLock := authfileguard.LockRootRebuildContext(ctx, root)
	if errRebuildLock != nil {
		return fmt.Errorf("postgres store: lock auth root for sync: %w", errRebuildLock)
	}
	defer func() {
		if errUnlock := unlockRootRebuild(); errUnlock != nil {
			log.WithError(errUnlock).Error("postgres store: unlock auth root after sync")
		}
	}()

	query := fmt.Sprintf("SELECT id, content FROM %s", s.fullTableName(s.cfg.AuthTable))
	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return fmt.Errorf("postgres store: load auth from database: %w", err)
	}
	defer rows.Close()

	if err = clearAuthDirectoryAtRootLocked(root); err != nil {
		return fmt.Errorf("postgres store: reset auth directory: %w", err)
	}

	for rows.Next() {
		var (
			id      string
			payload string
		)
		if err = rows.Scan(&id, &payload); err != nil {
			return fmt.Errorf("postgres store: scan auth row: %w", err)
		}
		path, errPath := s.absoluteAuthPath(id)
		if errPath != nil {
			log.WithError(errPath).Warnf("postgres store: skipping auth %s outside spool", id)
			continue
		}
		relID, errRelative := s.relativeAuthID(path)
		if errRelative != nil {
			log.WithError(errRelative).Warnf("postgres store: skipping auth %s outside spool", id)
			continue
		}
		relativePath := filepath.FromSlash(relID)
		if errReserved := rejectReservedAuthLockPath(relativePath); errReserved != nil {
			log.WithError(errReserved).Warnf("postgres store: skipping reserved auth path %s", id)
			continue
		}
		if err = mkdirAuthDirectoriesAtRoot(root, filepath.Dir(relativePath), 0o700); err != nil {
			return fmt.Errorf("postgres store: create auth subdir: %w", err)
		}
		localSnapshot, errSnapshot := captureAuthFileSnapshot(root, relativePath)
		if errSnapshot != nil {
			return fmt.Errorf("postgres store: inspect auth file before sync: %w", errSnapshot)
		}
		if err = writeAuthMirrorFileAtomicallyAtRootLockedContext(ctx, root, relativePath, []byte(payload), &localSnapshot); err != nil {
			return fmt.Errorf("postgres store: write auth file: %w", err)
		}
	}
	if err = rows.Err(); err != nil {
		return fmt.Errorf("postgres store: iterate auth rows: %w", err)
	}
	return nil
}

func (s *PostgresStore) upsertAuthRecord(ctx context.Context, tx *sql.Tx, relID, path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("postgres store: read auth file: %w", err)
	}
	if len(data) == 0 {
		query := fmt.Sprintf("DELETE FROM %s WHERE id = $1", s.fullTableName(s.cfg.AuthTable))
		if _, errDelete := tx.ExecContext(ctx, query, relID); errDelete != nil {
			return fmt.Errorf("postgres store: delete auth record: %w", errDelete)
		}
		return nil
	}
	return s.persistAuth(ctx, tx, relID, data)
}

func (s *PostgresStore) persistAuth(ctx context.Context, tx *sql.Tx, relID string, data []byte) error {
	jsonPayload := json.RawMessage(data)
	query := fmt.Sprintf(`
		INSERT INTO %s AS current_auth (id, content, auth_revision, created_at, updated_at)
		VALUES ($1, $2, $3, NOW(), NOW())
			ON CONFLICT (id)
			DO UPDATE SET content = EXCLUDED.content, auth_revision = EXCLUDED.auth_revision, updated_at = NOW()
			WHERE lower(btrim(COALESCE(current_auth.content ->> 'type', ''))) <> 'gemini-cli'
			  AND (
				lower(btrim(COALESCE(current_auth.content ->> 'type', ''))) <> 'gemini'
				OR (
					jsonb_typeof(current_auth.content -> 'api_key') = 'string'
					AND regexp_replace(COALESCE(current_auth.content ->> 'api_key', ''), '^[[:space:]]+|[[:space:]]+$', '', 'g') <> ''
				)
			  )
	`, s.fullTableName(s.cfg.AuthTable))
	result, errExec := tx.ExecContext(ctx, query, relID, jsonPayload, uuid.NewString())
	if errExec != nil {
		return fmt.Errorf("postgres store: upsert auth record: %w", errExec)
	}
	rowsAffected, errRows := result.RowsAffected()
	if errRows != nil {
		return fmt.Errorf("postgres store: inspect auth upsert result: %w", errRows)
	}
	switch rowsAffected {
	case 1:
		return nil
	case 0:
		return fmt.Errorf("postgres store: %w", cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly)
	default:
		return fmt.Errorf("postgres store: auth upsert affected %d rows, want 1", rowsAffected)
	}
}

func (s *PostgresStore) insertAuthIfAbsent(ctx context.Context, tx *sql.Tx, relID string, data []byte) error {
	jsonPayload := json.RawMessage(data)
	query := fmt.Sprintf(`
		INSERT INTO %s (id, content, auth_revision, created_at, updated_at)
		VALUES ($1, $2, $3, NOW(), NOW())
		ON CONFLICT (id) DO NOTHING
	`, s.fullTableName(s.cfg.AuthTable))
	result, errExec := tx.ExecContext(ctx, query, relID, jsonPayload, uuid.NewString())
	if errExec != nil {
		return fmt.Errorf("postgres store: insert auth record: %w", errExec)
	}
	rowsAffected, errRows := result.RowsAffected()
	if errRows != nil {
		return fmt.Errorf("postgres store: inspect auth insert result: %w", errRows)
	}
	switch rowsAffected {
	case 1:
		return nil
	case 0:
		return cliproxyauth.ErrAuthAlreadyExists
	default:
		return fmt.Errorf("postgres store: auth insert affected %d rows, want 1", rowsAffected)
	}
}

func (s *PostgresStore) beginAuthRecordMutation(ctx context.Context, relID string) (*sql.Tx, error) {
	tx, errBegin := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if errBegin != nil {
		return nil, fmt.Errorf("postgres store: begin auth record transaction: %w", errBegin)
	}
	if _, errLock := tx.ExecContext(ctx, authRecordAdvisoryLockQuery, s.fullTableName(s.cfg.AuthTable), relID); errLock != nil {
		rollbackAuthRecordMutation(tx)
		return nil, fmt.Errorf("postgres store: lock auth record: %w", errLock)
	}
	return tx, nil
}

func rollbackAuthRecordMutation(tx *sql.Tx) {
	if tx == nil {
		return
	}
	if errRollback := tx.Rollback(); errRollback != nil && !errors.Is(errRollback, sql.ErrTxDone) {
		log.WithError(errRollback).Error("postgres store: rollback auth record transaction")
	}
}

func (s *PostgresStore) deleteAuthRecord(ctx context.Context, relID string) error {
	tx, errTx := s.beginAuthRecordMutation(ctx, relID)
	if errTx != nil {
		return errTx
	}
	defer rollbackAuthRecordMutation(tx)
	if errDelete := s.deleteAuthRecordTx(ctx, tx, relID); errDelete != nil {
		return errDelete
	}
	if errCommit := tx.Commit(); errCommit != nil {
		return fmt.Errorf("postgres store: commit auth record deletion: %w", errCommit)
	}
	return nil
}

func (s *PostgresStore) deleteAuthRecordTx(ctx context.Context, tx *sql.Tx, relID string) error {
	query := fmt.Sprintf("DELETE FROM %s WHERE id = $1", s.fullTableName(s.cfg.AuthTable))
	if _, err := tx.ExecContext(ctx, query, relID); err != nil {
		return fmt.Errorf("postgres store: delete auth record: %w", err)
	}
	return nil
}

func (s *PostgresStore) deleteRetiredAuthRecord(ctx context.Context, relID string) error {
	tx, errTx := s.beginAuthRecordMutation(ctx, relID)
	if errTx != nil {
		return errTx
	}
	defer rollbackAuthRecordMutation(tx)
	data, revision, exists, errRead := s.readAuthRecordGenerationTx(ctx, tx, relID)
	if errRead != nil {
		return errRead
	}
	if !exists {
		return nil
	}
	if !cliproxyauth.IsRetiredGeminiCLIAuthFileData(data) {
		return nil
	}
	switch matchExpectedAuthDeleteGeneration(ctx, "postgres:"+relID, revision, true, data) {
	case authDeleteGenerationUncertain, authDeleteGenerationReplaced:
		return authfileguard.ErrDeleteGenerationUncertain
	}
	if errDelete := s.deleteAuthRecordTx(ctx, tx, relID); errDelete != nil {
		return errDelete
	}
	if errCommit := tx.Commit(); errCommit != nil {
		commitErr := fmt.Errorf("postgres store: commit retired auth deletion: %w", errCommit)
		currentData, currentRevision, currentExists, errProbe := s.readAuthRecordGeneration(ctx, relID)
		if errProbe != nil {
			return errors.Join(commitErr, fmt.Errorf("postgres store: verify retired auth deletion: %w", errProbe))
		}
		if !currentExists || !cliproxyauth.IsRetiredGeminiCLIAuthFileData(currentData) {
			return nil
		}
		if currentRevision == revision && jsonsemantic.Equal(currentData, data) {
			return commitErr
		}
		return errors.Join(commitErr, authfileguard.ErrDeleteGenerationUncertain)
	}
	return nil
}

func (s *PostgresStore) readAuthRecordGeneration(ctx context.Context, relID string) ([]byte, string, bool, error) {
	query := fmt.Sprintf("SELECT content, auth_revision FROM %s WHERE id = $1", s.fullTableName(s.cfg.AuthTable))
	var data []byte
	var revision string
	if err := s.db.QueryRowContext(ctx, query, relID).Scan(&data, &revision); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, "", false, nil
		}
		return nil, "", false, fmt.Errorf("postgres store: inspect auth record generation: %w", err)
	}
	return data, strings.TrimSpace(revision), true, nil
}

func (s *PostgresStore) readAuthRecordDataTx(ctx context.Context, tx *sql.Tx, relID string) ([]byte, bool, error) {
	query := fmt.Sprintf("SELECT content FROM %s WHERE id = $1 FOR UPDATE", s.fullTableName(s.cfg.AuthTable))
	var data []byte
	if err := tx.QueryRowContext(ctx, query, relID).Scan(&data); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("postgres store: inspect auth record for deletion: %w", err)
	}
	return data, true, nil
}

func (s *PostgresStore) readAuthRecordGenerationTx(ctx context.Context, tx *sql.Tx, relID string) ([]byte, string, bool, error) {
	query := fmt.Sprintf("SELECT content, auth_revision FROM %s WHERE id = $1 FOR UPDATE", s.fullTableName(s.cfg.AuthTable))
	var data []byte
	var revision string
	if err := tx.QueryRowContext(ctx, query, relID).Scan(&data, &revision); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, "", false, nil
		}
		return nil, "", false, fmt.Errorf("postgres store: inspect auth record generation: %w", err)
	}
	return data, strings.TrimSpace(revision), true, nil
}

func (s *PostgresStore) markRetiredAuthRecordIfCurrent(ctx context.Context, relID, path string, listedData []byte) (bool, error) {
	unlockPath, errPathLock := authfileguard.LockContext(ctx, path)
	if errPathLock != nil {
		return false, fmt.Errorf("postgres store: lock retired auth path: %w", errPathLock)
	}
	defer unlockPath()

	tx, errTx := s.beginAuthRecordMutation(ctx, relID)
	if errTx != nil {
		return false, errTx
	}
	defer rollbackAuthRecordMutation(tx)
	currentData, _, exists, errCurrent := s.readAuthRecordGenerationTx(ctx, tx, relID)
	if errCurrent != nil {
		return false, errCurrent
	}
	if !exists || !jsonsemantic.Equal(listedData, currentData) || !cliproxyauth.IsRetiredGeminiCLIAuthFileData(currentData) {
		return false, nil
	}
	// Publish the in-process marker while the row generation remains locked.
	// A supported replacement must first delete this retired generation, which
	// clears the marker through the same serialized mutation path.
	marker, created := authfileguard.MarkRetired(path)
	if errCommit := tx.Commit(); errCommit != nil {
		if created {
			authfileguard.ClearRetiredSnapshot(marker)
		}
		return false, fmt.Errorf("postgres store: commit retired auth revalidation: %w", errCommit)
	}
	return true, nil
}

func (s *PostgresStore) resolveAuthPath(auth *cliproxyauth.Auth) (string, error) {
	if auth == nil {
		return "", fmt.Errorf("postgres store: auth is nil")
	}
	if auth.Attributes != nil {
		if p := strings.TrimSpace(auth.Attributes["path"]); p != "" {
			return p, nil
		}
	}
	if fileName := strings.TrimSpace(auth.FileName); fileName != "" {
		if filepath.IsAbs(fileName) {
			return fileName, nil
		}
		return filepath.Join(s.authDir, fileName), nil
	}
	if auth.ID == "" {
		return "", fmt.Errorf("postgres store: missing id")
	}
	if filepath.IsAbs(auth.ID) {
		return auth.ID, nil
	}
	return filepath.Join(s.authDir, filepath.FromSlash(auth.ID)), nil
}

func (s *PostgresStore) resolveDeletePath(id string) (string, error) {
	path := filepath.FromSlash(id)
	if filepath.IsAbs(path) {
		return filepath.Clean(path), nil
	}
	return filepath.Join(s.authDir, path), nil
}

func (s *PostgresStore) relativeAuthID(path string) (string, error) {
	if s == nil {
		return "", fmt.Errorf("postgres store: store not initialized")
	}
	if !filepath.IsAbs(path) {
		path = filepath.Join(s.authDir, path)
	}
	clean := filepath.Clean(path)
	rel, err := filepath.Rel(s.authDir, clean)
	if err != nil {
		return "", fmt.Errorf("postgres store: compute relative path: %w", err)
	}
	if strings.HasPrefix(rel, "..") {
		return "", fmt.Errorf("postgres store: path %s outside managed directory", path)
	}
	if errReserved := rejectReservedAuthLockPath(rel); errReserved != nil {
		return "", fmt.Errorf("postgres store: %w", errReserved)
	}
	return filepath.ToSlash(rel), nil
}

func (s *PostgresStore) absoluteAuthPath(id string) (string, error) {
	if s == nil {
		return "", fmt.Errorf("postgres store: store not initialized")
	}
	clean := filepath.Clean(filepath.FromSlash(id))
	if strings.HasPrefix(clean, "..") {
		return "", fmt.Errorf("postgres store: invalid auth identifier %s", id)
	}
	path := filepath.Join(s.authDir, clean)
	rel, err := filepath.Rel(s.authDir, path)
	if err != nil {
		return "", err
	}
	if strings.HasPrefix(rel, "..") {
		return "", fmt.Errorf("postgres store: resolved auth path escapes auth directory")
	}
	if errReserved := rejectReservedAuthLockPath(rel); errReserved != nil {
		return "", fmt.Errorf("postgres store: %w", errReserved)
	}
	return path, nil
}

func (s *PostgresStore) fullTableName(name string) string {
	if strings.TrimSpace(s.cfg.Schema) == "" {
		return quoteIdentifier(name)
	}
	return quoteIdentifier(s.cfg.Schema) + "." + quoteIdentifier(name)
}

func quoteIdentifier(identifier string) string {
	replaced := strings.ReplaceAll(identifier, "\"", "\"\"")
	return "\"" + replaced + "\""
}

func valueAsString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case fmt.Stringer:
		return t.String()
	default:
		return ""
	}
}

func labelFor(metadata map[string]any) string {
	if metadata == nil {
		return ""
	}
	if v := strings.TrimSpace(valueAsString(metadata["label"])); v != "" {
		return v
	}
	if v := strings.TrimSpace(valueAsString(metadata["email"])); v != "" {
		return v
	}
	if v := strings.TrimSpace(valueAsString(metadata["project_id"])); v != "" {
		return v
	}
	return ""
}

func normalizeAuthID(id string) string {
	return filepath.ToSlash(filepath.Clean(id))
}
