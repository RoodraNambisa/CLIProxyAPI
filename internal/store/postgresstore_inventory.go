package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/credentialweight"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/jsonsemantic"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

// List enumerates all auth records stored in PostgreSQL.
func (s *PostgresStore) List(ctx context.Context) ([]*cliproxyauth.Auth, error) {
	auths, _, err := s.ListWithReport(ctx)
	return auths, err
}

// ListWithReport reports rows skipped because their stored credential payload
// cannot be safely loaded.
func (s *PostgresStore) ListWithReport(ctx context.Context) ([]*cliproxyauth.Auth, cliproxyauth.StoreLoadReport, error) {
	report := cliproxyauth.StoreLoadReport{}
	query := fmt.Sprintf("SELECT id, content, created_at, updated_at FROM %s ORDER BY id", s.fullTableName(s.cfg.AuthTable))
	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, report, fmt.Errorf("postgres store: list auth: %w", err)
	}
	defer rows.Close()

	type listedAuthRecord struct {
		id        string
		payload   string
		createdAt time.Time
		updatedAt time.Time
	}
	records := make([]listedAuthRecord, 0, 32)
	for rows.Next() {
		record := listedAuthRecord{}
		if err = rows.Scan(&record.id, &record.payload, &record.createdAt, &record.updatedAt); err != nil {
			return nil, report, fmt.Errorf("postgres store: scan auth row: %w", err)
		}
		records = append(records, record)
	}
	if err = rows.Err(); err != nil {
		return nil, report, fmt.Errorf("postgres store: iterate auth rows: %w", err)
	}
	if err = rows.Close(); err != nil {
		return nil, report, fmt.Errorf("postgres store: close auth rows: %w", err)
	}
	report.Scanned = int64(len(records))

	auths := make([]*cliproxyauth.Auth, 0, len(records))
	for _, record := range records {
		id := record.id
		payload := record.payload
		path, errPath := s.absoluteAuthPath(id)
		if errPath != nil {
			log.WithError(errPath).Warnf("postgres store: skipping auth %s outside spool", id)
			continue
		}
		payloadData := []byte(payload)
		if cliproxyauth.IsRetiredGeminiCLIAuthFileData(payloadData) {
			current, errCurrent := s.markRetiredAuthRecordIfCurrent(ctx, id, path, payloadData)
			if errCurrent != nil {
				return nil, report, errCurrent
			}
			if !current {
				continue
			}
		}
		metadata := make(map[string]any)
		if err = json.Unmarshal(payloadData, &metadata); err != nil {
			log.WithError(err).Warnf("postgres store: skipping auth %s with invalid json", id)
			continue
		}
		if errWeight := credentialweight.ValidateMetadataJSON(payloadData); errWeight != nil {
			log.WithError(errWeight).Warn("postgres store: skipping auth with invalid weight")
			continue
		}
		provider := strings.TrimSpace(valueAsString(metadata["type"]))
		if provider == "" {
			provider = "unknown"
		}
		attr := map[string]string{"path": path}
		if email := strings.TrimSpace(valueAsString(metadata["email"])); email != "" {
			attr["email"] = email
		}
		disabled, _ := metadata["disabled"].(bool)
		status := cliproxyauth.StatusActive
		if disabled {
			status = cliproxyauth.StatusDisabled
		}
		auth := &cliproxyauth.Auth{
			ID:               normalizeAuthID(id),
			Provider:         provider,
			FileName:         normalizeAuthID(id),
			Label:            labelFor(metadata),
			Status:           status,
			Disabled:         disabled,
			Attributes:       attr,
			Metadata:         metadata,
			CreatedAt:        record.createdAt,
			UpdatedAt:        record.updatedAt,
			LastRefreshedAt:  time.Time{},
			NextRefreshAfter: time.Time{},
		}
		cliproxyauth.ApplyLifecycleRuntimeState(auth)
		cliproxyauth.ApplyFileBackedGeminiAPIKey(auth)
		if errHash := cliproxyauth.SetCanonicalSourceHashAttribute(auth); errHash != nil {
			log.WithError(errHash).Warnf("postgres store: skipping auth %s with invalid canonical metadata", id)
			continue
		}
		cliproxyauth.ApplyCustomHeadersFromMetadata(auth)
		auths = append(auths, auth)
	}
	report.Loaded = int64(len(auths))
	report.Skipped = report.Scanned - report.Loaded
	return auths, report, nil
}

// Delete removes an auth file and the corresponding database record.
func (s *PostgresStore) Delete(ctx context.Context, id string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("postgres store: id is empty"))
	}
	path, err := s.resolveDeletePath(id)
	if err != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, err)
	}
	relID, err := s.relativeAuthID(path)
	if err != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, err)
	}
	root, errRoot := os.OpenRoot(s.authDir)
	if errRoot != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("postgres store: open auth root: %w", errRoot))
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.WithError(errClose).Error("postgres store: close auth root after deletion")
		}
	}()
	return s.deleteAuthFileAtRoot(ctx, root, path, relID, "")
}

// DeleteIfSourceHashMatches deletes an auth only when its local and database generations match.
func (s *PostgresStore) DeleteIfSourceHashMatches(ctx context.Context, id, expectedSourceHash string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("postgres store: id is empty"))
	}
	expectedSourceHash = strings.TrimSpace(expectedSourceHash)
	if expectedSourceHash == "" {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errors.New("postgres store: expected source hash is empty"))
	}
	path, errPath := s.resolveDeletePath(id)
	if errPath != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errPath)
	}
	relID, errRel := s.relativeAuthID(path)
	if errRel != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errRel)
	}
	root, errRoot := os.OpenRoot(s.authDir)
	if errRoot != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("postgres store: open auth root: %w", errRoot))
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.WithError(errClose).Error("postgres store: close auth root after conditional deletion")
		}
	}()
	return s.deleteAuthFileAtRoot(ctx, root, path, relID, expectedSourceHash)
}

// FinalizeAuthFileDeletion removes the database row after a caller has already
// removed the local mirror file through a stable filesystem root.
func (s *PostgresStore) FinalizeAuthFileDeletion(ctx context.Context, id string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return fmt.Errorf("postgres store: id is empty")
	}
	root, errRoot := os.OpenRoot(s.authDir)
	if errRoot != nil {
		return fmt.Errorf("postgres store: open auth root for finalized deletion: %w", errRoot)
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.WithError(errClose).Error("postgres store: close auth root after finalized deletion")
		}
	}()
	s.mu.Lock()
	defer s.mu.Unlock()
	unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(ctx, root)
	if errMutationLock != nil {
		return fmt.Errorf("postgres store: lock auth root for finalized deletion: %w", errMutationLock)
	}
	defer func() {
		if errUnlock := unlockRootMutation(); errUnlock != nil {
			log.WithError(errUnlock).Error("postgres store: unlock auth root after finalized deletion")
		}
	}()
	path, err := s.resolveDeletePath(id)
	if err != nil {
		return err
	}
	unlockPath, errPathLock := authfileguard.LockContext(ctx, path)
	if errPathLock != nil {
		return fmt.Errorf("postgres store: lock auth path for finalized deletion: %w", errPathLock)
	}
	defer unlockPath()
	retiredSnapshot := authfileguard.CaptureRetired(path)
	relID, err := s.relativeAuthID(path)
	if err != nil {
		return err
	}
	if errDelete := s.deleteRetiredAuthRecord(ctx, relID); errDelete != nil {
		return errDelete
	}
	authfileguard.ClearRetiredSnapshot(retiredSnapshot)
	return nil
}

// DeleteAuthFileAtRoot removes the local mirror and database row while
// serializing against concurrent saves.
func (s *PostgresStore) DeleteAuthFileAtRoot(ctx context.Context, root *os.Root, id string) error {
	if root == nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("postgres store: root is nil"))
	}
	path, errPath := s.absoluteAuthPath(id)
	if errPath != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errPath)
	}
	relID, errRel := s.relativeAuthID(path)
	if errRel != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errRel)
	}
	return s.deleteAuthFileAtRoot(ctx, root, path, relID, "")
}

// DeleteAuthFileAtRootIfSourceHashMatches removes a managed auth only when its generation matches.
func (s *PostgresStore) DeleteAuthFileAtRootIfSourceHashMatches(ctx context.Context, root *os.Root, id, expectedSourceHash string) error {
	if root == nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("postgres store: root is nil"))
	}
	expectedSourceHash = strings.TrimSpace(expectedSourceHash)
	if expectedSourceHash == "" {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errors.New("postgres store: expected source hash is empty"))
	}
	path, errPath := s.absoluteAuthPath(id)
	if errPath != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errPath)
	}
	relID, errRel := s.relativeAuthID(path)
	if errRel != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errRel)
	}
	return s.deleteAuthFileAtRoot(ctx, root, path, relID, expectedSourceHash)
}

func (s *PostgresStore) deleteAuthFileAtRoot(ctx context.Context, root *os.Root, path, relID, expectedSourceHash string) (resultErr error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	unlockRootMutation, errMutationLock := s.acquireRootMutation(ctx, root)
	if errMutationLock != nil {
		return cliproxyauth.NewDeleteOutcomeError(
			cliproxyauth.DeleteOutcomeRolledBack,
			fmt.Errorf("postgres store: lock auth root for deletion: %w", errMutationLock),
		)
	}
	defer func() {
		resultErr = joinAuthDeleteParentClose(resultErr, unlockRootMutation())
	}()
	unlockPath, errPathLock := authfileguard.LockContext(ctx, path)
	if errPathLock != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("postgres store: lock auth path for deletion: %w", errPathLock))
	}
	defer unlockPath()
	retiredSnapshot := authfileguard.CaptureRetired(path)
	rootName := filepath.FromSlash(relID)
	if errMkdir := mkdirAuthDirectoriesAtRoot(root, filepath.Dir(rootName), 0o700); errMkdir != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("postgres store: create auth target parent for deletion: %w", errMkdir))
	}
	unlockTarget, errTargetLock := s.acquireRootTarget(ctx, root, rootName)
	if errTargetLock != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("postgres store: lock persistent auth target for deletion: %w", errTargetLock))
	}
	defer func() {
		resultErr = joinAuthDeleteParentClose(resultErr, unlockTarget())
	}()
	tx, errTx := s.beginAuthRecordMutation(ctx, relID)
	if errTx != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errTx)
	}
	defer rollbackAuthRecordMutation(tx)
	originalData, originalRevision, originalExists, errOriginal := s.readAuthRecordGenerationTx(ctx, tx, relID)
	if errOriginal != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errOriginal)
	}
	if errDelete := s.deleteAuthRecordTx(ctx, tx, relID); errDelete != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errDelete)
	}
	remoteIdentity := "missing"
	if originalExists {
		remoteIdentity = originalRevision
	}
	localSnapshot, errLocalSnapshot := captureAuthFileSnapshot(root, rootName)
	if errLocalSnapshot != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errLocalSnapshot)
	}
	if expectedSourceHash != "" {
		if !cliproxyauth.SourceHashMatchesBytes(expectedSourceHash, localSnapshot.data) ||
			!originalExists ||
			!cliproxyauth.SourceHashMatchesBytes(expectedSourceHash, originalData) {
			return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, authfileguard.ErrPersistGenerationStale)
		}
	}
	deleteCtx, prepareDelete, clearDelete := durableAuthDelete(
		ctx,
		s.configPath,
		s.authDir,
		path,
		localSnapshot.data,
		"postgres:"+relID,
		remoteIdentity,
		true,
		originalExists,
		originalData,
	)
	errDelete := deleteAuthFileTransactionTargetLockedContext(
		ctx,
		root,
		rootName,
		func(original authFileSnapshot) error {
			if !sameAuthFileGeneration(original, localSnapshot) {
				return authfileguard.ErrPersistGenerationStale
			}
			return prepareDelete()
		},
		func() error {
			if errCommit := tx.Commit(); errCommit != nil {
				return fmt.Errorf("postgres store: commit auth record deletion: %w", errCommit)
			}
			return nil
		},
		func() (authDeleteProbeState, error) {
			return probeAuthDeleteResult(deleteCtx, func(probeCtx context.Context) (authDeleteProbeState, error) {
				currentData, currentRevision, currentExists, errRead := s.readAuthRecordGeneration(probeCtx, relID)
				if errRead != nil {
					return authDeleteProbeOriginal, errRead
				}
				if !currentExists {
					return authDeleteProbeAbsent, nil
				}
				if originalExists && currentRevision == originalRevision && jsonsemantic.Equal(currentData, originalData) {
					return authDeleteProbeOriginal, nil
				}
				return authDeleteProbeReplaced, nil
			})
		},
	)
	errDelete = finishDurableAuthDelete(errDelete, clearDelete)
	if deleteOutcomeIsCommitted(errDelete) {
		authfileguard.ClearRetiredSnapshot(retiredSnapshot)
	}
	return errDelete
}
