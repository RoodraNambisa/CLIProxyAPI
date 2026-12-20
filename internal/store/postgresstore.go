package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/jsonsemantic"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

const (
	defaultConfigTable          = "config_store"
	defaultAuthTable            = "auth_store"
	defaultConfigKey            = "config"
	authRecordAdvisoryLockQuery = "SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))"
)

// PostgresStoreConfig captures configuration required to initialize a Postgres-backed store.
type PostgresStoreConfig struct {
	DSN         string
	Schema      string
	ConfigTable string
	AuthTable   string
	SpoolDir    string
}

// PostgresStore persists configuration and authentication metadata using PostgreSQL as backend
// while mirroring data to a local workspace so existing file-based workflows continue to operate.
type PostgresStore struct {
	db               *sql.DB
	cfg              PostgresStoreConfig
	spoolRoot        string
	configPath       string
	configMirror     configMirror
	authDir          string
	mu               sync.Mutex
	lockRootMutation func(context.Context, *os.Root) (func() error, error)
	lockRootTarget   func(context.Context, *os.Root, string) (func() error, error)
}

func (s *PostgresStore) acquireRootMutation(ctx context.Context, root *os.Root) (func() error, error) {
	if s != nil && s.lockRootMutation != nil {
		return s.lockRootMutation(ctx, root)
	}
	return authfileguard.LockRootMutationContext(ctx, root)
}

func (s *PostgresStore) acquireRootTarget(ctx context.Context, root *os.Root, relativePath string) (func() error, error) {
	if s != nil && s.lockRootTarget != nil {
		return s.lockRootTarget(ctx, root, relativePath)
	}
	return authfileguard.LockRootTargetContext(ctx, root, relativePath)
}

// NewPostgresStore establishes a connection to PostgreSQL and prepares the local workspace.
func NewPostgresStore(ctx context.Context, cfg PostgresStoreConfig) (*PostgresStore, error) {
	trimmedDSN := strings.TrimSpace(cfg.DSN)
	if trimmedDSN == "" {
		return nil, fmt.Errorf("postgres store: DSN is required")
	}
	cfg.DSN = trimmedDSN
	if cfg.ConfigTable == "" {
		cfg.ConfigTable = defaultConfigTable
	}
	if cfg.AuthTable == "" {
		cfg.AuthTable = defaultAuthTable
	}

	spoolRoot := strings.TrimSpace(cfg.SpoolDir)
	if spoolRoot == "" {
		if cwd, err := os.Getwd(); err == nil {
			spoolRoot = filepath.Join(cwd, "pgstore")
		} else {
			spoolRoot = filepath.Join(os.TempDir(), "pgstore")
		}
	}
	absSpool, err := filepath.Abs(spoolRoot)
	if err != nil {
		return nil, fmt.Errorf("postgres store: resolve spool directory: %w", err)
	}
	configDir := filepath.Join(absSpool, "config")
	authDir := filepath.Join(absSpool, "auths")
	if err = os.MkdirAll(configDir, 0o700); err != nil {
		return nil, fmt.Errorf("postgres store: create config directory: %w", err)
	}
	if err = os.MkdirAll(authDir, 0o700); err != nil {
		return nil, fmt.Errorf("postgres store: create auth directory: %w", err)
	}

	db, err := sql.Open("pgx", cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("postgres store: open database connection: %w", err)
	}
	if err = db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("postgres store: ping database: %w", err)
	}

	store := &PostgresStore{
		db:         db,
		cfg:        cfg,
		spoolRoot:  absSpool,
		configPath: filepath.Join(configDir, "config.yaml"),
		authDir:    authDir,
	}
	return store, nil
}

// Close releases the underlying database connection.
func (s *PostgresStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// EnsureSchema creates the required tables (and schema when provided).
func (s *PostgresStore) EnsureSchema(ctx context.Context) error {
	if s == nil || s.db == nil {
		return fmt.Errorf("postgres store: not initialized")
	}
	if schema := strings.TrimSpace(s.cfg.Schema); schema != "" {
		query := fmt.Sprintf("CREATE SCHEMA IF NOT EXISTS %s", quoteIdentifier(schema))
		if _, err := s.db.ExecContext(ctx, query); err != nil {
			return fmt.Errorf("postgres store: create schema: %w", err)
		}
	}
	configTable := s.fullTableName(s.cfg.ConfigTable)
	if _, err := s.db.ExecContext(ctx, fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id TEXT PRIMARY KEY,
			content TEXT NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)
	`, configTable)); err != nil {
		return fmt.Errorf("postgres store: create config table: %w", err)
	}
	authTable := s.fullTableName(s.cfg.AuthTable)
	if _, err := s.db.ExecContext(ctx, fmt.Sprintf(`
			CREATE TABLE IF NOT EXISTS %s (
				id TEXT PRIMARY KEY,
				content JSONB NOT NULL,
				auth_revision TEXT NOT NULL DEFAULT (md5(random()::text || clock_timestamp()::text)),
				created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
				updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
			)
		`, authTable)); err != nil {
		return fmt.Errorf("postgres store: create auth table: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS auth_revision TEXT", authTable)); err != nil {
		return fmt.Errorf("postgres store: add auth revision column: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, fmt.Sprintf(`
		UPDATE %s
		SET auth_revision = md5(random()::text || clock_timestamp()::text || id || content::text)
		WHERE auth_revision IS NULL OR btrim(auth_revision) = ''
	`, authTable)); err != nil {
		return fmt.Errorf("postgres store: backfill auth revisions: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, fmt.Sprintf(
		"ALTER TABLE %s ALTER COLUMN auth_revision SET DEFAULT (md5(random()::text || clock_timestamp()::text))",
		authTable,
	)); err != nil {
		return fmt.Errorf("postgres store: set auth revision default: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, fmt.Sprintf("ALTER TABLE %s ALTER COLUMN auth_revision SET NOT NULL", authTable)); err != nil {
		return fmt.Errorf("postgres store: require auth revisions: %w", err)
	}
	return nil
}

// Bootstrap synchronizes configuration and auth records between PostgreSQL and the local workspace.
func (s *PostgresStore) Bootstrap(ctx context.Context, exampleConfigPath string) error {
	if err := s.EnsureSchema(ctx); err != nil {
		return err
	}
	if err := s.syncConfigFromDatabase(ctx, exampleConfigPath); err != nil {
		return err
	}
	if err := s.syncAuthFromDatabase(ctx); err != nil {
		return err
	}
	return nil
}

// ConfigPath returns the managed configuration file path inside the spool directory.
func (s *PostgresStore) ConfigPath() string {
	if s == nil {
		return ""
	}
	return s.configPath
}

// AuthDir returns the local directory containing mirrored auth files.
func (s *PostgresStore) AuthDir() string {
	if s == nil {
		return ""
	}
	return s.authDir
}

// WorkDir exposes the root spool directory used for mirroring.
func (s *PostgresStore) WorkDir() string {
	if s == nil {
		return ""
	}
	return s.spoolRoot
}

// SetBaseDir implements the optional interface used by authenticators; it is a no-op because
// the Postgres-backed store controls its own workspace.
func (s *PostgresStore) SetBaseDir(string) {}

// Save persists authentication metadata to disk and PostgreSQL.
func (s *PostgresStore) Save(ctx context.Context, auth *cliproxyauth.Auth) (string, error) {
	expectedSourceHash, _ := cliproxyauth.SourceHashSavePrecondition(ctx)
	return s.save(ctx, auth, false, expectedSourceHash)
}

// SaveIfAbsent persists auth only when neither the database nor local mirror contains it.
func (s *PostgresStore) SaveIfAbsent(ctx context.Context, auth *cliproxyauth.Auth) (string, error) {
	return s.save(ctx, auth, true, "")
}

// SaveIfSourceHashMatches persists auth only when local and database generations match.
func (s *PostgresStore) SaveIfSourceHashMatches(ctx context.Context, auth *cliproxyauth.Auth, expectedSourceHash string) (string, error) {
	expectedSourceHash = strings.TrimSpace(expectedSourceHash)
	if expectedSourceHash == "" {
		return "", cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, errors.New("postgres store: expected source hash is empty"))
	}
	return s.save(ctx, auth, false, expectedSourceHash)
}

func (s *PostgresStore) save(ctx context.Context, auth *cliproxyauth.Auth, requireAbsent bool, expectedSourceHash string) (savedPath string, resultErr error) {
	if auth == nil {
		return "", fmt.Errorf("postgres store: auth is nil")
	}
	if errWeight := cliproxyauth.ValidateAuthWeight(auth); errWeight != nil {
		return "", errWeight
	}
	if cliproxyauth.IsRetiredGeminiCLIAuth(auth) {
		cliproxyauth.WarnRetiredGeminiCLIAuthIgnored()
		return "", fmt.Errorf("postgres store: %w", cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly)
	}

	path, err := s.resolveAuthPath(auth)
	if err != nil {
		return "", err
	}
	if path == "" {
		return "", fmt.Errorf("postgres store: missing file path attribute for %s", auth.ID)
	}
	relID, errRel := s.relativeAuthID(path)
	if errRel != nil {
		return "", errRel
	}
	relativePath := filepath.FromSlash(relID)
	path = filepath.Join(s.authDir, relativePath)
	root, errRoot := os.OpenRoot(s.authDir)
	if errRoot != nil {
		return "", fmt.Errorf("postgres store: open auth root: %w", errRoot)
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.WithError(errClose).Error("postgres store: close auth root after save")
		}
	}()

	s.mu.Lock()
	defer s.mu.Unlock()

	change := mirrorSave{store: "postgres store", root: root, relative: relativePath, path: path, auth: auth}
	locks := mirrorLocks{root: s.acquireRootMutation, target: s.acquireRootTarget}
	return change.withLocks(ctx, locks, requireAbsent, expectedSourceHash, func() error {
		return s.saveRecordLocked(ctx, &change, relID, requireAbsent, expectedSourceHash)
	})
}

func (s *PostgresStore) saveRecordLocked(ctx context.Context, change *mirrorSave, relID string, requireAbsent bool, expectedSourceHash string) error {
	path := change.path
	tx, errTx := s.beginAuthRecordMutation(ctx, relID)
	if errTx != nil {
		return errTx
	}
	defer rollbackAuthRecordMutation(tx)
	remoteData, remoteRevision, remoteExists, errRemote := s.readAuthRecordGenerationTx(ctx, tx, relID)
	if errRemote != nil {
		return errRemote
	}
	if requireAbsent && remoteExists {
		return cliproxyauth.ErrAuthAlreadyExists
	}
	if remoteExists {
		if errRetired := cliproxyauth.RejectRetiredGeminiCLIAuthFileMutation(remoteData); errRetired != nil {
			if errors.Is(errRetired, cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly) {
				authfileguard.MarkRetired(path)
			}
			return fmt.Errorf("postgres store: %w", errRetired)
		}
	}

	if expectedSourceHash != "" && (!remoteExists || !cliproxyauth.SourceHashMatchesBytes(expectedSourceHash, remoteData)) {
		return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, authfileguard.ErrPersistGenerationStale)
	}

	if errStage := change.stage(ctx, requireAbsent, expectedSourceHash); errStage != nil {
		return errStage
	}
	var err error
	if requireAbsent {
		err = s.insertAuthIfAbsent(ctx, tx, relID, change.data)
	} else {
		err = s.persistAuth(ctx, tx, relID, change.data)
	}
	if err != nil {
		if errors.Is(err, cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly) {
			authfileguard.MarkRetired(path)
		}
		return change.abort(ctx, err, "persistence failure")
	}
	committedData, committedRevision, committedExists, errRevision := s.readAuthRecordGenerationTx(ctx, tx, relID)
	if errRevision != nil || !committedExists || !jsonsemantic.Equal(committedData, change.data) {
		if errRevision == nil {
			errRevision = errors.New("postgres store: persisted auth generation is missing or changed")
		}
		return change.abort(ctx, errRevision, "generation read failure")
	}
	if errCommit := tx.Commit(); errCommit != nil {
		return s.verifyRecordCommit(ctx, relID, change, committedRevision, postgresGeneration{remoteData, remoteRevision, remoteExists}, errCommit)
	}
	return nil
}

type postgresGeneration struct {
	data     []byte
	revision string
	exists   bool
}

// A commit error can mean the acknowledgement was lost. Verify both the
// expected revision and content before reporting success or compensating.
func (s *PostgresStore) verifyRecordCommit(ctx context.Context, relID string, change *mirrorSave, committedRevision string, before postgresGeneration, errCommit error) error {
	probeCtx := authSaveVerificationContext(ctx)
	currentData, currentRevision, currentExists, errProbe := s.readAuthRecordGeneration(probeCtx, relID)
	if errProbe == nil && currentExists && currentRevision == committedRevision && jsonsemantic.Equal(currentData, change.data) {
		return nil
	}
	errRollback := change.rollback(ctx)
	errResult := errors.Join(
		fmt.Errorf("postgres store: commit auth record: %w", errCommit),
		wrapOptionalError("postgres store: verify auth after commit failure", errProbe),
		wrapOptionalError("postgres store: roll back local auth after commit failure", errRollback),
	)
	outcome := cliproxyauth.SaveOutcomeUncertain
	explicitOutcome, explicit := cliproxyauth.SaveOutcomeFromError(errCommit)
	remoteRolledBack := errProbe == nil && currentExists == before.exists
	if remoteRolledBack && before.exists {
		remoteRolledBack = currentRevision == before.revision && jsonsemantic.Equal(currentData, before.data)
	}
	switch {
	case !authFileRollbackCompleted(errRollback):
		outcome = cliproxyauth.SaveOutcomeUncertain
	case remoteRolledBack && (!explicit || explicitOutcome == cliproxyauth.SaveOutcomeRolledBack):
		outcome = cliproxyauth.SaveOutcomeRolledBack
	case explicit && explicitOutcome == cliproxyauth.SaveOutcomeCommitted:
		outcome = cliproxyauth.SaveOutcomeCommitted
	}
	return cliproxyauth.NewSaveOutcomeError(outcome, errResult)
}
