package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/jsonsemantic"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

const (
	objectStoreConfigKey       = "config/config.yaml"
	objectStoreAuthPrefix      = "auths"
	objectStoreWriteIDMetadata = "X-Amz-Meta-Cliproxy-Write-Id"
)

// ObjectStoreConfig captures configuration for the object storage-backed token store.
type ObjectStoreConfig struct {
	Endpoint  string
	Bucket    string
	AccessKey string
	SecretKey string
	Region    string
	Prefix    string
	LocalRoot string
	UseSSL    bool
	PathStyle bool
}

// ObjectTokenStore persists configuration and authentication metadata using an S3-compatible object storage backend.
// Files are mirrored to a local workspace so existing file-based flows continue to operate.
type ObjectTokenStore struct {
	client       *minio.Client
	httpClient   *http.Client
	cfg          ObjectStoreConfig
	spoolRoot    string
	configPath   string
	configMirror configMirror
	authDir      string
	mu           sync.Mutex
}

type objectAuthWritePrecondition struct {
	etag         string
	versionID    string
	writeID      string
	lastModified time.Time
	exists       bool
}

// NewObjectTokenStore initializes an object storage backed token store.
func NewObjectTokenStore(cfg ObjectStoreConfig) (*ObjectTokenStore, error) {
	cfg.Endpoint = strings.TrimSpace(cfg.Endpoint)
	cfg.Bucket = strings.TrimSpace(cfg.Bucket)
	cfg.AccessKey = strings.TrimSpace(cfg.AccessKey)
	cfg.SecretKey = strings.TrimSpace(cfg.SecretKey)
	cfg.Prefix = strings.Trim(cfg.Prefix, "/")

	if cfg.Endpoint == "" {
		return nil, fmt.Errorf("object store: endpoint is required")
	}
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("object store: bucket is required")
	}
	if cfg.AccessKey == "" {
		return nil, fmt.Errorf("object store: access key is required")
	}
	if cfg.SecretKey == "" {
		return nil, fmt.Errorf("object store: secret key is required")
	}

	root := strings.TrimSpace(cfg.LocalRoot)
	if root == "" {
		if cwd, err := os.Getwd(); err == nil {
			root = filepath.Join(cwd, "objectstore")
		} else {
			root = filepath.Join(os.TempDir(), "objectstore")
		}
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("object store: resolve spool directory: %w", err)
	}

	configDir := filepath.Join(absRoot, "config")
	authDir := filepath.Join(absRoot, "auths")

	if err = os.MkdirAll(configDir, 0o700); err != nil {
		return nil, fmt.Errorf("object store: create config directory: %w", err)
	}
	if err = os.MkdirAll(authDir, 0o700); err != nil {
		return nil, fmt.Errorf("object store: create auth directory: %w", err)
	}

	transport, errTransport := minio.DefaultTransport(cfg.UseSSL)
	if errTransport != nil {
		return nil, fmt.Errorf("object store: create transport: %w", errTransport)
	}
	options := &minio.Options{
		Creds:     credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure:    cfg.UseSSL,
		Region:    cfg.Region,
		Transport: transport,
	}
	if cfg.PathStyle {
		options.BucketLookup = minio.BucketLookupPath
	}

	client, err := minio.New(cfg.Endpoint, options)
	if err != nil {
		return nil, fmt.Errorf("object store: create client: %w", err)
	}

	return &ObjectTokenStore{
		client:     client,
		httpClient: &http.Client{Transport: transport},
		cfg:        cfg,
		spoolRoot:  absRoot,
		configPath: filepath.Join(configDir, "config.yaml"),
		authDir:    authDir,
	}, nil
}

// SetBaseDir implements the optional interface used by authenticators; it is a no-op because
// the object store controls its own workspace.
func (s *ObjectTokenStore) SetBaseDir(string) {}

// ConfigPath returns the managed configuration file path inside the spool directory.
func (s *ObjectTokenStore) ConfigPath() string {
	if s == nil {
		return ""
	}
	return s.configPath
}

// AuthDir returns the local directory containing mirrored auth files.
func (s *ObjectTokenStore) AuthDir() string {
	if s == nil {
		return ""
	}
	return s.authDir
}

// Bootstrap ensures the target bucket exists and synchronizes data from the object storage backend.
func (s *ObjectTokenStore) Bootstrap(ctx context.Context, exampleConfigPath string) error {
	if s == nil {
		return fmt.Errorf("object store: not initialized")
	}
	if err := s.ensureBucket(ctx); err != nil {
		return err
	}
	if err := s.syncConfigFromBucket(ctx, exampleConfigPath); err != nil {
		return err
	}
	if err := s.syncAuthFromBucket(ctx); err != nil {
		return err
	}
	return nil
}

// Save persists authentication metadata to disk and uploads it to the object storage backend.
func (s *ObjectTokenStore) Save(ctx context.Context, auth *cliproxyauth.Auth) (string, error) {
	expectedSourceHash, _ := cliproxyauth.SourceHashSavePrecondition(ctx)
	return s.save(ctx, auth, false, expectedSourceHash)
}

// SaveIfAbsent persists auth only when neither object storage nor the local mirror contains it.
func (s *ObjectTokenStore) SaveIfAbsent(ctx context.Context, auth *cliproxyauth.Auth) (string, error) {
	return s.save(ctx, auth, true, "")
}

// SaveIfSourceHashMatches persists auth only when local and object generations match.
func (s *ObjectTokenStore) SaveIfSourceHashMatches(ctx context.Context, auth *cliproxyauth.Auth, expectedSourceHash string) (string, error) {
	expectedSourceHash = strings.TrimSpace(expectedSourceHash)
	if expectedSourceHash == "" {
		return "", cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, errors.New("object store: expected source hash is empty"))
	}
	return s.save(ctx, auth, false, expectedSourceHash)
}

func (s *ObjectTokenStore) save(ctx context.Context, auth *cliproxyauth.Auth, requireAbsent bool, expectedSourceHash string) (savedPath string, resultErr error) {
	if auth == nil {
		return "", fmt.Errorf("object store: auth is nil")
	}
	if errWeight := cliproxyauth.ValidateAuthWeight(auth); errWeight != nil {
		return "", errWeight
	}
	if cliproxyauth.IsRetiredGeminiCLIAuth(auth) {
		cliproxyauth.WarnRetiredGeminiCLIAuthIgnored()
		return "", fmt.Errorf("object store: %w", cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly)
	}

	path, err := s.resolveAuthPath(auth)
	if err != nil {
		return "", err
	}
	if path == "" {
		return "", fmt.Errorf("object store: missing file path attribute for %s", auth.ID)
	}
	relativePath, errRelative := s.relativeAuthPath(path)
	if errRelative != nil {
		return "", errRelative
	}
	path = filepath.Join(s.authDir, filepath.FromSlash(relativePath))
	root, errRoot := os.OpenRoot(s.authDir)
	if errRoot != nil {
		return "", fmt.Errorf("object store: open auth root: %w", errRoot)
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.WithError(errClose).Error("object store: close auth root after save")
		}
	}()

	s.mu.Lock()
	defer s.mu.Unlock()
	committed := false
	unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(ctx, root)
	if errMutationLock != nil {
		return "", fmt.Errorf("object store: lock auth root for save: %w", errMutationLock)
	}
	defer func() {
		resultErr = joinAuthSaveCleanupError(resultErr, unlockRootMutation(), committed)
	}()
	unlockPath, errPathLock := authfileguard.LockContext(ctx, path)
	if errPathLock != nil {
		return "", fmt.Errorf("object store: lock auth path for save: %w", errPathLock)
	}
	defer unlockPath()
	snapshotPath := filepath.FromSlash(relativePath)
	if err = mkdirAuthDirectoriesAtRoot(root, filepath.Dir(snapshotPath), 0o700); err != nil {
		return "", fmt.Errorf("object store: create auth directory: %w", err)
	}
	unlockTarget, errTargetLock := authfileguard.LockRootTargetContext(ctx, root, snapshotPath)
	if errTargetLock != nil {
		return "", fmt.Errorf("object store: lock persistent auth target for save: %w", errTargetLock)
	}
	defer func() {
		resultErr = joinAuthSaveCleanupError(resultErr, unlockTarget(), committed)
	}()
	if auth.Disabled && !requireAbsent && expectedSourceHash == "" {
		if _, statErr := root.Lstat(snapshotPath); errors.Is(statErr, fs.ErrNotExist) {
			return "", nil
		}
	}
	if authfileguard.IsRetired(path) {
		return "", fmt.Errorf("object store: %w", cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly)
	}
	if authfileguard.IsQuarantined(path) {
		return "", fmt.Errorf("object store: auth deletion is still pending: %w", authfileguard.ErrDeleteGenerationUncertain)
	}
	if requireAbsent {
		earlySnapshot, errEarlySnapshot := captureAuthFileSnapshot(root, snapshotPath)
		if errEarlySnapshot != nil {
			return "", errEarlySnapshot
		}
		if earlySnapshot.exists {
			return "", cliproxyauth.ErrAuthAlreadyExists
		}
	}

	var remoteState objectAuthWritePrecondition
	if requireAbsent {
		remoteExists, errRemoteExists := s.authObjectExists(ctx, path)
		if errRemoteExists != nil {
			return "", errRemoteExists
		}
		if remoteExists {
			return "", cliproxyauth.ErrAuthAlreadyExists
		}
	} else {
		var errRemote error
		if expectedSourceHash != "" {
			var remoteData []byte
			remoteState, remoteData, errRemote = s.inspectAuthObject(ctx, path)
			if errRemote == nil {
				if errRetired := cliproxyauth.RejectRetiredGeminiCLIAuthFileMutation(remoteData); errRetired != nil {
					errRemote = fmt.Errorf("object store: %w", errRetired)
				} else if !remoteState.exists || !cliproxyauth.SourceHashMatchesBytes(expectedSourceHash, remoteData) {
					errRemote = cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, authfileguard.ErrPersistGenerationStale)
				}
			}
		} else {
			remoteState, errRemote = s.authObjectWritePrecondition(ctx, path)
		}
		if errRemote != nil {
			if errors.Is(errRemote, cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly) {
				authfileguard.MarkRetired(path)
			}
			return "", errRemote
		}
	}

	localSnapshot, errSnapshot := captureAuthFileSnapshot(root, snapshotPath)
	if errSnapshot != nil {
		return "", errSnapshot
	}
	if requireAbsent && localSnapshot.exists {
		return "", cliproxyauth.ErrAuthAlreadyExists
	}
	if errRetired := localSnapshot.rejectRetiredGeminiCLIAuthPersistence(); errRetired != nil {
		authfileguard.MarkRetired(path)
		return "", errRetired
	}
	if expectedSourceHash != "" && (!localSnapshot.exists || !cliproxyauth.SourceHashMatchesBytes(expectedSourceHash, localSnapshot.data)) {
		return "", cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, authfileguard.ErrPersistGenerationStale)
	}
	runtimeSnapshot := captureAuthRuntimeSnapshot(auth)

	var persistedData []byte
	defer func() {
		if committed {
			markProxyBindingMemoryPersistence(ctx, auth, path, persistedData)
		}
	}()
	installedSnapshot := localSnapshot
	switch {
	case auth.Storage != nil:
		data, errData := prepareAuthStorageData(auth, runtimeSnapshot)
		if errData != nil {
			return "", fmt.Errorf("object store: produce storage auth: %w", errData)
		}
		writtenSnapshot, errWrite := writeAuthFileAtomicallyAtRootWithReceiptTransactionTargetLockedContext(ctx, root, snapshotPath, data, &localSnapshot)
		if errWrite != nil {
			errWrite = rollBackCommittedAuthFileWriteAtRootTransactionTargetLockedContext(authRollbackContext(ctx), root, snapshotPath, writtenSnapshot, localSnapshot, errWrite)
			runtimeSnapshot.restore(auth)
			errWrite = mapAuthCreateGenerationConflict(requireAbsent, errWrite)
			if errors.Is(errWrite, cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly) {
				authfileguard.MarkRetired(path)
			}
			return "", fmt.Errorf("object store: persist storage auth: %w", errWrite)
		}
		installedSnapshot = writtenSnapshot
		persistedData = data
		if errSync := cliproxyauth.SyncPersistedMetadataAndSourceHash(auth, data); errSync != nil {
			errSync = rollBackCommittedAuthFileWriteAtRootTransactionTargetLockedContext(
				authRollbackContext(ctx),
				root,
				snapshotPath,
				installedSnapshot,
				localSnapshot,
				cliproxyauth.NewSaveOutcomeError(
					cliproxyauth.SaveOutcomeCommitted,
					fmt.Errorf("object store: sync persisted storage auth: %w", errSync),
				),
			)
			runtimeSnapshot.restore(auth)
			return "", errSync
		}
	case auth.Metadata != nil:
		raw, errMarshal := cliproxyauth.CanonicalMetadataBytes(auth)
		if errMarshal != nil {
			return "", fmt.Errorf("object store: canonicalize metadata: %w", errMarshal)
		}
		writeLocal := true
		persistedData = raw
		if existing, errRead := root.ReadFile(snapshotPath); errRead == nil {
			if jsonsemantic.Equal(existing, raw) {
				if !localSnapshot.exists || !bytes.Equal(existing, localSnapshot.data) {
					return "", mapAuthCreateGenerationConflict(requireAbsent, authfileguard.ErrPersistGenerationStale)
				}
				writeLocal = false
				persistedData = localSnapshot.data
			}
		} else if errRead != nil && !errors.Is(errRead, fs.ErrNotExist) {
			return "", fmt.Errorf("object store: read existing metadata: %w", errRead)
		}
		if writeLocal {
			writtenSnapshot, errWrite := writeAuthFileAtomicallyAtRootWithReceiptTransactionTargetLockedContext(ctx, root, snapshotPath, raw, &localSnapshot)
			if errWrite != nil {
				errWrite = rollBackCommittedAuthFileWriteAtRootTransactionTargetLockedContext(authRollbackContext(ctx), root, snapshotPath, writtenSnapshot, localSnapshot, errWrite)
				runtimeSnapshot.restore(auth)
				errWrite = mapAuthCreateGenerationConflict(requireAbsent, errWrite)
				if errors.Is(errWrite, cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly) {
					authfileguard.MarkRetired(path)
				}
				return "", fmt.Errorf("object store: persist auth file: %w", errWrite)
			}
			installedSnapshot = writtenSnapshot
		}
		cliproxyauth.SetSourceHashAttribute(auth, raw)
	default:
		return "", fmt.Errorf("object store: nothing to persist for %s", auth.ID)
	}

	if auth.Attributes == nil {
		auth.Attributes = make(map[string]string)
	}
	auth.Attributes["path"] = path

	if strings.TrimSpace(auth.FileName) == "" {
		auth.FileName = auth.ID
	}

	if err = s.uploadAuthData(ctx, path, persistedData, &remoteState); err != nil {
		errRollback := restoreAuthFileSnapshotAtRootTransactionTargetLockedContext(authRollbackContext(ctx), root, snapshotPath, installedSnapshot, localSnapshot)
		runtimeSnapshot.restore(auth)
		outcome, explicit := cliproxyauth.SaveOutcomeFromError(err)
		if !explicit {
			outcome = cliproxyauth.SaveOutcomeUncertain
		}
		errResult := err
		if !authFileRollbackCompleted(errRollback) {
			outcome = cliproxyauth.SaveOutcomeUncertain
			errResult = errors.Join(err, fmt.Errorf("object store: roll back local auth after upload failure: %w", errRollback))
		} else if errRollback != nil {
			errResult = errors.Join(err, fmt.Errorf("object store: roll back local auth after upload failure: %w", errRollback))
		}
		return "", cliproxyauth.NewSaveOutcomeError(outcome, errResult)
	}
	committed = true
	return path, nil
}

// List enumerates auth JSON files from the mirrored workspace.
func (s *ObjectTokenStore) List(ctx context.Context) ([]*cliproxyauth.Auth, error) {
	entries, _, err := s.ListWithReport(ctx)
	return entries, err
}

// ListWithReport reports individual mirror records that could not be loaded.
func (s *ObjectTokenStore) ListWithReport(ctx context.Context) ([]*cliproxyauth.Auth, cliproxyauth.StoreLoadReport, error) {
	report := cliproxyauth.StoreLoadReport{}
	if ctx == nil {
		ctx = context.Background()
	}
	dir := strings.TrimSpace(s.AuthDir())
	if dir == "" {
		return nil, report, fmt.Errorf("object store: auth directory not configured")
	}
	entries := make([]*cliproxyauth.Auth, 0, 32)
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if errContext := ctx.Err(); errContext != nil {
			return errContext
		}
		if d.IsDir() {
			return nil
		}
		if !strings.HasSuffix(strings.ToLower(d.Name()), ".json") {
			return nil
		}
		report.Scanned++
		auth, err := s.readAuthFile(path, dir)
		if err != nil {
			log.WithError(err).Warnf("object store: skip auth %s", path)
			report.Skipped++
			return nil
		}
		if auth != nil {
			entries = append(entries, auth)
			report.Loaded++
		} else {
			report.Skipped++
		}
		return nil
	})
	if err != nil {
		return nil, report, fmt.Errorf("object store: walk auth directory: %w", err)
	}
	return entries, report, nil
}

// Delete removes an auth file locally and remotely.
func (s *ObjectTokenStore) Delete(ctx context.Context, id string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("object store: id is empty"))
	}
	path, errResolve := s.resolveDeletePath(id)
	if errResolve != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errResolve)
	}
	relativePath, errRel := s.relativeAuthPath(path)
	if errRel != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errRel)
	}
	root, errRoot := os.OpenRoot(s.authDir)
	if errRoot != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("object store: open auth root: %w", errRoot))
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.WithError(errClose).Error("object store: close auth root after deletion")
		}
	}()
	return s.deleteAuthFileAtRoot(ctx, root, path, relativePath, "")
}

// DeleteIfSourceHashMatches deletes an auth only when its local and remote generations match.
func (s *ObjectTokenStore) DeleteIfSourceHashMatches(ctx context.Context, id, expectedSourceHash string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("object store: id is empty"))
	}
	expectedSourceHash = strings.TrimSpace(expectedSourceHash)
	if expectedSourceHash == "" {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errors.New("object store: expected source hash is empty"))
	}
	path, errResolve := s.resolveDeletePath(id)
	if errResolve != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errResolve)
	}
	relativePath, errRel := s.relativeAuthPath(path)
	if errRel != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errRel)
	}
	root, errRoot := os.OpenRoot(s.authDir)
	if errRoot != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("object store: open auth root: %w", errRoot))
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.WithError(errClose).Error("object store: close auth root after conditional deletion")
		}
	}()
	return s.deleteAuthFileAtRoot(ctx, root, path, relativePath, expectedSourceHash)
}

// FinalizeAuthFileDeletion removes the object-store copy after a caller has
// already removed the local mirror file through a stable filesystem root.
func (s *ObjectTokenStore) FinalizeAuthFileDeletion(ctx context.Context, id string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return fmt.Errorf("object store: id is empty")
	}
	path, errResolve := s.resolveDeletePath(id)
	if errResolve != nil {
		return errResolve
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	unlockPath, errPathLock := authfileguard.LockContext(ctx, path)
	if errPathLock != nil {
		return errPathLock
	}
	defer unlockPath()
	retiredSnapshot := authfileguard.CaptureRetired(path)
	remoteState, data, errInspect := s.inspectAuthObject(ctx, path)
	if errInspect != nil {
		return errInspect
	}
	if !remoteState.exists || !cliproxyauth.IsRetiredGeminiCLIAuthFileData(data) {
		authfileguard.ClearRetiredSnapshot(retiredSnapshot)
		return nil
	}
	relativePath, errRelative := s.relativeAuthPath(path)
	if errRelative != nil {
		return errRelative
	}
	switch matchExpectedAuthDeleteGeneration(ctx, "object:"+filepath.ToSlash(relativePath), objectAuthWriteIdentity(remoteState), stableObjectDeleteIdentity(remoteState), data) {
	case authDeleteGenerationUncertain, authDeleteGenerationReplaced:
		return authfileguard.ErrDeleteGenerationUncertain
	}
	if errDelete := s.deleteAuthObjectConditionally(ctx, path, remoteState); errDelete != nil {
		if deleteOutcomeIsCommitted(errDelete) {
			authfileguard.ClearRetiredSnapshot(retiredSnapshot)
			return nil
		}
		state, errProbe := s.authObjectDeleteState(ctx, path, remoteState)
		if errProbe == nil && state == authDeleteProbeAbsent {
			authfileguard.ClearRetiredSnapshot(retiredSnapshot)
			return nil
		}
		return errors.Join(errDelete, wrapOptionalError("object store: verify retired auth deletion", errProbe))
	}
	authfileguard.ClearRetiredSnapshot(retiredSnapshot)
	return nil
}

// DeleteAuthFileAtRoot removes the local mirror and object-store copy while
// serializing against concurrent saves.
func (s *ObjectTokenStore) DeleteAuthFileAtRoot(ctx context.Context, root *os.Root, id string) error {
	if root == nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("object store: root is nil"))
	}
	path, errResolve := s.resolveDeletePath(id)
	if errResolve != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errResolve)
	}
	relativePath, errRel := s.relativeAuthPath(path)
	if errRel != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errRel)
	}
	return s.deleteAuthFileAtRoot(ctx, root, path, relativePath, "")
}

// DeleteAuthFileAtRootIfSourceHashMatches removes a managed auth only when its generation matches.
func (s *ObjectTokenStore) DeleteAuthFileAtRootIfSourceHashMatches(ctx context.Context, root *os.Root, id, expectedSourceHash string) error {
	if root == nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("object store: root is nil"))
	}
	expectedSourceHash = strings.TrimSpace(expectedSourceHash)
	if expectedSourceHash == "" {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errors.New("object store: expected source hash is empty"))
	}
	path, errResolve := s.resolveDeletePath(id)
	if errResolve != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errResolve)
	}
	relativePath, errRel := s.relativeAuthPath(path)
	if errRel != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errRel)
	}
	return s.deleteAuthFileAtRoot(ctx, root, path, relativePath, expectedSourceHash)
}

func (s *ObjectTokenStore) deleteAuthFileAtRoot(ctx context.Context, root *os.Root, path, relativePath, expectedSourceHash string) (resultErr error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(ctx, root)
	if errMutationLock != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("object store: lock auth root for deletion: %w", errMutationLock))
	}
	defer func() {
		resultErr = joinAuthDeleteParentClose(resultErr, unlockRootMutation())
	}()
	unlockPath, errPathLock := authfileguard.LockContext(ctx, path)
	if errPathLock != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("object store: lock auth path for deletion: %w", errPathLock))
	}
	defer unlockPath()
	retiredSnapshot := authfileguard.CaptureRetired(path)
	remoteState, remoteData, errInspect := s.inspectAuthObject(ctx, path)
	if errInspect != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errInspect)
	}
	localSnapshot, errLocalSnapshot := captureAuthFileSnapshot(root, relativePath)
	if errLocalSnapshot != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errLocalSnapshot)
	}
	if expectedSourceHash != "" {
		if !cliproxyauth.SourceHashMatchesBytes(expectedSourceHash, localSnapshot.data) ||
			!remoteState.exists ||
			!cliproxyauth.SourceHashMatchesBytes(expectedSourceHash, remoteData) {
			return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, authfileguard.ErrPersistGenerationStale)
		}
	}
	deleteCtx, prepareDelete, clearDelete := durableAuthDelete(
		ctx,
		s.configPath,
		s.authDir,
		path,
		localSnapshot.data,
		"object:"+filepath.ToSlash(relativePath),
		objectAuthWriteIdentity(remoteState),
		stableObjectDeleteIdentity(remoteState),
		remoteState.exists,
		remoteData,
	)
	errDelete := deleteAuthFileTransactionLockedContext(
		ctx,
		root,
		relativePath,
		func(original authFileSnapshot) error {
			if !sameAuthFileGeneration(original, localSnapshot) {
				return authfileguard.ErrPersistGenerationStale
			}
			return prepareDelete()
		},
		func() error { return s.deleteAuthObjectConditionally(deleteCtx, path, remoteState) },
		func() (authDeleteProbeState, error) {
			return probeAuthDeleteResult(deleteCtx, func(probeCtx context.Context) (authDeleteProbeState, error) {
				return s.authObjectDeleteState(probeCtx, path, remoteState)
			})
		},
	)
	errDelete = finishDurableAuthDelete(errDelete, clearDelete)
	if deleteOutcomeIsCommitted(errDelete) {
		authfileguard.ClearRetiredSnapshot(retiredSnapshot)
	}
	return errDelete
}
