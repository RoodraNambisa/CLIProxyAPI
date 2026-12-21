package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	internalauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/jsonsemantic"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/sirupsen/logrus"
)

// Save persists token storage and metadata to the resolved auth file path.
func (s *FileTokenStore) Save(ctx context.Context, auth *cliproxyauth.Auth) (string, error) {
	expectedSourceHash, _ := cliproxyauth.SourceHashSavePrecondition(ctx)
	return s.save(ctx, auth, false, expectedSourceHash, nil)
}

// SaveIfAbsent persists auth only when the target file does not already exist.
func (s *FileTokenStore) SaveIfAbsent(ctx context.Context, auth *cliproxyauth.Auth) (string, error) {
	return s.save(ctx, auth, true, "", nil)
}

// SaveIfSourceHashMatches persists auth only when the current file generation matches.
func (s *FileTokenStore) SaveIfSourceHashMatches(ctx context.Context, auth *cliproxyauth.Auth, expectedSourceHash string) (string, error) {
	expectedSourceHash = strings.TrimSpace(expectedSourceHash)
	if expectedSourceHash == "" {
		return "", cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, errors.New("auth filestore: expected source hash is empty"))
	}
	return s.save(ctx, auth, false, expectedSourceHash, nil)
}

func (s *FileTokenStore) save(ctx context.Context, auth *cliproxyauth.Auth, requireAbsent bool, expectedSourceHash string, restore *fileUndo) (savedPath string, resultErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return "", errContext
	}
	if capture, ok := ctx.Value(fileUndoKey{}).(*fileUndo); ok && capture.store == s && restore == nil {
		if !capture.started.CompareAndSwap(false, true) {
			return "", errors.New("auth filestore: a save checkpoint cannot be reused")
		}
		defer func() { capture.ready.Store(resultErr == nil || fileTokenSaveCommitted(resultErr)) }()
	}
	if auth == nil {
		return "", fmt.Errorf("auth filestore: auth is nil")
	}
	if errWeight := cliproxyauth.ValidateAuthWeight(auth); errWeight != nil {
		return "", errWeight
	}
	createChatGPTWeb := requireAbsent && strings.EqualFold(strings.TrimSpace(auth.Provider), "chatgpt-web")
	if cliproxyauth.IsRetiredGeminiCLIAuth(auth) {
		cliproxyauth.WarnRetiredGeminiCLIAuthIgnored()
		return "", fmt.Errorf("auth filestore: %w", cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly)
	}

	lexicalBaseDir, resolvedBaseDir, errBase := resolveFileTokenBaseDir(s.baseDirSnapshot(), true)
	if errBase != nil {
		return "", errBase
	}
	s.rememberResolvedBaseDir(resolvedBaseDir)
	path, allowOutsideBaseDir, err := s.resolveAuthPath(auth, lexicalBaseDir, resolvedBaseDir)
	if err != nil {
		return "", err
	}
	if path == "" {
		return "", fmt.Errorf("auth filestore: missing file path attribute for %s", auth.ID)
	}
	persistedPath := path
	path, err = s.secureAuthPath(path, allowOutsideBaseDir, lexicalBaseDir, resolvedBaseDir)
	if err != nil {
		return "", err
	}
	root, relativePath, managed, errRoot := openRootForPath(path, resolvedBaseDir)
	if errRoot != nil {
		return "", errRoot
	}
	defer closeFileTokenRoot(root)
	if !managed {
		path = filepath.Join(root.Name(), relativePath)
	}
	if authfileguard.IsPersistentLockPath(relativePath) {
		return "", fmt.Errorf("auth filestore: auth path uses a reserved lock name")
	}
	if !managed && !allowOutsideBaseDir {
		return "", fmt.Errorf("auth filestore: managed auth path is outside base dir")
	}
	if createChatGPTWeb && !managed {
		return "", cliproxyauth.NewSaveOutcomeError(
			cliproxyauth.SaveOutcomeRolledBack,
			errors.New("auth filestore: new chatgpt web credentials must be stored in the configured auth directory"),
		)
	}

	managerValidatedCreate := createChatGPTWeb && authfileguard.ManagerValidatedChatGPTWebIdentity(ctx)
	unlockOperation := func() {}
	if !managerValidatedCreate {
		var errOperationLock error
		unlockOperation, errOperationLock = s.lockOperation(ctx)
		if errOperationLock != nil {
			return "", errOperationLock
		}
	}
	defer unlockOperation()
	if errContext := ctx.Err(); errContext != nil {
		return "", errContext
	}
	if managed || createChatGPTWeb {
		var unlockRootMutation func() error
		var errMutationLock error
		if createChatGPTWeb && !managerValidatedCreate {
			unlockRootMutation, errMutationLock = authfileguard.LockRootRebuildContext(ctx, root)
		} else {
			unlockRootMutation, errMutationLock = authfileguard.LockRootMutationContext(ctx, root)
		}
		if errMutationLock != nil {
			return "", fmt.Errorf("auth filestore: lock auth root for save: %w", errMutationLock)
		}
		defer func() {
			if errUnlock := unlockRootMutation(); errUnlock != nil {
				logrus.WithError(errUnlock).Error("auth filestore: unlock auth root after save")
			}
		}()
	}
	unlockPath, errPathLock := authfileguard.LockContext(ctx, path)
	if errPathLock != nil {
		return "", fmt.Errorf("auth filestore: lock auth path for save: %w", errPathLock)
	}
	defer unlockPath()
	if errRootIdentity := revalidateFileTokenRootIdentity(root); errRootIdentity != nil {
		return "", fmt.Errorf("auth filestore: auth root changed while locking save path: %w", errRootIdentity)
	}
	if authfileguard.IsRetired(path) {
		return "", fmt.Errorf("auth filestore: %w", cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly)
	}
	if authfileguard.IsQuarantined(path) {
		return "", fmt.Errorf("auth filestore: auth deletion is still pending: %w", authfileguard.ErrDeleteGenerationUncertain)
	}
	parentPath := filepath.Dir(relativePath)
	if (!auth.Disabled || requireAbsent) && parentPath != "." {
		if errMkdir := mkdirAllRootAndSync(root, parentPath, 0o700); errMkdir != nil {
			return "", fmt.Errorf("auth filestore: create dir failed: %w", errMkdir)
		}
	}

	write := fileTokenWrite{store: s, auth: auth, root: root, path: path, relative: relativePath, persistedPath: persistedPath, createOnly: requireAbsent, checkIdentity: createChatGPTWeb}
	lockTarget := lockRootAuthTarget
	if s.lockTarget != nil {
		lockTarget = s.lockTarget
	}
	unlockTarget, errLock := lockTarget(ctx, root, relativePath)
	if errLock != nil {
		return "", fmt.Errorf("auth filestore: lock auth target for save: %w", errLock)
	}
	defer func() {
		resultErr = joinFileTokenSaveCleanupError(resultErr, unlockTarget(), write.committed)
	}()
	parentRoot, leaf, closeParent, errParent := openFileTokenParent(root, relativePath)
	if errParent != nil {
		if auth.Disabled && !requireAbsent && expectedSourceHash == "" && os.IsNotExist(errParent) {
			return "", nil
		}
		return "", fmt.Errorf("auth filestore: open auth parent: %w", errParent)
	}
	defer closeParent()

	initialSnapshot, errExisting := captureFileTokenSnapshot(parentRoot, leaf)
	defer initialSnapshot.release()
	if errCheck := validateFileTokenSaveSnapshot(initialSnapshot, errExisting, path, requireAbsent, expectedSourceHash); errCheck != nil {
		return "", errCheck
	}
	if auth.Disabled && !requireAbsent && expectedSourceHash == "" && os.IsNotExist(errExisting) {
		return "", nil
	}

	write.parent, write.leaf, write.before = parentRoot, leaf, initialSnapshot
	if restore != nil {
		return restore.restore(ctx, &write)
	}
	switch {
	case auth.Storage != nil:
		return write.saveStorage(ctx)
	case auth.Metadata != nil:
		return write.saveMetadata(ctx)
	default:
		return "", fmt.Errorf("auth filestore: nothing to persist for %s", auth.ID)
	}
}

// File-only saves are final at the atomic replace boundary. The two flags
// distinguish a confirmed commit with a cleanup warning from an uncertain
// write, where reverting a provider's own metadata could lose a new token.
type fileTokenWrite struct {
	store                               *FileTokenStore
	auth                                *cliproxyauth.Auth
	root, parent                        *os.Root
	relative, path, leaf, persistedPath string
	before                              fileTokenSnapshot
	createOnly, checkIdentity           bool
	committed, mayHavePersisted         bool
}

func (w *fileTokenWrite) replace(ctx context.Context, data []byte, operation string) (warning, errorResult error) {
	err := writeRootFileAtomicallyForSnapshotTargetLocked(ctx, w.parent, w.leaf, data, &w.before, w.path, w.store.syncRootDirectory)
	w.committed = err == nil || fileTokenSaveCommitted(err)
	w.mayHavePersisted = err == nil || fileTokenSaveMayHavePersisted(err)
	if u, ok := ctx.Value(fileUndoKey{}).(*fileUndo); ok && u.store == w.store && w.committed {
		u.path, u.before, u.existed = w.path, w.before.data, w.before.exists
		u.written = data
	}
	if err == nil {
		return nil, nil
	}
	if err = mapFileTokenCreateGenerationConflict(w.createOnly, err); errors.Is(err, cliproxyauth.ErrAuthAlreadyExists) {
		return nil, err
	}
	if !w.committed {
		return nil, fmt.Errorf("auth filestore: %s failed: %w", operation, err)
	}
	return fmt.Errorf("auth filestore: %s cleanup failed: %w", operation, err), nil
}

func (w *fileTokenWrite) saveStorage(ctx context.Context) (string, error) {
	auth := w.auth
	setter, previousStorageMetadata, storageSnapshot := captureFileTokenStorageMetadata(auth)

	if setter != nil {
		setter.SetMetadata(cliproxyauth.MetadataWithDisabled(auth))
		if storageSnapshot {
			defer func() {
				if !w.mayHavePersisted {
					setter.SetMetadata(cloneFileTokenMetadata(previousStorageMetadata))
				}
			}()
		}
	}
	data, errData := marshalTokenStorageData(auth.Storage)
	if errData != nil {
		return "", fmt.Errorf("auth filestore: produce storage auth: %w", errData)
	}
	if errValidate := validatePersistedAuthData(data); errValidate != nil {
		return "", fmt.Errorf("auth filestore: invalid persisted storage auth: %w", errValidate)
	}
	if errRetired := cliproxyauth.RejectRetiredGeminiCLIAuthFileMutation(data); errRetired != nil {
		return "", fmt.Errorf("auth filestore: %w", errRetired)
	}
	if w.checkIdentity {
		if errUnique := validateFileTokenChatGPTWebCreate(ctx, w.root, w.relative, data); errUnique != nil {
			return "", errUnique
		}
	}

	committedWarning, err := w.replace(ctx, data, "persist storage auth")
	if err != nil {
		return "", err
	}
	if errSync := cliproxyauth.SyncPersistedMetadataAndSourceHash(auth, data); errSync != nil {
		committedWarning = joinCommittedFileTokenSaveWarning(
			committedWarning,
			fmt.Errorf("auth filestore: sync persisted storage auth failed: %w", errSync),
		)
	}
	markManagerOwnedRuntimePersistence(ctx, auth, w.path, data)

	return finishFileTokenSave(auth, w.persistedPath, committedWarning)
}

func (w *fileTokenWrite) saveMetadata(ctx context.Context) (string, error) {
	auth := w.auth
	raw, errMarshal := cliproxyauth.CanonicalMetadataBytes(auth)
	if errMarshal != nil {
		return "", fmt.Errorf("auth filestore: canonicalize metadata failed: %w", errMarshal)
	}
	if w.checkIdentity {
		if errUnique := validateFileTokenChatGPTWebCreate(ctx, w.root, w.relative, raw); errUnique != nil {
			return "", errUnique
		}
	}
	if errValidate := w.before.validate(w.parent, w.leaf, w.path); errValidate != nil {
		if errValidate = mapFileTokenCreateGenerationConflict(w.createOnly, errValidate); errors.Is(errValidate, cliproxyauth.ErrAuthAlreadyExists) {
			return "", errValidate
		}
		return "", fmt.Errorf("auth filestore: local auth changed before replacement: %w", errValidate)
	}

	operation := "write file"
	if w.before.exists {
		if jsonsemantic.Equal(w.before.data, raw) {
			w.committed = true
			cliproxyauth.SetSourceHashAttribute(auth, raw)
			return finishFileTokenSave(auth, w.persistedPath, nil)
		}
		operation = "write existing"
	}
	warning, err := w.replace(ctx, raw, operation)
	if err != nil {
		return "", err
	}
	cliproxyauth.SetSourceHashAttribute(auth, raw)
	markManagerOwnedRuntimePersistence(ctx, auth, w.path, raw)
	return finishFileTokenSave(auth, w.persistedPath, warning)
}

func validateFileTokenSaveSnapshot(initialSnapshot fileTokenSnapshot, errExisting error, path string, requireAbsent bool, expectedSourceHash string) error {
	existingData := initialSnapshot.data
	if requireAbsent && errExisting == nil {
		return cliproxyauth.ErrAuthAlreadyExists
	}
	if errExisting == nil {
		if errRetired := cliproxyauth.RejectRetiredGeminiCLIAuthFileMutation(existingData); errRetired != nil {
			authfileguard.MarkRetired(path)
			return fmt.Errorf("auth filestore: %w", errRetired)
		}
	} else if !os.IsNotExist(errExisting) {
		return fmt.Errorf("auth filestore: read existing failed: %w", errExisting)
	}
	if expectedSourceHash != "" && (errExisting != nil || !cliproxyauth.SourceHashMatchesBytes(expectedSourceHash, existingData)) {
		return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, authfileguard.ErrPersistGenerationStale)
	}
	return nil
}

func markManagerOwnedRuntimePersistence(ctx context.Context, auth *cliproxyauth.Auth, path string, data []byte) {
	if !authfileguard.ManagerOwnedPersistence(ctx) || auth == nil ||
		(!strings.EqualFold(strings.TrimSpace(auth.Provider), "chatgpt-web") && cliproxyauth.CodexQuotaAutoDisableReason(auth) == "" && cliproxyauth.ReadProxyBindingMemory(auth) == nil) {
		return
	}
	authfileguard.MarkManagerPersistedGeneration(path, cliproxyauth.SourceHashFromBytes(data))
}

func validateFileTokenChatGPTWebCreate(ctx context.Context, root *os.Root, relativePath string, data []byte) error {
	var metadata map[string]any
	if errJSON := json.Unmarshal(data, &metadata); errJSON != nil {
		return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, fmt.Errorf("auth filestore: decode chatgpt web credential: %w", errJSON))
	}
	typeName, _ := metadata["type"].(string)
	if !strings.EqualFold(strings.TrimSpace(typeName), "chatgpt-web") {
		return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, errors.New("auth filestore: chatgpt web credential has an invalid type"))
	}
	emailValue, _ := metadata["email"].(string)
	email := strings.ToLower(strings.TrimSpace(emailValue))
	if email == "" {
		return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, errors.New("auth filestore: chatgpt web credential email is empty"))
	}
	if authfileguard.ManagerValidatedChatGPTWebIdentity(ctx) {
		return nil
	}
	incoming := &cliproxyauth.Auth{Provider: "chatgpt-web", Metadata: metadata}
	conflict, errConflict := fileTokenRootHasChatGPTWebCredentialConflict(ctx, root, relativePath, incoming)
	if errConflict != nil {
		return cliproxyauth.NewSaveOutcomeError(
			cliproxyauth.SaveOutcomeRolledBack,
			fmt.Errorf("auth filestore: inspect chatgpt web credential uniqueness: %w", errConflict),
		)
	}
	if conflict {
		return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, cliproxyauth.ErrChatGPTWebEmailAlreadyExists)
	}
	return nil
}

func fileTokenRootHasChatGPTWebCredentialConflict(ctx context.Context, root *os.Root, skipRelativePath string, incoming *cliproxyauth.Auth) (bool, error) {
	if root == nil || incoming == nil {
		return false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	skipRelativePath = filepath.Clean(skipRelativePath)
	conflict := false
	errWalk := fs.WalkDir(root.FS(), ".", func(walkPath string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if errContext := ctx.Err(); errContext != nil {
			return errContext
		}
		if entry.IsDir() || entry.Type()&os.ModeSymlink != 0 || !strings.HasSuffix(strings.ToLower(entry.Name()), ".json") {
			return nil
		}
		info, errInfo := entry.Info()
		if errInfo != nil {
			return errInfo
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		relativePath := filepath.Clean(filepath.FromSlash(walkPath))
		if sameFileTokenRelativePath(root, relativePath, skipRelativePath) {
			return nil
		}
		snapshot, errSnapshot := readFileTokenSnapshot(root, relativePath)
		if errSnapshot != nil {
			return errSnapshot
		}
		var metadata map[string]any
		if errJSON := json.Unmarshal(snapshot.data, &metadata); errJSON != nil {
			return nil
		}
		typeName, _ := metadata["type"].(string)
		if !strings.EqualFold(strings.TrimSpace(typeName), "chatgpt-web") {
			return nil
		}
		candidate := &cliproxyauth.Auth{Provider: "chatgpt-web", Metadata: metadata}
		if cliproxyauth.ChatGPTWebCredentialIdentityConflict(candidate, incoming) {
			conflict = true
			return fs.SkipAll
		}
		return nil
	})
	return conflict, errWalk
}

func sameFileTokenRelativePath(root *os.Root, left, right string) bool {
	left = filepath.Clean(left)
	right = filepath.Clean(right)
	if left == right {
		return true
	}
	if root == nil {
		return false
	}
	leftInfo, errLeft := root.Lstat(left)
	rightInfo, errRight := root.Lstat(right)
	return errLeft == nil && errRight == nil && os.SameFile(leftInfo, rightInfo)
}

func captureFileTokenStorageMetadata(auth *cliproxyauth.Auth) (internalauth.MetadataSetter, map[string]any, bool) {
	if auth == nil {
		return nil, nil, false
	}
	setter, ok := auth.Storage.(internalauth.MetadataSetter)
	if !ok {
		return nil, nil, false
	}
	if snapshotter, okSnapshot := auth.Storage.(internalauth.MetadataSnapshotter); okSnapshot {
		return setter, cloneFileTokenMetadata(snapshotter.MetadataSnapshot()), true
	}
	return setter, nil, false
}

func cloneFileTokenMetadata(metadata map[string]any) map[string]any {
	if metadata == nil {
		return nil
	}
	cloned := make(map[string]any, len(metadata))
	for key, value := range metadata {
		cloned[key] = value
	}
	return cloned
}

func fileTokenSaveCommitted(err error) bool {
	outcome, explicit := cliproxyauth.SaveOutcomeFromError(err)
	return explicit && outcome == cliproxyauth.SaveOutcomeCommitted
}

func fileTokenSaveMayHavePersisted(err error) bool {
	outcome, explicit := cliproxyauth.SaveOutcomeFromError(err)
	return explicit && outcome != cliproxyauth.SaveOutcomeRolledBack
}

func fileTokenDeleteConfirmed(err error) bool {
	if err == nil {
		return true
	}
	outcome, explicit := cliproxyauth.DeleteOutcomeFromError(err)
	return explicit && outcome == cliproxyauth.DeleteOutcomeCommitted
}

func fileTokenExchangeRollbackConfirmed(err error) bool {
	if outcome, explicit := cliproxyauth.SaveOutcomeFromError(err); explicit {
		return outcome == cliproxyauth.SaveOutcomeRolledBack
	}
	return errors.Is(err, authfileguard.ErrExchangeCleanupRequired) &&
		!errors.Is(err, authfileguard.ErrExchangeOutcomeUncertain)
}

func mapFileTokenCreateGenerationConflict(requireAbsent bool, err error) error {
	if requireAbsent && errors.Is(err, authfileguard.ErrPersistGenerationStale) {
		if outcome, explicit := cliproxyauth.SaveOutcomeFromError(err); explicit && outcome != cliproxyauth.SaveOutcomeRolledBack {
			return err
		}
		return errors.Join(cliproxyauth.ErrAuthAlreadyExists, err)
	}
	return err
}

func joinCommittedFileTokenSaveWarning(current, next error) error {
	joined := errors.Join(current, next)
	if joined == nil {
		return nil
	}
	return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeCommitted, joined)
}

func finishFileTokenSave(auth *cliproxyauth.Auth, persistedPath string, committedWarning error) (string, error) {
	if auth.Attributes == nil {
		auth.Attributes = make(map[string]string)
	}
	auth.Attributes["path"] = persistedPath

	if strings.TrimSpace(auth.FileName) == "" {
		auth.FileName = auth.ID
	}

	return persistedPath, committedWarning
}
