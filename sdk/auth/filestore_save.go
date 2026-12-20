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
	return s.save(ctx, auth, false, expectedSourceHash)
}

// SaveIfAbsent persists auth only when the target file does not already exist.
func (s *FileTokenStore) SaveIfAbsent(ctx context.Context, auth *cliproxyauth.Auth) (string, error) {
	return s.save(ctx, auth, true, "")
}

// SaveIfSourceHashMatches persists auth only when the current file generation matches.
func (s *FileTokenStore) SaveIfSourceHashMatches(ctx context.Context, auth *cliproxyauth.Auth, expectedSourceHash string) (string, error) {
	expectedSourceHash = strings.TrimSpace(expectedSourceHash)
	if expectedSourceHash == "" {
		return "", cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, errors.New("auth filestore: expected source hash is empty"))
	}
	return s.save(ctx, auth, false, expectedSourceHash)
}

func (s *FileTokenStore) save(ctx context.Context, auth *cliproxyauth.Auth, requireAbsent bool, expectedSourceHash string) (savedPath string, resultErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return "", errContext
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
	persistenceCommitted := false
	lockTarget := lockRootAuthTarget
	if s.lockTarget != nil {
		lockTarget = s.lockTarget
	}
	unlockTarget, errLock := lockTarget(ctx, root, relativePath)
	if errLock != nil {
		return "", fmt.Errorf("auth filestore: lock auth target for save: %w", errLock)
	}
	defer func() {
		resultErr = joinFileTokenSaveCleanupError(resultErr, unlockTarget(), persistenceCommitted)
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
	if errCheck := validateFileTokenSaveSnapshot(initialSnapshot, errExisting, path, requireAbsent, expectedSourceHash); errCheck != nil {
		return "", errCheck
	}
	if auth.Disabled && !requireAbsent && expectedSourceHash == "" && os.IsNotExist(errExisting) {
		return "", nil
	}
	existingData := initialSnapshot.data
	var committedWarning error
	switch {
	case auth.Storage != nil:
		setter, previousStorageMetadata, storageSnapshot := captureFileTokenStorageMetadata(auth)
		storagePersisted := false
		if setter != nil {
			setter.SetMetadata(cliproxyauth.MetadataWithDisabled(auth))
			if storageSnapshot {
				defer func() {
					if !storagePersisted {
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
		if createChatGPTWeb {
			if errUnique := validateFileTokenChatGPTWebCreate(ctx, root, relativePath, data); errUnique != nil {
				return "", errUnique
			}
		}
		err = writeRootFileAtomicallyForSnapshotTargetLocked(ctx, parentRoot, leaf, data, &initialSnapshot, path, s.syncRootDirectory)
		persistenceCommitted = err == nil || fileTokenSaveCommitted(err)
		if err != nil {
			storagePersisted = fileTokenSaveMayHavePersisted(err)
			if err = mapFileTokenCreateGenerationConflict(requireAbsent, err); errors.Is(err, cliproxyauth.ErrAuthAlreadyExists) {
				return "", err
			}
			if !fileTokenSaveCommitted(err) {
				return "", fmt.Errorf("auth filestore: persist storage auth failed: %w", err)
			}
			committedWarning = fmt.Errorf("auth filestore: persist storage auth cleanup failed: %w", err)
		}
		storagePersisted = true
		if errSync := cliproxyauth.SyncPersistedMetadataAndSourceHash(auth, data); errSync != nil {
			committedWarning = joinCommittedFileTokenSaveWarning(
				committedWarning,
				fmt.Errorf("auth filestore: sync persisted storage auth failed: %w", errSync),
			)
		}
		markManagerOwnedRuntimePersistence(ctx, auth, path, data)
	case auth.Metadata != nil:
		raw, errMarshal := cliproxyauth.CanonicalMetadataBytes(auth)
		if errMarshal != nil {
			return "", fmt.Errorf("auth filestore: canonicalize metadata failed: %w", errMarshal)
		}
		if createChatGPTWeb {
			if errUnique := validateFileTokenChatGPTWebCreate(ctx, root, relativePath, raw); errUnique != nil {
				return "", errUnique
			}
		}
		if errValidate := initialSnapshot.validate(parentRoot, leaf, path); errValidate != nil {
			if errValidate = mapFileTokenCreateGenerationConflict(requireAbsent, errValidate); errors.Is(errValidate, cliproxyauth.ErrAuthAlreadyExists) {
				return "", errValidate
			}
			return "", fmt.Errorf("auth filestore: local auth changed before replacement: %w", errValidate)
		}
		if errExisting == nil {
			if jsonsemantic.Equal(existingData, raw) {
				persistenceCommitted = true
				cliproxyauth.SetSourceHashAttribute(auth, raw)
				return finishFileTokenSave(auth, persistedPath, nil)
			}
			if errWrite := writeRootFileAtomicallyForSnapshotTargetLocked(ctx, parentRoot, leaf, raw, &initialSnapshot, path, s.syncRootDirectory); errWrite != nil {
				if errWrite = mapFileTokenCreateGenerationConflict(requireAbsent, errWrite); errors.Is(errWrite, cliproxyauth.ErrAuthAlreadyExists) {
					return "", errWrite
				}
				if !fileTokenSaveCommitted(errWrite) {
					return "", fmt.Errorf("auth filestore: write existing failed: %w", errWrite)
				}
				persistenceCommitted = true
				committedWarning = fmt.Errorf("auth filestore: write existing cleanup failed: %w", errWrite)
			} else {
				persistenceCommitted = true
			}
			cliproxyauth.SetSourceHashAttribute(auth, raw)
			markManagerOwnedRuntimePersistence(ctx, auth, path, raw)
			return finishFileTokenSave(auth, persistedPath, committedWarning)
		}
		if errWrite := writeRootFileAtomicallyForSnapshotTargetLocked(ctx, parentRoot, leaf, raw, &initialSnapshot, path, s.syncRootDirectory); errWrite != nil {
			if errWrite = mapFileTokenCreateGenerationConflict(requireAbsent, errWrite); errors.Is(errWrite, cliproxyauth.ErrAuthAlreadyExists) {
				return "", errWrite
			}
			if !fileTokenSaveCommitted(errWrite) {
				return "", fmt.Errorf("auth filestore: write file failed: %w", errWrite)
			}
			persistenceCommitted = true
			committedWarning = fmt.Errorf("auth filestore: write file cleanup failed: %w", errWrite)
		} else {
			persistenceCommitted = true
		}
		cliproxyauth.SetSourceHashAttribute(auth, raw)
		markManagerOwnedRuntimePersistence(ctx, auth, path, raw)
	default:
		return "", fmt.Errorf("auth filestore: nothing to persist for %s", auth.ID)
	}

	return finishFileTokenSave(auth, persistedPath, committedWarning)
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
		snapshot, errSnapshot := captureFileTokenSnapshot(root, relativePath)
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
