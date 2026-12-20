package store

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/jsonsemantic"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// mirrorSave owns the local half of a remote credential save. The caller
// holds the root, path and target locks from before stage through either
// committed or rollback. Each backend owns its remote preconditions and
// decides whether a lost acknowledgement can be verified.
type mirrorSave struct {
	store               string
	root                *os.Root
	relative, path      string
	auth                *cliproxyauth.Auth
	original, installed authFileSnapshot
	runtime             authRuntimeSnapshot
	data                []byte
}

func (change *mirrorSave) stage(ctx context.Context, createOnly bool, expected string) error {
	snapshot, err := captureAuthFileSnapshot(change.root, change.relative)
	if err != nil {
		return err
	}
	if createOnly && snapshot.exists {
		return cliproxyauth.ErrAuthAlreadyExists
	}
	if errRetired := snapshot.rejectRetiredGeminiCLIAuthPersistence(); errRetired != nil {
		authfileguard.MarkRetired(change.path)
		return errRetired
	}
	if expected != "" && (!snapshot.exists || !cliproxyauth.SourceHashMatchesBytes(expected, snapshot.data)) {
		return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, authfileguard.ErrPersistGenerationStale)
	}
	change.original = snapshot
	change.runtime = captureAuthRuntimeSnapshot(change.auth)
	if errInstall := change.install(ctx); errInstall != nil {
		return mapAuthCreateGenerationConflict(createOnly, errInstall)
	}
	if change.auth.Attributes == nil {
		change.auth.Attributes = make(map[string]string)
	}
	change.auth.Attributes["path"] = change.path
	if strings.TrimSpace(change.auth.FileName) == "" {
		change.auth.FileName = change.auth.ID
	}
	return nil
}

func (change *mirrorSave) install(ctx context.Context) error {
	if change.auth.Storage != nil {
		data, err := prepareAuthStorageData(change.auth, change.runtime)
		if err != nil {
			return fmt.Errorf("%s: produce storage auth: %w", change.store, err)
		}
		if errWrite := change.write(ctx, data); errWrite != nil {
			return fmt.Errorf("%s: persist storage auth: %w", change.store, errWrite)
		}
		if errSync := cliproxyauth.SyncPersistedMetadataAndSourceHash(change.auth, data); errSync != nil {
			cause := fmt.Errorf("%s: sync persisted storage auth: %w", change.store, errSync)
			errRollback := change.undoWrite(ctx, cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeCommitted, cause))
			change.runtime.restore(change.auth)
			return errRollback
		}
		return nil
	}
	if change.auth.Metadata == nil {
		return fmt.Errorf("%s: nothing to persist for %s", change.store, change.auth.ID)
	}
	raw, err := cliproxyauth.CanonicalMetadataBytes(change.auth)
	if err != nil {
		return fmt.Errorf("%s: canonicalize metadata: %w", change.store, err)
	}
	if change.original.exists && jsonsemantic.Equal(change.original.data, raw) {
		// Preserve exact bytes on a semantic no-op. The no-op does not go
		// through the atomic writer, so check the observed file generation here.
		current, errRead := captureAuthFileSnapshot(change.root, change.relative)
		if errRead != nil {
			return fmt.Errorf("%s: read existing metadata: %w", change.store, errRead)
		}
		if !sameAuthFileGeneration(current, change.original) {
			return authfileguard.ErrPersistGenerationStale
		}
		change.installed = change.original
		change.data = change.original.data
	} else if errWrite := change.write(ctx, raw); errWrite != nil {
		return fmt.Errorf("%s: persist auth file: %w", change.store, errWrite)
	}
	cliproxyauth.SetSourceHashAttribute(change.auth, raw)
	return nil
}

func (change *mirrorSave) write(ctx context.Context, data []byte) error {
	installed, err := writeAuthFileAtomicallyAtRootWithReceiptTransactionTargetLockedContext(ctx, change.root, change.relative, data, &change.original)
	change.installed = installed
	if err != nil {
		err = change.undoWrite(ctx, err)
		change.runtime.restore(change.auth)
		if errors.Is(err, cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly) {
			authfileguard.MarkRetired(change.path)
		}
		return err
	}
	change.data = data
	return nil
}

func (change *mirrorSave) undoWrite(ctx context.Context, err error) error {
	return rollBackCommittedAuthFileWriteAtRootTransactionTargetLockedContext(authRollbackContext(ctx), change.root, change.relative, change.installed, change.original, err)
}

func (change *mirrorSave) rollback(ctx context.Context) error {
	err := restoreAuthFileSnapshotAtRootTransactionTargetLockedContext(authRollbackContext(ctx), change.root, change.relative, change.installed, change.original)
	change.runtime.restore(change.auth)
	return err
}

// If the remote was never changed, a complete local rollback is sufficient
// to report a retryable conflict. Never mask an uncertain local generation.
func (change *mirrorSave) abort(ctx context.Context, cause error, step string) error {
	rollback := change.rollback(ctx)
	outcome := cliproxyauth.SaveOutcomeUncertain
	if authFileRollbackCompleted(rollback) {
		outcome = cliproxyauth.SaveOutcomeRolledBack
	}
	return cliproxyauth.NewSaveOutcomeError(outcome, errors.Join(cause, wrapOptionalError(change.store+": roll back local auth after "+step, rollback)))
}

func (change *mirrorSave) committed(ctx context.Context) {
	markProxyBindingMemoryPersistence(ctx, change.auth, change.path, change.data)
}

// The database and object mirrors have identical lock order and cleanup
// semantics. Git additionally holds its repository lock and uses its own root.
type mirrorLocks struct {
	root   func(context.Context, *os.Root) (func() error, error)
	target func(context.Context, *os.Root, string) (func() error, error)
}

func (change *mirrorSave) withLocks(ctx context.Context, locks mirrorLocks, requireAbsent bool, expectedSourceHash string, save func() error) (savedPath string, resultErr error) {
	root, path, relativePath, auth := change.root, change.path, change.relative, change.auth
	committed := false
	unlockRootMutation, errMutationLock := locks.root(ctx, root)
	if errMutationLock != nil {
		return "", fmt.Errorf("%s: lock auth root for save: %w", change.store, errMutationLock)
	}
	defer func() {
		resultErr = joinAuthSaveCleanupError(resultErr, unlockRootMutation(), committed)
	}()
	unlockPath, errPathLock := authfileguard.LockContext(ctx, path)
	if errPathLock != nil {
		return "", fmt.Errorf("%s: lock auth path for save: %w", change.store, errPathLock)
	}
	defer unlockPath()
	if err := mkdirAuthDirectoriesAtRoot(root, filepath.Dir(relativePath), 0o700); err != nil {
		return "", fmt.Errorf("%s: create auth directory: %w", change.store, err)
	}
	unlockTarget, errTargetLock := locks.target(ctx, root, relativePath)
	if errTargetLock != nil {
		return "", fmt.Errorf("%s: lock persistent auth target for save: %w", change.store, errTargetLock)
	}
	defer func() {
		resultErr = joinAuthSaveCleanupError(resultErr, unlockTarget(), committed)
	}()
	if auth.Disabled && !requireAbsent && expectedSourceHash == "" {
		if _, statErr := root.Lstat(relativePath); errors.Is(statErr, fs.ErrNotExist) {
			return "", nil
		}
	}
	if authfileguard.IsRetired(path) {
		return "", fmt.Errorf("%s: %w", change.store, cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly)
	}
	if authfileguard.IsQuarantined(path) {
		return "", fmt.Errorf("%s: auth deletion is still pending: %w", change.store, authfileguard.ErrDeleteGenerationUncertain)
	}
	if requireAbsent {
		earlySnapshot, errEarlySnapshot := captureAuthFileSnapshot(root, relativePath)
		if errEarlySnapshot != nil {
			return "", errEarlySnapshot
		}
		if earlySnapshot.exists {
			return "", cliproxyauth.ErrAuthAlreadyExists
		}
	}

	if err := save(); err != nil {
		return "", err
	}
	committed = true
	change.committed(ctx)
	return path, nil
}
