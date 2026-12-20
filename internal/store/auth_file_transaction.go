package store

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	internalauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type authFileSnapshot struct {
	data   []byte
	mode   fs.FileMode
	info   fs.FileInfo
	exists bool
}

type authRuntimeSnapshot struct {
	metadata        map[string]any
	attributes      map[string]string
	disabled        bool
	fileName        string
	storageSetter   internalauth.MetadataSetter
	storageMetadata map[string]any
	storageSnapshot bool
}

var errReservedAuthLockPath = errors.New("auth path uses a reserved lock name")

func rejectReservedAuthLockPath(path string) error {
	if authfileguard.IsPersistentLockPath(path) {
		return errReservedAuthLockPath
	}
	return nil
}

func captureAuthRuntimeSnapshot(auth *cliproxyauth.Auth) authRuntimeSnapshot {
	snapshot := authRuntimeSnapshot{}
	if auth == nil {
		return snapshot
	}
	if auth.Metadata != nil {
		snapshot.metadata = make(map[string]any, len(auth.Metadata))
		for key, value := range auth.Metadata {
			snapshot.metadata[key] = value
		}
	}
	if auth.Attributes != nil {
		snapshot.attributes = make(map[string]string, len(auth.Attributes))
		for key, value := range auth.Attributes {
			snapshot.attributes[key] = value
		}
	}
	snapshot.disabled = auth.Disabled
	snapshot.fileName = auth.FileName
	if setter, ok := auth.Storage.(internalauth.MetadataSetter); ok {
		if snapshotter, okSnapshot := auth.Storage.(internalauth.MetadataSnapshotter); okSnapshot {
			snapshot.storageSetter = setter
			snapshot.storageMetadata = cloneAuthMetadata(snapshotter.MetadataSnapshot())
			snapshot.storageSnapshot = true
		}
	}
	return snapshot
}

func (s authRuntimeSnapshot) restore(auth *cliproxyauth.Auth) {
	if auth == nil {
		return
	}
	auth.Metadata = s.metadata
	auth.Attributes = s.attributes
	auth.Disabled = s.disabled
	auth.FileName = s.fileName
	if s.storageSetter != nil {
		s.storageSetter.SetMetadata(cloneAuthMetadata(s.storageMetadata))
	}
}

func cloneAuthMetadata(metadata map[string]any) map[string]any {
	if metadata == nil {
		return nil
	}
	cloned := make(map[string]any, len(metadata))
	for key, value := range metadata {
		cloned[key] = value
	}
	return cloned
}

func authSaveVerificationContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return context.WithoutCancel(ctx)
}

func authRollbackContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return context.WithoutCancel(ctx)
}

type authDeleteProbeState uint8

const (
	authDeleteProbeAbsent authDeleteProbeState = iota
	authDeleteProbeOriginal
	authDeleteProbeReplaced
)

func removeAuthFileAtRoot(root *os.Root, name string) (err error) {
	return removeAuthFileAtRootContext(context.Background(), root, name)
}

func removeAuthFileAtRootContext(ctx context.Context, root *os.Root, name string) error {
	return removeAuthFileAtRootWithLocks(ctx, root, name, false, false, false)
}

func removeAuthFileAtRootTransactionLockedContext(ctx context.Context, root *os.Root, name string) error {
	return removeAuthFileAtRootWithLocks(ctx, root, name, true, true, false)
}

func removeAuthFileAtRootTransactionTargetLockedContext(ctx context.Context, root *os.Root, name string) error {
	return removeAuthFileAtRootWithLocks(ctx, root, name, true, true, true)
}

func removeAuthFileAtRootWithLocks(ctx context.Context, root *os.Root, name string, rootMutationLocked, pathLocked, targetLocked bool) (err error) {
	if root == nil {
		return errors.New("auth store: remove auth file: root is nil")
	}
	if !rootMutationLocked {
		unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(ctx, root)
		if errMutationLock != nil {
			return fmt.Errorf("auth store: lock auth root for removal: %w", errMutationLock)
		}
		defer func() { err = errors.Join(err, unlockRootMutation()) }()
	}
	if !targetLocked {
		unlockTarget, errLock := lockAuthSnapshotTargetContext(ctx, root, name, pathLocked)
		if errLock != nil {
			return errLock
		}
		defer func() { err = errors.Join(err, unlockTarget()) }()
	}
	parent, leaf, closeParent, errParent := openAuthSnapshotParent(root, name)
	if errParent != nil {
		if errors.Is(errParent, fs.ErrNotExist) {
			return nil
		}
		return errParent
	}
	if closeParent != nil {
		defer func() { err = errors.Join(err, closeParent()) }()
	}
	if errParentIdentity := revalidateAuthSnapshotParent(root, name, parent); errParentIdentity != nil {
		return errParentIdentity
	}
	if errRemove := parent.Remove(leaf); errRemove != nil {
		if errors.Is(errRemove, fs.ErrNotExist) {
			return nil
		}
		return errRemove
	}
	if errSync := syncAuthSnapshotDirectory(parent); errSync != nil {
		return errSync
	}
	return revalidateAuthSnapshotParent(root, name, parent)
}

func mkdirAuthDirectoriesAtRoot(root *os.Root, relativePath string, mode fs.FileMode) error {
	if errMkdir := root.MkdirAll(relativePath, mode); errMkdir != nil {
		return errMkdir
	}
	clean := filepath.Clean(relativePath)
	if clean == "." {
		return nil
	}
	parent := "."
	for _, component := range strings.Split(clean, string(filepath.Separator)) {
		if component == "" || component == "." {
			continue
		}
		if errSync := syncAuthSnapshotDirectoryAt(root, parent); errSync != nil {
			return errSync
		}
		parent = filepath.Join(parent, component)
	}
	return nil
}

func clearAuthDirectoryAtRoot(root *os.Root) (err error) {
	if root == nil {
		return errors.New("auth store: clear auth directory: root is nil")
	}
	unlockRoot, errLock := authfileguard.LockRootRebuild(root)
	if errLock != nil {
		return fmt.Errorf("auth store: lock auth directory for reset: %w", errLock)
	}
	defer func() { err = errors.Join(err, unlockRoot()) }()
	return clearAuthDirectoryAtRootLocked(root)
}

func clearAuthDirectoryAtRootLocked(root *os.Root) error {
	_, err := clearAuthDirectoryContentsAtRoot(root)
	return err
}

func clearAuthDirectoryContentsAtRoot(root *os.Root) (keptLock bool, err error) {
	directory, errOpen := root.Open(".")
	if errOpen != nil {
		return false, fmt.Errorf("auth store: open auth directory for reset: %w", errOpen)
	}
	entries, errRead := directory.ReadDir(-1)
	errClose := directory.Close()
	if errRead != nil || errClose != nil {
		return false, errors.Join(errRead, errClose)
	}
	for _, entry := range entries {
		if entry == nil {
			continue
		}
		name := entry.Name()
		info, errInfo := root.Lstat(name)
		if errInfo != nil {
			return keptLock, fmt.Errorf("auth store: inspect auth mirror entry %s: %w", name, errInfo)
		}
		if authfileguard.IsPersistentLockFileName(name) && info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular() {
			keptLock = true
			continue
		}
		if info.IsDir() {
			child, errChild := root.OpenRoot(name)
			if errChild != nil {
				return keptLock, fmt.Errorf("auth store: open auth mirror directory %s: %w", name, errChild)
			}
			childKeptLock, errClear := clearAuthDirectoryContentsAtRoot(child)
			errCloseChild := child.Close()
			if errClear != nil || errCloseChild != nil {
				return keptLock, errors.Join(errClear, errCloseChild)
			}
			if childKeptLock {
				keptLock = true
				continue
			}
		}
		if errRemove := root.Remove(name); errRemove != nil {
			return keptLock, fmt.Errorf("auth store: remove auth mirror entry %s: %w", name, errRemove)
		}
	}
	return keptLock, syncAuthSnapshotDirectory(root)
}

func syncAuthSnapshotDirectoryAt(root *os.Root, relativePath string) (err error) {
	directoryRoot := root
	if relativePath != "." {
		opened, errOpen := root.OpenRoot(relativePath)
		if errOpen != nil {
			return errOpen
		}
		directoryRoot = opened
		defer func() { err = errors.Join(err, closeAuthSnapshotRoot(opened)) }()
	}
	return syncAuthSnapshotDirectory(directoryRoot)
}

func deleteAuthFileTransaction(root *os.Root, name string, prepareDelete func(authFileSnapshot) error, deleteRemote func() error, probeRemote func() (authDeleteProbeState, error)) (resultErr error) {
	return deleteAuthFileTransactionContext(context.Background(), root, name, prepareDelete, deleteRemote, probeRemote)
}

func deleteAuthFileTransactionContext(ctx context.Context, root *os.Root, name string, prepareDelete func(authFileSnapshot) error, deleteRemote func() error, probeRemote func() (authDeleteProbeState, error)) error {
	return deleteAuthFileTransactionWithLocks(ctx, root, name, prepareDelete, deleteRemote, probeRemote, false, false, false)
}

func deleteAuthFileTransactionLockedContext(ctx context.Context, root *os.Root, name string, prepareDelete func(authFileSnapshot) error, deleteRemote func() error, probeRemote func() (authDeleteProbeState, error)) error {
	return deleteAuthFileTransactionWithLocks(ctx, root, name, prepareDelete, deleteRemote, probeRemote, true, true, false)
}

func deleteAuthFileTransactionTargetLockedContext(ctx context.Context, root *os.Root, name string, prepareDelete func(authFileSnapshot) error, deleteRemote func() error, probeRemote func() (authDeleteProbeState, error)) error {
	return deleteAuthFileTransactionWithLocks(ctx, root, name, prepareDelete, deleteRemote, probeRemote, true, true, true)
}

func deleteAuthFileTransactionWithLocks(ctx context.Context, root *os.Root, name string, prepareDelete func(authFileSnapshot) error, deleteRemote func() error, probeRemote func() (authDeleteProbeState, error), rootMutationLocked, pathLocked, targetLocked bool) (resultErr error) {
	if root == nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errors.New("auth store: root is nil"))
	}
	if prepareDelete == nil || deleteRemote == nil || probeRemote == nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errors.New("auth store: delete transaction is incomplete"))
	}
	if !rootMutationLocked {
		unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(ctx, root)
		if errMutationLock != nil {
			return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth store: lock auth root for deletion: %w", errMutationLock))
		}
		defer func() {
			resultErr = joinAuthDeleteParentClose(resultErr, unlockRootMutation())
		}()
	}
	if !targetLocked {
		unlockTarget, errLock := lockAuthSnapshotTargetContext(ctx, root, name, pathLocked)
		if errLock != nil {
			return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth store: lock auth file before deletion: %w", errLock))
		}
		defer func() {
			resultErr = joinAuthDeleteParentClose(resultErr, unlockTarget())
		}()
	}
	parent, leaf, closeParent, errParent := openAuthSnapshotParent(root, name)
	if errParent != nil && !errors.Is(errParent, fs.ErrNotExist) {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth store: open auth parent: %w", errParent))
	}
	if closeParent != nil {
		defer func() {
			resultErr = joinAuthDeleteParentClose(resultErr, closeParent())
		}()
	}
	var original authFileSnapshot
	if parent != nil {
		if errParentIdentity := revalidateAuthSnapshotParent(root, name, parent); errParentIdentity != nil {
			return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errParentIdentity)
		}
		var errSnapshot error
		original, errSnapshot = captureAuthFileSnapshot(parent, leaf)
		if errSnapshot != nil {
			return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth store: inspect auth file before deletion: %w", errSnapshot))
		}
	}
	if errPrepare := prepareDelete(original); errPrepare != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth store: persist delete quarantine: %w", errPrepare))
	}
	if parent == nil {
		preparedParent, preparedLeaf, closePreparedParent, errPreparedParent := openAuthSnapshotParent(root, name)
		if errPreparedParent != nil && !errors.Is(errPreparedParent, fs.ErrNotExist) {
			return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeUncertain, fmt.Errorf("auth store: reopen auth parent after persisting quarantine: %w", errPreparedParent))
		}
		if preparedParent != nil {
			parent = preparedParent
			leaf = preparedLeaf
			if closePreparedParent != nil {
				defer func() {
					resultErr = joinAuthDeleteParentClose(resultErr, closePreparedParent())
				}()
			}
		}
	}
	if parent != nil {
		if original.exists {
			if errRemove := removeExpectedAuthSnapshot(parent, leaf, original, syncAuthSnapshotDirectory); errRemove != nil {
				return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeUncertain, fmt.Errorf("auth store: delete auth file after persisting quarantine: %w", errRemove))
			}
		} else {
			current, errCurrent := captureAuthFileSnapshot(parent, leaf)
			if errCurrent != nil {
				return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeUncertain, fmt.Errorf("auth store: revalidate missing auth after persisting quarantine: %w", errCurrent))
			}
			if !sameAuthFileGeneration(current, original) {
				return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeUncertain, authfileguard.ErrPersistGenerationStale)
			}
		}
		if errParentIdentity := revalidateAuthSnapshotParent(root, name, parent); errParentIdentity != nil {
			return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeUncertain, errParentIdentity)
		}
	}

	errDelete := deleteRemote()
	remoteState, errProbe := probeRemote()
	if errProbe != nil {
		return cliproxyauth.NewDeleteOutcomeError(
			cliproxyauth.DeleteOutcomeUncertain,
			errors.Join(errDelete, fmt.Errorf("auth store: probe remote deletion: %w", errProbe)),
		)
	}
	switch remoteState {
	case authDeleteProbeAbsent:
		if errDelete == nil {
			return nil
		}
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeCommitted, errDelete)
	case authDeleteProbeReplaced:
		if errDelete == nil {
			errDelete = errors.New("auth store: remote auth was replaced while confirming deletion")
		}
		return cliproxyauth.NewDeleteOutcomeError(
			cliproxyauth.DeleteOutcomeUncertain,
			fmt.Errorf("auth store: remote auth was replaced while confirming deletion: %w", errDelete),
		)
	default:
		if errDelete == nil {
			errDelete = errors.New("auth store: remote auth still exists after deletion")
		}
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeUncertain, errDelete)
	}
}

func durableAuthDelete(ctx context.Context, configPath, authDir, path string, expectedData []byte, backendKey, backendIdentity string, retrySafe, remoteExists bool, remoteData []byte) (context.Context, func() error, func() error) {
	if ctx == nil {
		ctx = context.Background()
	}
	generation := authfileguard.DeleteGenerationFromContext(ctx)
	if generation == nil {
		generation = authfileguard.NewDeleteGeneration(cliproxyauth.SourceHashFromBytes(expectedData))
	}
	deleteCtx := authfileguard.WithDeleteGeneration(ctx, generation)
	prepare := func() error {
		if remoteExists {
			expectedHash := generation.ExpectedHash()
			if expectedHash != "" && !cliproxyauth.SourceHashMatchesBytes(expectedHash, remoteData) {
				return authfileguard.ErrPersistGenerationStale
			}
		}
		if generation.CheckBackendIdentity(backendKey, backendIdentity, retrySafe, authfileguard.DeleteAttempt(ctx) == 0) != authfileguard.DeleteIdentityMatched {
			return authfileguard.ErrDeleteGenerationUncertain
		}
		return watcher.PersistAuthDeleteQuarantine(configPath, authDir, path, generation)
	}
	clear := func() error {
		return watcher.ClearAuthDeleteQuarantine(configPath, authDir, path, generation)
	}
	return deleteCtx, prepare, clear
}

func finishDurableAuthDelete(errDelete error, clear func() error) error {
	if !deleteOutcomeIsCommitted(errDelete) || clear == nil {
		return errDelete
	}
	if errClear := clear(); errClear != nil {
		return cliproxyauth.NewDeleteOutcomeError(
			cliproxyauth.DeleteOutcomeCommitted,
			errors.Join(errDelete, fmt.Errorf("auth store: clear delete quarantine: %w", errClear)),
		)
	}
	return errDelete
}

func joinAuthDeleteParentClose(resultErr, errClose error) error {
	if errClose == nil {
		return resultErr
	}
	if deleteOutcomeIsCommitted(resultErr) {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeCommitted, errors.Join(resultErr, errClose))
	}
	return errors.Join(resultErr, errClose)
}

func deleteOutcomeIsCommitted(err error) bool {
	if err == nil {
		return true
	}
	outcome, ok := cliproxyauth.DeleteOutcomeFromError(err)
	return ok && outcome == cliproxyauth.DeleteOutcomeCommitted
}

func probeAuthDeleteResult(ctx context.Context, probe func(context.Context) (authDeleteProbeState, error)) (authDeleteProbeState, error) {
	return probe(authRollbackContext(ctx))
}

type authDeleteGenerationResult uint8

const (
	authDeleteGenerationUncertain authDeleteGenerationResult = iota
	authDeleteGenerationMatched
	authDeleteGenerationReplaced
)

func matchExpectedAuthDeleteGeneration(ctx context.Context, backendKey, backendIdentity string, retrySafe bool, remoteData []byte) authDeleteGenerationResult {
	generation := authfileguard.DeleteGenerationFromContext(ctx)
	if generation == nil {
		return authDeleteGenerationMatched
	}
	expectedHash := generation.ExpectedHash()
	if expectedHash != "" && !cliproxyauth.SourceHashMatchesBytes(expectedHash, remoteData) {
		return authDeleteGenerationReplaced
	}
	if generation.CheckBackendIdentity(backendKey, backendIdentity, retrySafe, authfileguard.DeleteIdentityBindingAllowed(ctx)) != authfileguard.DeleteIdentityMatched {
		return authDeleteGenerationUncertain
	}
	return authDeleteGenerationMatched
}
