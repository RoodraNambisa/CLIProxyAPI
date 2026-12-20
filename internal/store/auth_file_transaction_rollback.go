package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
	internalauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func restoreAuthFileSnapshotAtRoot(root *os.Root, name string, installed, original authFileSnapshot) error {
	return restoreAuthFileSnapshotAtRootContext(context.Background(), root, name, installed, original)
}

func restoreAuthFileSnapshotAtRootContext(ctx context.Context, root *os.Root, name string, installed, original authFileSnapshot) error {
	return restoreAuthFileSnapshotAtRootWithLocks(ctx, root, name, installed, original, false, false, false)
}

func restoreAuthFileSnapshotAtRootTransactionLockedContext(ctx context.Context, root *os.Root, name string, installed, original authFileSnapshot) error {
	return restoreAuthFileSnapshotAtRootWithLocks(ctx, root, name, installed, original, true, true, false)
}

func restoreAuthFileSnapshotAtRootTransactionTargetLockedContext(ctx context.Context, root *os.Root, name string, installed, original authFileSnapshot) error {
	return restoreAuthFileSnapshotAtRootWithLocks(ctx, root, name, installed, original, true, true, true)
}

func restoreAuthFileSnapshotAtRootWithLocks(ctx context.Context, root *os.Root, name string, installed, original authFileSnapshot, rootMutationLocked, pathLocked, targetLocked bool) (err error) {
	if root == nil {
		return errors.New("auth store: restore auth snapshot: root is nil")
	}
	committed := false
	if !rootMutationLocked {
		unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(ctx, root)
		if errMutationLock != nil {
			return fmt.Errorf("auth store: lock auth root for rollback: %w", errMutationLock)
		}
		defer func() { err = joinAuthSaveCleanupError(err, unlockRootMutation(), committed) }()
	}
	parent, leaf, closeParent, errParent := openAuthSnapshotParent(root, name)
	if errParent != nil {
		return fmt.Errorf("auth store: open auth parent for rollback: %w", errParent)
	}
	if closeParent != nil {
		defer func() { err = joinAuthSaveCleanupError(err, closeParent(), committed) }()
	}
	if !targetLocked {
		unlockTarget, errLock := lockAuthSnapshotTargetContext(ctx, root, name, pathLocked)
		if errLock != nil {
			return fmt.Errorf("auth store: lock local auth during rollback: %w", errLock)
		}
		defer func() { err = joinAuthSaveCleanupError(err, unlockTarget(), committed) }()
	}
	if errParentIdentity := revalidateAuthSnapshotParent(root, name, parent); errParentIdentity != nil {
		return errParentIdentity
	}
	current, errCurrent := captureAuthFileSnapshot(parent, leaf)
	if errCurrent != nil {
		return fmt.Errorf("auth store: inspect local auth before rollback: %w", errCurrent)
	}
	if !sameAuthFileGeneration(current, installed) {
		return authfileguard.ErrPersistGenerationStale
	}
	if original.exists {
		if bytes.Equal(current.data, original.data) && current.mode.Perm() == original.mode.Perm() {
			committed = true
			return nil
		}
		if errRetired := current.rejectRetiredGeminiCLIAuthPersistence(); errRetired != nil {
			return errRetired
		}
		if errWrite := restoreAuthSnapshotAfterSyncFailure(parent, leaf, &original, &current, syncAuthSnapshotDirectory); errWrite != nil {
			return fmt.Errorf("auth store: restore local auth snapshot: %w", errWrite)
		}
		if errParentIdentity := revalidateAuthSnapshotParent(root, name, parent); errParentIdentity != nil {
			return errParentIdentity
		}
		committed = true
		return nil
	}
	if errRemove := removeExpectedAuthSnapshot(parent, leaf, current, syncAuthSnapshotDirectory); errRemove != nil {
		return fmt.Errorf("auth store: remove local auth during rollback: %w", errRemove)
	}
	if errParentIdentity := revalidateAuthSnapshotParent(root, name, parent); errParentIdentity != nil {
		return errParentIdentity
	}
	committed = true
	return nil
}

func rollBackCommittedAuthFileWriteAtRoot(root *os.Root, name string, installed, original authFileSnapshot, writeErr error) error {
	return rollBackCommittedAuthFileWriteAtRootContext(context.Background(), root, name, installed, original, writeErr)
}

func rollBackCommittedAuthFileWriteAtRootContext(ctx context.Context, root *os.Root, name string, installed, original authFileSnapshot, writeErr error) error {
	return rollBackCommittedAuthFileWriteAtRootWithLocks(ctx, root, name, installed, original, writeErr, false, false, false)
}

func rollBackCommittedAuthFileWriteAtRootTransactionLockedContext(ctx context.Context, root *os.Root, name string, installed, original authFileSnapshot, writeErr error) error {
	return rollBackCommittedAuthFileWriteAtRootWithLocks(ctx, root, name, installed, original, writeErr, true, true, false)
}

func rollBackCommittedAuthFileWriteAtRootTransactionTargetLockedContext(ctx context.Context, root *os.Root, name string, installed, original authFileSnapshot, writeErr error) error {
	return rollBackCommittedAuthFileWriteAtRootWithLocks(ctx, root, name, installed, original, writeErr, true, true, true)
}

func rollBackCommittedAuthFileWriteAtRootWithLocks(ctx context.Context, root *os.Root, name string, installed, original authFileSnapshot, writeErr error, rootMutationLocked, pathLocked, targetLocked bool) error {
	outcome, explicit := cliproxyauth.SaveOutcomeFromError(writeErr)
	if !explicit || outcome != cliproxyauth.SaveOutcomeCommitted {
		return writeErr
	}
	errRollback := restoreAuthFileSnapshotAtRootWithLocks(ctx, root, name, installed, original, rootMutationLocked, pathLocked, targetLocked)
	errResult := errors.Join(writeErr, wrapOptionalError("auth store: roll back committed local auth write", errRollback))
	if authFileRollbackCompleted(errRollback) {
		return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, errResult)
	}
	return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeUncertain, errResult)
}

func authFileRollbackCompleted(err error) bool {
	if err == nil {
		return true
	}
	outcome, explicit := cliproxyauth.SaveOutcomeFromError(err)
	return explicit && outcome == cliproxyauth.SaveOutcomeCommitted
}

func mapAuthCreateGenerationConflict(requireAbsent bool, err error) error {
	if !requireAbsent || !errors.Is(err, authfileguard.ErrPersistGenerationStale) {
		return err
	}
	outcome, explicit := cliproxyauth.SaveOutcomeFromError(err)
	if explicit && outcome != cliproxyauth.SaveOutcomeRolledBack {
		return err
	}
	mapped := errors.Join(cliproxyauth.ErrAuthAlreadyExists, err)
	if explicit {
		return cliproxyauth.NewSaveOutcomeError(outcome, mapped)
	}
	return mapped
}

func removeAuthFileAtRootForSnapshot(root *os.Root, name string, expected authFileSnapshot) (err error) {
	return removeAuthFileAtRootForSnapshotContext(context.Background(), root, name, expected)
}

func removeAuthFileAtRootForSnapshotContext(ctx context.Context, root *os.Root, name string, expected authFileSnapshot) error {
	return removeAuthFileAtRootForSnapshotWithLocks(ctx, root, name, expected, false, false)
}

func removeAuthFileAtRootForSnapshotWithLocks(ctx context.Context, root *os.Root, name string, expected authFileSnapshot, rootMutationLocked, pathLocked bool) (err error) {
	committed := false
	if root == nil {
		return errors.New("auth store: remove auth snapshot: root is nil")
	}
	if !rootMutationLocked {
		unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(ctx, root)
		if errMutationLock != nil {
			return fmt.Errorf("auth store: lock auth root for rollback: %w", errMutationLock)
		}
		defer func() { err = joinAuthSaveCleanupError(err, unlockRootMutation(), committed) }()
	}
	parent, leaf, closeParent, errParent := openAuthSnapshotParent(root, name)
	if errParent != nil {
		return fmt.Errorf("auth store: open auth parent for rollback: %w", errParent)
	}
	if closeParent != nil {
		defer func() { err = joinAuthSaveCleanupError(err, closeParent(), committed) }()
	}
	unlockTarget, errLock := lockAuthSnapshotTargetContext(ctx, root, name, pathLocked)
	if errLock != nil {
		return fmt.Errorf("auth store: lock local auth during rollback: %w", errLock)
	}
	defer func() { err = joinAuthSaveCleanupError(err, unlockTarget(), committed) }()
	if errParentIdentity := revalidateAuthSnapshotParent(root, name, parent); errParentIdentity != nil {
		return errParentIdentity
	}
	current, errCurrent := captureAuthFileSnapshot(parent, leaf)
	if errCurrent != nil {
		return fmt.Errorf("auth store: inspect local auth during rollback: %w", errCurrent)
	}
	if !sameAuthFileGeneration(current, expected) {
		return authfileguard.ErrPersistGenerationStale
	}
	if errRemove := removeExpectedAuthSnapshot(parent, leaf, expected, syncAuthSnapshotDirectory); errRemove != nil {
		return fmt.Errorf("auth store: remove local auth during rollback: %w", errRemove)
	}
	if errParentIdentity := revalidateAuthSnapshotParent(root, name, parent); errParentIdentity != nil {
		return errParentIdentity
	}
	committed = true
	return nil
}

func restoreAuthFileSnapshotAtPath(path string, installed, original authFileSnapshot) (err error) {
	return restoreAuthFileSnapshotAtPathContext(context.Background(), path, installed, original)
}

func restoreAuthFileSnapshotAtPathContext(ctx context.Context, path string, installed, original authFileSnapshot) (err error) {
	root, errRoot := os.OpenRoot(filepath.Dir(path))
	if errRoot != nil {
		return fmt.Errorf("auth store: open auth directory for rollback: %w", errRoot)
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			err = errors.Join(err, fmt.Errorf("auth store: close auth directory after rollback: %w", errClose))
		}
	}()
	return restoreAuthFileSnapshotAtRootContext(ctx, root, filepath.Base(path), installed, original)
}

func openAuthSnapshotParent(root *os.Root, name string) (*os.Root, string, func() error, error) {
	clean := filepath.Clean(filepath.FromSlash(strings.TrimSpace(name)))
	if clean == "." || clean == ".." || filepath.IsAbs(clean) || filepath.VolumeName(clean) != "" || strings.HasPrefix(clean, ".."+string(os.PathSeparator)) {
		return nil, "", nil, fmt.Errorf("invalid root-relative auth path %q", name)
	}
	parts := strings.Split(clean, string(os.PathSeparator))
	current := root
	owned := false
	closeCurrent := func() error {
		if owned {
			return closeAuthSnapshotRoot(current)
		}
		return nil
	}
	for _, component := range parts[:len(parts)-1] {
		before, errBefore := current.Lstat(component)
		if errBefore != nil {
			return nil, "", nil, errors.Join(errBefore, closeCurrent())
		}
		if errValidate := validateAuthSnapshotDirectory(component, before); errValidate != nil {
			return nil, "", nil, errors.Join(errValidate, closeCurrent())
		}
		next, errOpen := current.OpenRoot(component)
		if errOpen != nil {
			return nil, "", nil, errors.Join(errOpen, closeCurrent())
		}
		opened, errOpened := next.Stat(".")
		if errOpened != nil {
			return nil, "", nil, errors.Join(errOpened, closeAuthSnapshotRoot(next), closeCurrent())
		}
		after, errAfter := current.Lstat(component)
		if errAfter != nil {
			return nil, "", nil, errors.Join(errAfter, closeAuthSnapshotRoot(next), closeCurrent())
		}
		if errValidate := validateAuthSnapshotDirectory(component, after); errValidate != nil {
			return nil, "", nil, errors.Join(errValidate, closeAuthSnapshotRoot(next), closeCurrent())
		}
		if !os.SameFile(before, opened) || !os.SameFile(after, opened) {
			return nil, "", nil, errors.Join(
				fmt.Errorf("auth path component %s changed while opening", component),
				closeAuthSnapshotRoot(next),
				closeCurrent(),
			)
		}
		if errClose := closeCurrent(); errClose != nil {
			return nil, "", nil, errors.Join(errClose, closeAuthSnapshotRoot(next))
		}
		current = next
		owned = true
	}
	if !owned {
		return current, parts[len(parts)-1], nil, nil
	}
	return current, parts[len(parts)-1], func() error { return closeAuthSnapshotRoot(current) }, nil
}

func revalidateAuthSnapshotParent(root *os.Root, name string, opened *os.Root) (err error) {
	if root == nil || opened == nil {
		return authfileguard.ErrPersistGenerationStale
	}
	if errRootIdentity := revalidateAuthSnapshotRoot(root); errRootIdentity != nil {
		return errRootIdentity
	}
	live, _, closeLive, errLive := openAuthSnapshotParent(root, name)
	if errLive != nil {
		return errors.Join(authfileguard.ErrPersistGenerationStale, errLive)
	}
	if closeLive != nil {
		defer func() { err = errors.Join(err, closeLive()) }()
	}
	openedInfo, errOpened := opened.Stat(".")
	liveInfo, errLiveInfo := live.Stat(".")
	if errOpened != nil || errLiveInfo != nil || !os.SameFile(openedInfo, liveInfo) {
		return errors.Join(errOpened, errLiveInfo, authfileguard.ErrPersistGenerationStale)
	}
	return revalidateAuthSnapshotRoot(root)
}

func revalidateAuthSnapshotRoot(root *os.Root) (err error) {
	if root == nil {
		return authfileguard.ErrPersistGenerationStale
	}
	openedInfo, errOpened := root.Stat(".")
	live, errLive := os.OpenRoot(root.Name())
	if errOpened != nil || errLive != nil {
		return errors.Join(errOpened, errLive, authfileguard.ErrPersistGenerationStale)
	}
	defer func() { err = errors.Join(err, live.Close()) }()
	liveInfo, errLiveInfo := live.Stat(".")
	if errLiveInfo != nil || !os.SameFile(openedInfo, liveInfo) {
		return errors.Join(errLiveInfo, authfileguard.ErrPersistGenerationStale)
	}
	return nil
}

func closeAuthSnapshotRoot(root *os.Root) error {
	if errClose := root.Close(); errClose != nil {
		return fmt.Errorf("auth store: close snapshot root: %w", errClose)
	}
	return nil
}

func validateAuthSnapshotDirectory(name string, info fs.FileInfo) error {
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("auth path component %s is a symbolic link", name)
	}
	if !info.IsDir() {
		return fmt.Errorf("auth path component %s is not a directory", name)
	}
	return nil
}

func validateAuthSnapshotRegularFile(name string, info fs.FileInfo) error {
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("auth store: capture auth file before persistence: %s is a symbolic link", name)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("auth store: capture auth file before persistence: %s is not a regular file", name)
	}
	return nil
}

func (s authFileSnapshot) rejectRetiredGeminiCLIAuthPersistence() error {
	if errRetired := cliproxyauth.RejectRetiredGeminiCLIAuthFileMutation(s.data); errRetired != nil {
		return fmt.Errorf("auth store: %w", errRetired)
	}
	return nil
}

func captureAuthFileSnapshotAtPath(path string) (snapshot authFileSnapshot, err error) {
	root, errRoot := os.OpenRoot(filepath.Dir(path))
	if errRoot != nil {
		return authFileSnapshot{}, fmt.Errorf("auth store: open auth snapshot directory: %w", errRoot)
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			err = errors.Join(err, fmt.Errorf("auth store: close auth snapshot directory: %w", errClose))
		}
	}()
	return captureAuthFileSnapshot(root, filepath.Base(path))
}

func produceAuthStorageData(storage internalauth.TokenStorage) (data []byte, err error) {
	if storage == nil {
		return nil, errors.New("auth store: token storage is nil")
	}
	if marshaler, ok := storage.(internalauth.TokenDataMarshaler); ok {
		data, err = marshaler.MarshalTokenData()
	} else {
		sandbox, errTemp := os.MkdirTemp("", ".cli-proxy-auth-storage-")
		if errTemp != nil {
			return nil, fmt.Errorf("auth store: create storage sandbox: %w", errTemp)
		}
		defer func() {
			if errRemove := os.RemoveAll(sandbox); errRemove != nil {
				err = errors.Join(err, fmt.Errorf("auth store: remove storage sandbox: %w", errRemove))
			}
		}()
		outputPath := filepath.Join(sandbox, "token-"+uuid.NewString()+".json")
		if errSave := storage.SaveTokenToFile(outputPath); errSave != nil {
			return nil, errSave
		}
		info, errInfo := os.Lstat(outputPath)
		if errInfo != nil {
			return nil, fmt.Errorf("auth store: inspect storage output: %w", errInfo)
		}
		if !info.Mode().IsRegular() {
			return nil, errors.New("auth store: storage output is not a regular file")
		}
		data, err = os.ReadFile(outputPath)
	}
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, errors.New("auth store: persisted auth is empty")
	}
	var metadata map[string]any
	if errJSON := json.Unmarshal(data, &metadata); errJSON != nil {
		return nil, fmt.Errorf("auth store: persisted auth is invalid JSON: %w", errJSON)
	}
	if metadata == nil {
		return nil, errors.New("auth store: persisted auth must be a JSON object")
	}
	return data, nil
}

func prepareAuthStorageData(auth *cliproxyauth.Auth, snapshot authRuntimeSnapshot) ([]byte, error) {
	if auth == nil || auth.Storage == nil {
		return nil, errors.New("auth store: token storage is nil")
	}
	if setter, ok := auth.Storage.(internalauth.MetadataSetter); ok {
		setter.SetMetadata(cliproxyauth.MetadataWithDisabled(auth))
	}
	data, err := produceAuthStorageData(auth.Storage)
	if err == nil {
		if errRetired := cliproxyauth.RejectRetiredGeminiCLIAuthFileMutation(data); errRetired != nil {
			err = fmt.Errorf("auth store: %w", errRetired)
		}
	}
	if err != nil {
		snapshot.restore(auth)
	}
	return data, err
}
