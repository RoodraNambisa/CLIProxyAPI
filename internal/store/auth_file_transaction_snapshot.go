package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func captureAuthFileSnapshot(root *os.Root, name string) (snapshot authFileSnapshot, err error) {
	if root == nil {
		return authFileSnapshot{}, errors.New("auth store: capture auth file before persistence: root is nil")
	}
	parent, leaf, closeParent, errParent := openAuthSnapshotParent(root, name)
	if errParent != nil {
		if errors.Is(errParent, fs.ErrNotExist) {
			return authFileSnapshot{}, nil
		}
		return authFileSnapshot{}, fmt.Errorf("auth store: capture auth file before persistence: %w", errParent)
	}
	if closeParent != nil {
		defer func() {
			if errClose := closeParent(); errClose != nil {
				err = errors.Join(err, errClose)
			}
		}()
	}

	before, errBefore := parent.Lstat(leaf)
	if errBefore != nil {
		if errors.Is(errBefore, fs.ErrNotExist) {
			return authFileSnapshot{}, nil
		}
		return authFileSnapshot{}, fmt.Errorf("auth store: capture auth file before persistence: inspect %s: %w", name, errBefore)
	}
	if errValidate := validateAuthSnapshotRegularFile(name, before); errValidate != nil {
		return authFileSnapshot{}, errValidate
	}

	file, errOpen := authfileguard.OpenSnapshotFile(parent, leaf)
	if errOpen != nil {
		return authFileSnapshot{}, fmt.Errorf("auth store: capture auth file before persistence: open %s: %w", name, errOpen)
	}
	defer func() {
		if errClose := file.Close(); errClose != nil {
			err = errors.Join(err, fmt.Errorf("auth store: close snapshot file %s: %w", name, errClose))
		}
	}()
	opened, errOpened := file.Stat()
	if errOpened != nil {
		return authFileSnapshot{}, fmt.Errorf("auth store: capture auth file before persistence: inspect opened %s: %w", name, errOpened)
	}
	if errValidate := validateAuthSnapshotRegularFile(name, opened); errValidate != nil {
		return authFileSnapshot{}, errValidate
	}
	after, errAfter := parent.Lstat(leaf)
	if errAfter != nil {
		return authFileSnapshot{}, fmt.Errorf("auth store: capture auth file before persistence: re-inspect %s: %w", name, errAfter)
	}
	if errValidate := validateAuthSnapshotRegularFile(name, after); errValidate != nil {
		return authFileSnapshot{}, errValidate
	}
	if !os.SameFile(before, opened) || !os.SameFile(after, opened) {
		return authFileSnapshot{}, fmt.Errorf("auth store: capture auth file before persistence: %s changed while opening", name)
	}

	data, errRead := io.ReadAll(file)
	if errRead != nil {
		return authFileSnapshot{}, fmt.Errorf("auth store: capture auth file before persistence: read %s: %w", name, errRead)
	}
	return authFileSnapshot{data: data, mode: opened.Mode().Perm(), info: opened, exists: true}, nil
}

func sameAuthFileGeneration(current, expected authFileSnapshot) bool {
	if current.exists != expected.exists {
		return false
	}
	if !current.exists {
		return true
	}
	if current.info == nil || expected.info == nil || !os.SameFile(current.info, expected.info) {
		return false
	}
	return current.mode.Perm() == expected.mode.Perm() && bytes.Equal(current.data, expected.data)
}

func lockAuthSnapshotTarget(root *os.Root, relativePath string) (func() error, error) {
	return lockAuthSnapshotTargetContext(context.Background(), root, relativePath, false)
}

func lockAuthSnapshotTargetContext(ctx context.Context, root *os.Root, relativePath string, pathLocked bool) (func() error, error) {
	var unlockPath func()
	if !pathLocked {
		var errPath error
		unlockPath, errPath = authfileguard.LockContext(ctx, filepath.Join(root.Name(), filepath.FromSlash(relativePath)))
		if errPath != nil {
			return nil, errPath
		}
	}
	unlockTarget, errTarget := authfileguard.LockRootTargetContext(ctx, root, relativePath)
	if errTarget != nil {
		if unlockPath != nil {
			unlockPath()
		}
		return nil, errTarget
	}
	return func() error {
		errUnlock := unlockTarget()
		if unlockPath != nil {
			unlockPath()
		}
		return errUnlock
	}, nil
}

func writeAuthFileAtomicallyAtRoot(root *os.Root, name string, data []byte, expected *authFileSnapshot) error {
	return writeAuthFileAtomicallyAtRootContext(context.Background(), root, name, data, expected)
}

func writeAuthFileAtomicallyAtRootContext(ctx context.Context, root *os.Root, name string, data []byte, expected *authFileSnapshot) error {
	return writeAuthFileAtomicallyAtRootWithPolicyContext(ctx, root, name, data, expected, false, 0o600, syncAuthSnapshotDirectory, false, false, false)
}

func writeAuthFileAtomicallyAtRootTransactionLockedContext(ctx context.Context, root *os.Root, name string, data []byte, expected *authFileSnapshot) error {
	return writeAuthFileAtomicallyAtRootWithPolicyContext(ctx, root, name, data, expected, false, 0o600, syncAuthSnapshotDirectory, true, true, false)
}

func writeAuthFileAtomicallyAtRootTransactionTargetLockedContext(ctx context.Context, root *os.Root, name string, data []byte, expected *authFileSnapshot) error {
	return writeAuthFileAtomicallyAtRootWithPolicyContext(ctx, root, name, data, expected, false, 0o600, syncAuthSnapshotDirectory, true, true, true)
}

func writeAuthFileAtomicallyAtRootWithReceipt(root *os.Root, name string, data []byte, expected *authFileSnapshot) (authFileSnapshot, error) {
	return writeAuthFileAtomicallyAtRootWithReceiptContext(context.Background(), root, name, data, expected)
}

func writeAuthFileAtomicallyAtRootWithReceiptContext(ctx context.Context, root *os.Root, name string, data []byte, expected *authFileSnapshot) (authFileSnapshot, error) {
	var installed authFileSnapshot
	err := writeAuthFileAtomicallyAtRootWithPolicyAndReceipt(ctx, root, name, data, expected, false, 0o600, syncAuthSnapshotDirectory, false, false, false, &installed)
	return installed, err
}

func writeAuthFileAtomicallyAtRootWithReceiptTransactionLockedContext(ctx context.Context, root *os.Root, name string, data []byte, expected *authFileSnapshot) (authFileSnapshot, error) {
	var installed authFileSnapshot
	err := writeAuthFileAtomicallyAtRootWithPolicyAndReceipt(ctx, root, name, data, expected, false, 0o600, syncAuthSnapshotDirectory, true, true, false, &installed)
	return installed, err
}

func writeAuthFileAtomicallyAtRootWithReceiptTransactionTargetLockedContext(ctx context.Context, root *os.Root, name string, data []byte, expected *authFileSnapshot) (authFileSnapshot, error) {
	var installed authFileSnapshot
	err := writeAuthFileAtomicallyAtRootWithPolicyAndReceipt(ctx, root, name, data, expected, false, 0o600, syncAuthSnapshotDirectory, true, true, true, &installed)
	return installed, err
}

func writeAuthMirrorFileAtomicallyAtRoot(root *os.Root, name string, data []byte, expected *authFileSnapshot) error {
	return writeAuthMirrorFileAtomicallyAtRootContext(context.Background(), root, name, data, expected)
}

func writeAuthMirrorFileAtomicallyAtRootContext(ctx context.Context, root *os.Root, name string, data []byte, expected *authFileSnapshot) error {
	return writeAuthFileAtomicallyAtRootWithPolicyContext(ctx, root, name, data, expected, true, 0o600, syncAuthSnapshotDirectory, false, false, false)
}

func writeAuthMirrorFileAtomicallyAtRootLocked(root *os.Root, name string, data []byte, expected *authFileSnapshot) error {
	return writeAuthMirrorFileAtomicallyAtRootLockedContext(context.Background(), root, name, data, expected)
}

func writeAuthMirrorFileAtomicallyAtRootLockedContext(ctx context.Context, root *os.Root, name string, data []byte, expected *authFileSnapshot) error {
	return writeAuthFileAtomicallyAtRootWithPolicyAndReceipt(ctx, root, name, data, expected, true, 0o600, syncAuthSnapshotDirectory, true, false, false, nil)
}

func writeAuthFileAtomicallyAtRootWithPolicy(root *os.Root, name string, data []byte, expected *authFileSnapshot, allowRetired bool, mode fs.FileMode, syncDirectory func(*os.Root) error) error {
	return writeAuthFileAtomicallyAtRootWithPolicyContext(context.Background(), root, name, data, expected, allowRetired, mode, syncDirectory, false, false, false)
}

func writeAuthFileAtomicallyAtRootWithPolicyContext(ctx context.Context, root *os.Root, name string, data []byte, expected *authFileSnapshot, allowRetired bool, mode fs.FileMode, syncDirectory func(*os.Root) error, rootMutationLocked, pathLocked, targetLocked bool) (err error) {
	return writeAuthFileAtomicallyAtRootWithPolicyAndReceipt(ctx, root, name, data, expected, allowRetired, mode, syncDirectory, rootMutationLocked, pathLocked, targetLocked, nil)
}

func writeAuthFileAtomicallyAtRootWithPolicyAndReceipt(ctx context.Context, root *os.Root, name string, data []byte, expected *authFileSnapshot, allowRetired bool, mode fs.FileMode, syncDirectory func(*os.Root) error, rootMutationLocked, pathLocked, targetLocked bool, installedOut *authFileSnapshot) (err error) {
	if root == nil {
		return errors.New("auth store: write auth file: root is nil")
	}
	if syncDirectory == nil {
		syncDirectory = syncAuthSnapshotDirectory
	}
	committed := false
	if !rootMutationLocked {
		unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(ctx, root)
		if errMutationLock != nil {
			return fmt.Errorf("auth store: lock auth root for write: %w", errMutationLock)
		}
		defer func() { err = joinAuthSaveCleanupError(err, unlockRootMutation(), committed) }()
	}
	var installCleanupWarning error
	parent, leaf, closeParent, errParent := openAuthSnapshotParent(root, name)
	if errParent != nil {
		return fmt.Errorf("auth store: open auth parent for write: %w", errParent)
	}
	if closeParent != nil {
		defer func() { err = joinAuthSaveCleanupError(err, closeParent(), committed) }()
	}
	tempName := ".auth-write-" + uuid.NewString()
	stagingOwned := true
	file, errOpen := parent.OpenFile(tempName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errOpen != nil {
		return fmt.Errorf("auth store: create temporary auth file: %w", errOpen)
	}
	defer func() {
		if !stagingOwned {
			return
		}
		if errRemove := parent.Remove(tempName); errRemove == nil {
			err = joinAuthSaveCleanupError(err, syncDirectory(parent), committed)
		} else if !errors.Is(errRemove, fs.ErrNotExist) {
			err = joinAuthSaveCleanupError(err, fmt.Errorf("auth store: remove temporary auth file: %w", errRemove), committed)
		}
	}()
	if errStage := stageAuthSnapshotFile(file, data, mode); errStage != nil {
		return errStage
	}
	stagedSnapshot, errStaged := captureAuthFileSnapshot(parent, tempName)
	if errStaged != nil {
		return fmt.Errorf("auth store: inspect staged auth file: %w", errStaged)
	}
	if !targetLocked {
		unlockTarget, errLock := lockAuthSnapshotTargetContext(ctx, root, name, pathLocked)
		if errLock != nil {
			return fmt.Errorf("auth store: lock auth target for write: %w", errLock)
		}
		defer func() { err = joinAuthSaveCleanupError(err, unlockTarget(), committed) }()
	}
	if errParentIdentity := revalidateAuthSnapshotParent(root, name, parent); errParentIdentity != nil {
		return errParentIdentity
	}
	if expected != nil {
		current, errCapture := captureAuthFileSnapshot(parent, leaf)
		if errCapture != nil {
			return errCapture
		}
		if !allowRetired {
			if errRetired := current.rejectRetiredGeminiCLIAuthPersistence(); errRetired != nil {
				return errRetired
			}
		}
		if !sameAuthFileGeneration(current, *expected) {
			return authfileguard.ErrPersistGenerationStale
		}
	}
	var movedOriginal string
	if expected != nil && !expected.exists {
		cleanupWarning, errInstall := authfileguard.InstallStagedFileNoReplace(parent, tempName, leaf)
		if errInstall != nil {
			return fmt.Errorf("auth store: install auth file: %w", errInstall)
		}
		if cleanupWarning != nil {
			installCleanupWarning = fmt.Errorf("auth store: clean up staged auth file: %w", cleanupWarning)
		}
		stagingOwned = errors.Is(cleanupWarning, authfileguard.ErrStagedFileCleanupRequired)
	} else if expected != nil {
		var errExchange error
		movedOriginal, errExchange = exchangeExpectedAuthSnapshot(parent, tempName, leaf, *expected, syncDirectory)
		rollbackConfirmed := authExchangeRollbackConfirmed(errExchange)
		if movedOriginal != "" && !rollbackConfirmed {
			stagingOwned = false
		}
		if errExchange != nil {
			if rollbackConfirmed {
				errCleanup := discardMovedAuthSnapshot(parent, movedOriginal, syncDirectory)
				return cliproxyauth.NewSaveOutcomeError(
					cliproxyauth.SaveOutcomeRolledBack,
					errors.Join(
						fmt.Errorf("auth store: exchange auth file generation: %w", errExchange),
						wrapOptionalError("auth store: remove linked previous auth generation", errCleanup),
					),
				)
			}
			if movedOriginal != "" || errors.Is(errExchange, authfileguard.ErrExchangeOutcomeUncertain) {
				return cliproxyauth.NewSaveOutcomeError(
					cliproxyauth.SaveOutcomeUncertain,
					fmt.Errorf("auth store: exchange auth file generation: %w", errExchange),
				)
			}
			return fmt.Errorf("auth store: exchange auth file generation: %w", errExchange)
		}
	} else if errRename := parent.Rename(tempName, leaf); errRename != nil {
		return fmt.Errorf("auth store: replace auth file: %w", errRename)
	} else {
		stagingOwned = false
	}
	installedSnapshot, errInstalled := captureAuthFileSnapshot(parent, leaf)
	if errInstalled != nil || !sameAuthFileGeneration(installedSnapshot, stagedSnapshot) {
		return cliproxyauth.NewSaveOutcomeError(
			cliproxyauth.SaveOutcomeUncertain,
			errors.Join(errInstalled, errors.New("auth store: installed auth generation changed before directory sync")),
		)
	}
	if installedOut != nil {
		*installedOut = installedSnapshot
	}
	if errParentIdentity := revalidateAuthSnapshotParent(root, name, parent); errParentIdentity != nil {
		if movedOriginal != "" {
			errParentIdentity = errors.Join(
				errParentIdentity,
				restoreAuthSnapshotFromMovedOriginal(parent, leaf, movedOriginal, installedSnapshot, syncDirectory),
			)
		}
		return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeUncertain, errParentIdentity)
	}
	if errSync := syncDirectory(parent); errSync != nil {
		errParentIdentity := revalidateAuthSnapshotParent(root, name, parent)
		if expected == nil {
			return cliproxyauth.NewSaveOutcomeError(
				cliproxyauth.SaveOutcomeUncertain,
				errors.Join(errSync, errParentIdentity, installCleanupWarning),
			)
		}
		var errRollback error
		if movedOriginal != "" {
			errRollback = restoreAuthSnapshotFromMovedOriginal(parent, leaf, movedOriginal, installedSnapshot, syncDirectory)
		} else {
			errRollback = restoreAuthSnapshotAfterSyncFailure(parent, leaf, expected, &installedSnapshot, syncDirectory)
		}
		errResult := errors.Join(errSync, installCleanupWarning)
		if errRollback != nil || errParentIdentity != nil {
			errResult = errors.Join(
				errResult,
				wrapOptionalError("auth store: restore auth after directory sync failure", errRollback),
				wrapOptionalError("auth store: auth parent changed during failed directory sync", errParentIdentity),
			)
			return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeUncertain, errResult)
		}
		return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, errResult)
	}
	if errParentIdentity := revalidateAuthSnapshotParent(root, name, parent); errParentIdentity != nil {
		var errRollback error
		if expected != nil {
			if movedOriginal != "" {
				errRollback = restoreAuthSnapshotFromMovedOriginal(parent, leaf, movedOriginal, installedSnapshot, syncDirectory)
			} else {
				errRollback = restoreAuthSnapshotAfterSyncFailure(parent, leaf, expected, &installedSnapshot, syncDirectory)
			}
		}
		return cliproxyauth.NewSaveOutcomeError(
			cliproxyauth.SaveOutcomeUncertain,
			errors.Join(
				fmt.Errorf("auth store: auth parent changed during directory sync: %w", errParentIdentity),
				wrapOptionalError("auth store: restore auth after parent replacement", errRollback),
				installCleanupWarning,
			),
		)
	}
	committed = true
	if movedOriginal != "" {
		if errCleanup := discardMovedAuthSnapshot(parent, movedOriginal, syncDirectory); errCleanup != nil {
			return cliproxyauth.NewSaveOutcomeError(
				cliproxyauth.SaveOutcomeCommitted,
				fmt.Errorf("auth store: remove previous auth generation: %w", errCleanup),
			)
		}
	}
	if installCleanupWarning != nil {
		return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeCommitted, installCleanupWarning)
	}
	return nil
}

func authExchangeRollbackConfirmed(err error) bool {
	if outcome, explicit := cliproxyauth.SaveOutcomeFromError(err); explicit {
		return outcome == cliproxyauth.SaveOutcomeRolledBack
	}
	return errors.Is(err, authfileguard.ErrExchangeCleanupRequired) &&
		!errors.Is(err, authfileguard.ErrExchangeOutcomeUncertain)
}

func joinAuthSaveCleanupError(resultErr, cleanupErr error, committed bool) error {
	if cleanupErr == nil {
		return resultErr
	}
	joined := errors.Join(resultErr, cleanupErr)
	if committed {
		return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeCommitted, joined)
	}
	if outcome, explicit := cliproxyauth.SaveOutcomeFromError(resultErr); explicit {
		return cliproxyauth.NewSaveOutcomeError(outcome, joined)
	}
	return cliproxyauth.NewSaveOutcomeError(cliproxyauth.SaveOutcomeRolledBack, joined)
}

func stageAuthSnapshotFile(file *os.File, data []byte, mode fs.FileMode) (err error) {
	return stageAuthSnapshotFileWithMode(file, data, mode, true)
}

func stageExactAuthSnapshotFile(file *os.File, data []byte, mode fs.FileMode) (err error) {
	return stageAuthSnapshotFileWithMode(file, data, mode, false)
}

func stageAuthSnapshotFileWithMode(file *os.File, data []byte, mode fs.FileMode, defaultZeroMode bool) (err error) {
	if file == nil {
		return errors.New("auth store: temporary auth file is nil")
	}
	if defaultZeroMode && mode.Perm() == 0 {
		mode = 0o600
	}
	closed := false
	defer func() {
		if !closed {
			err = errors.Join(err, file.Close())
		}
	}()
	if _, errWrite := file.Write(data); errWrite != nil {
		return fmt.Errorf("auth store: write temporary auth file: %w", errWrite)
	}
	if errChmod := file.Chmod(mode.Perm()); errChmod != nil {
		return fmt.Errorf("auth store: chmod temporary auth file: %w", errChmod)
	}
	if errSync := file.Sync(); errSync != nil {
		return fmt.Errorf("auth store: sync temporary auth file: %w", errSync)
	}
	if errClose := file.Close(); errClose != nil {
		closed = true
		return fmt.Errorf("auth store: close temporary auth file: %w", errClose)
	}
	closed = true
	return nil
}

func moveExpectedAuthSnapshotAside(parent *os.Root, leaf string, expected authFileSnapshot, syncDirectory func(*os.Root) error) (string, error) {
	movedName := ".auth-displaced-" + uuid.NewString()
	if errMove := parent.Rename(leaf, movedName); errMove != nil {
		return "", errMove
	}
	moved, errMoved := captureAuthFileSnapshot(parent, movedName)
	if errMoved == nil && sameAuthFileGeneration(moved, expected) {
		return movedName, nil
	}
	errRestore := restoreMovedAuthSnapshot(parent, movedName, leaf, syncDirectory)
	return "", errors.Join(errMoved, authfileguard.ErrPersistGenerationStale, errRestore)
}

func exchangeExpectedAuthSnapshot(parent *os.Root, stagedName, leaf string, expected authFileSnapshot, syncDirectory func(*os.Root) error) (string, error) {
	stagedInfo, errStaged := parent.Lstat(stagedName)
	if errStaged != nil {
		return "", errStaged
	}
	if stagedInfo.Mode()&os.ModeSymlink != 0 || !stagedInfo.Mode().IsRegular() {
		return "", errors.New("auth store: staged auth generation is not a regular file")
	}
	displacedName, errExchange := authfileguard.ExchangeStagedFile(parent, stagedName, leaf)
	if errExchange != nil {
		return displacedName, errExchange
	}
	displaced, errDisplaced := captureAuthFileSnapshot(parent, displacedName)
	if errDisplaced == nil && sameAuthFileGeneration(displaced, expected) {
		return displacedName, nil
	}
	restoredDisplaced, errRestore := authfileguard.ExchangeStagedFile(parent, displacedName, leaf)
	if errRestore != nil {
		return displacedName, cliproxyauth.NewSaveOutcomeError(
			cliproxyauth.SaveOutcomeUncertain,
			errors.Join(errDisplaced, authfileguard.ErrPersistGenerationStale, errRestore),
		)
	}
	restoredInfo, errRestored := parent.Lstat(restoredDisplaced)
	if errRestored != nil || !os.SameFile(restoredInfo, stagedInfo) {
		return restoredDisplaced, cliproxyauth.NewSaveOutcomeError(
			cliproxyauth.SaveOutcomeUncertain,
			errors.Join(errDisplaced, errRestored, authfileguard.ErrPersistGenerationStale),
		)
	}
	errCleanup := discardMovedAuthSnapshot(parent, restoredDisplaced, syncDirectory)
	if errCleanup != nil {
		return restoredDisplaced, cliproxyauth.NewSaveOutcomeError(
			cliproxyauth.SaveOutcomeUncertain,
			errors.Join(errDisplaced, authfileguard.ErrPersistGenerationStale, errCleanup),
		)
	}
	return "", errors.Join(errDisplaced, authfileguard.ErrPersistGenerationStale)
}

func restoreMovedAuthSnapshot(parent *os.Root, movedName, leaf string, syncDirectory func(*os.Root) error) error {
	cleanupWarning, errRestore := authfileguard.InstallStagedFileNoReplace(parent, movedName, leaf)
	if errRestore != nil {
		if errors.Is(errRestore, authfileguard.ErrPersistGenerationStale) {
			return errors.Join(errRestore, syncDirectory(parent))
		}
		return errRestore
	}
	if errors.Is(cleanupWarning, authfileguard.ErrStagedFileCleanupRequired) {
		return errors.Join(cleanupWarning, discardMovedAuthSnapshot(parent, movedName, syncDirectory))
	}
	return errors.Join(cleanupWarning, syncDirectory(parent))
}

func discardMovedAuthSnapshot(parent *os.Root, movedName string, syncDirectory func(*os.Root) error) error {
	errRemove := parent.Remove(movedName)
	if errors.Is(errRemove, fs.ErrNotExist) {
		errRemove = nil
	}
	return errors.Join(errRemove, syncDirectory(parent))
}

func removeExpectedAuthSnapshot(parent *os.Root, leaf string, expected authFileSnapshot, syncDirectory func(*os.Root) error) error {
	movedName, errMove := moveExpectedAuthSnapshotAside(parent, leaf, expected, syncDirectory)
	if errMove != nil {
		return errMove
	}
	return discardMovedAuthSnapshot(parent, movedName, syncDirectory)
}

func restoreAuthSnapshotFromMovedOriginal(parent *os.Root, leaf, movedOriginal string, installed authFileSnapshot, syncDirectory func(*os.Root) error) error {
	movedInstalled, errExchange := exchangeExpectedAuthSnapshot(parent, movedOriginal, leaf, installed, syncDirectory)
	if errExchange != nil {
		return errExchange
	}
	return discardMovedAuthSnapshot(parent, movedInstalled, syncDirectory)
}

func restoreAuthSnapshotAfterSyncFailure(parent *os.Root, leaf string, expected, installed *authFileSnapshot, syncDirectory func(*os.Root) error) (err error) {
	if expected == nil || installed == nil {
		return nil
	}
	if !expected.exists {
		movedInstalled, errMove := moveExpectedAuthSnapshotAside(parent, leaf, *installed, syncDirectory)
		if errMove != nil {
			return errMove
		}
		return discardMovedAuthSnapshot(parent, movedInstalled, syncDirectory)
	}
	tempName := ".auth-restore-" + uuid.NewString()
	file, errOpen := parent.OpenFile(tempName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errOpen != nil {
		return errOpen
	}
	defer func() {
		if errRemove := parent.Remove(tempName); errRemove == nil {
			err = errors.Join(err, syncDirectory(parent))
		} else if !errors.Is(errRemove, fs.ErrNotExist) {
			err = errors.Join(err, errRemove)
		}
	}()
	if errStage := stageExactAuthSnapshotFile(file, expected.data, expected.mode); errStage != nil {
		return errStage
	}
	movedInstalled, errExchange := exchangeExpectedAuthSnapshot(parent, tempName, leaf, *installed, syncDirectory)
	if errExchange != nil {
		return errExchange
	}
	return discardMovedAuthSnapshot(parent, movedInstalled, syncDirectory)
}
