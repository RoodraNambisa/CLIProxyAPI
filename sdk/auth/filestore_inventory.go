package auth

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// List enumerates all auth JSON files under the configured directory.
func (s *FileTokenStore) List(ctx context.Context) ([]*cliproxyauth.Auth, error) {
	entries, _, err := s.ListWithReport(ctx)
	return entries, err
}

// ListWithReport enumerates auth files and reports records skipped because an
// individual file could not be inspected or decoded.
func (s *FileTokenStore) ListWithReport(ctx context.Context) ([]*cliproxyauth.Auth, cliproxyauth.StoreLoadReport, error) {
	report := cliproxyauth.StoreLoadReport{}
	if ctx == nil {
		ctx = context.Background()
	}
	_, dir, errBase := resolveFileTokenBaseDir(s.baseDirSnapshot(), false)
	if errBase != nil {
		return nil, report, errBase
	}
	s.rememberResolvedBaseDir(dir)
	if dir == "" {
		return nil, report, fmt.Errorf("auth filestore: directory not configured")
	}
	root, errRoot := os.OpenRoot(dir)
	if errRoot != nil {
		return nil, report, fmt.Errorf("auth filestore: open directory: %w", errRoot)
	}
	defer closeFileTokenRoot(root)
	entries := make([]*cliproxyauth.Auth, 0)
	err := fs.WalkDir(root.FS(), ".", func(walkPath string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if errContext := ctx.Err(); errContext != nil {
			return errContext
		}
		if d.IsDir() {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		if !strings.HasSuffix(strings.ToLower(d.Name()), ".json") {
			return nil
		}
		report.Scanned++
		info, errInfo := d.Info()
		if errInfo != nil {
			report.Skipped++
			return nil
		}
		if !info.Mode().IsRegular() {
			report.Skipped++
			return nil
		}
		relativePath := filepath.FromSlash(walkPath)
		path := filepath.Join(dir, relativePath)
		auth, err := s.readAuthFileFromRoot(ctx, root, relativePath, path, dir)
		if err != nil {
			if errContext := ctx.Err(); errContext != nil {
				return errContext
			}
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
		return nil, report, err
	}
	return entries, report, nil
}

// Delete removes the auth file.
func (s *FileTokenStore) Delete(ctx context.Context, id string) (resultErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return errContext
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return fmt.Errorf("auth filestore: id is empty")
	}
	if authfileguard.IsPersistentLockPath(filepath.FromSlash(id)) {
		return fmt.Errorf("auth filestore: auth path uses a reserved lock name")
	}
	lexicalBaseDir, resolvedBaseDir, errBase := resolveFileTokenBaseDir(s.baseDirSnapshot(), false)
	if errBase != nil {
		if errors.Is(errBase, os.ErrNotExist) {
			path := filepath.FromSlash(id)
			if !filepath.IsAbs(path) {
				guardBaseDir := s.resolvedBaseDirSnapshot()
				if guardBaseDir == "" {
					guardBaseDir = lexicalBaseDir
				}
				guardPath := filepath.Join(guardBaseDir, path)
				if _, inside := relativePathWithin(guardBaseDir, guardPath); inside {
					unlockOperation, errOperationLock := s.lockOperation(ctx)
					if errOperationLock != nil {
						return errOperationLock
					}
					defer unlockOperation()
					unlockPath, errPathLock := authfileguard.LockContext(ctx, guardPath)
					if errPathLock != nil {
						return fmt.Errorf("auth filestore: lock auth path for deletion: %w", errPathLock)
					}
					defer unlockPath()
					retiredSnapshot := authfileguard.CaptureRetired(guardPath)
					authfileguard.ClearRetiredSnapshot(retiredSnapshot)
					authfileguard.ClearManagerPersistedGeneration(guardPath)
				}
				return nil
			}
			if !isExplicitOutsideBaseDir(path, lexicalBaseDir, resolvedBaseDir) {
				unlockPath, errPathLock := authfileguard.LockContext(ctx, path)
				if errPathLock != nil {
					return fmt.Errorf("auth filestore: lock auth path for deletion: %w", errPathLock)
				}
				defer unlockPath()
				authfileguard.ClearManagerPersistedGeneration(path)
				return nil
			}
		} else {
			return errBase
		}
	}
	s.rememberResolvedBaseDir(resolvedBaseDir)
	path, guardPath, allowOutsideBaseDir, err := s.resolveDeletePath(id, lexicalBaseDir, resolvedBaseDir)
	if err != nil {
		return err
	}
	unlockOperation, errOperationLock := s.lockOperation(ctx)
	if errOperationLock != nil {
		return errOperationLock
	}
	defer unlockOperation()
	if errContext := ctx.Err(); errContext != nil {
		return errContext
	}
	root, relativePath, managed, errRoot := openRootForPath(path, resolvedBaseDir)
	if errRoot != nil {
		if os.IsNotExist(errRoot) {
			unlockPath, errPathLock := authfileguard.LockContext(ctx, guardPath)
			if errPathLock != nil {
				return fmt.Errorf("auth filestore: lock auth path for deletion: %w", errPathLock)
			}
			defer unlockPath()
			retiredSnapshot := authfileguard.CaptureRetired(guardPath)
			authfileguard.ClearRetiredSnapshot(retiredSnapshot)
			authfileguard.ClearManagerPersistedGeneration(guardPath)
			return nil
		}
		return errRoot
	}
	defer closeFileTokenRoot(root)
	if !managed && !allowOutsideBaseDir {
		return fmt.Errorf("auth filestore: managed auth path is outside base dir")
	}
	if !managed {
		guardPath = filepath.Join(root.Name(), relativePath)
	}
	if managed {
		unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(ctx, root)
		if errMutationLock != nil {
			return fmt.Errorf("auth filestore: lock auth root for deletion: %w", errMutationLock)
		}
		defer func() {
			resultErr = joinFileTokenDeleteUnlock(resultErr, unlockRootMutation())
		}()
	}
	unlockPath, errPathLock := authfileguard.LockContext(ctx, guardPath)
	if errPathLock != nil {
		return fmt.Errorf("auth filestore: lock auth path for deletion: %w", errPathLock)
	}
	defer unlockPath()
	defer func() {
		if fileTokenDeleteConfirmed(resultErr) {
			authfileguard.ClearManagerPersistedGeneration(guardPath)
		}
	}()
	if errRootIdentity := revalidateFileTokenRootIdentity(root); errRootIdentity != nil {
		return cliproxyauth.NewDeleteOutcomeError(
			cliproxyauth.DeleteOutcomeRolledBack,
			fmt.Errorf("auth filestore: auth root changed while locking delete path: %w", errRootIdentity),
		)
	}
	retiredSnapshot := authfileguard.CaptureRetired(guardPath)
	unlockTarget, errTargetLock := lockRootAuthTarget(ctx, root, relativePath)
	if errTargetLock != nil {
		return fmt.Errorf("auth filestore: lock auth target for deletion: %w", errTargetLock)
	}
	defer func() {
		resultErr = joinFileTokenDeleteUnlock(resultErr, unlockTarget())
	}()
	parentRoot, leaf, closeParent, errParent := openFileTokenParent(root, relativePath)
	if errParent != nil {
		if errors.Is(errParent, fs.ErrNotExist) {
			authfileguard.ClearRetiredSnapshot(retiredSnapshot)
			return nil
		}
		return fmt.Errorf("auth filestore: open auth parent: %w", errParent)
	}
	defer closeParent()
	if errParentIdentity := revalidateFileTokenParent(root, relativePath, parentRoot); errParentIdentity != nil {
		return cliproxyauth.NewDeleteOutcomeError(
			cliproxyauth.DeleteOutcomeRolledBack,
			fmt.Errorf("auth filestore: auth parent changed before deletion: %w", errParentIdentity),
		)
	}
	currentSnapshot, errSnapshot := openFileAuthSnapshot(parentRoot, leaf)
	if errSnapshot != nil {
		if errors.Is(errSnapshot, fs.ErrNotExist) {
			authfileguard.ClearRetiredSnapshot(retiredSnapshot)
			return nil
		}
		return cliproxyauth.NewDeleteOutcomeError(
			cliproxyauth.DeleteOutcomeRolledBack,
			fmt.Errorf("auth filestore: read auth before deletion: %w", errSnapshot),
		)
	}
	defer currentSnapshot.release()
	errRemove := removePreparedFileAuthSnapshot(parentRoot, leaf, *currentSnapshot, s.syncRootDirectory)
	errParentIdentity := revalidateFileTokenParent(root, relativePath, parentRoot)
	if errRemove != nil || errParentIdentity != nil {
		return cliproxyauth.NewDeleteOutcomeError(
			cliproxyauth.DeleteOutcomeUncertain,
			errors.Join(
				errRemove,
				wrapFileTokenError("auth filestore: auth parent changed after deletion", errParentIdentity),
			),
		)
	}
	authfileguard.ClearRetiredSnapshot(retiredSnapshot)
	return nil
}

// DeleteIfSourceHashMatches deletes a managed auth file only when its current
// persisted generation still matches expectedSourceHash.
func (s *FileTokenStore) DeleteIfSourceHashMatches(ctx context.Context, id, expectedSourceHash string) error {
	expectedSourceHash = strings.TrimSpace(expectedSourceHash)
	if expectedSourceHash == "" {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errors.New("auth filestore: expected source hash is empty"))
	}
	lexicalBaseDir, resolvedBaseDir, errBase := resolveFileTokenBaseDir(s.baseDirSnapshot(), false)
	if errBase != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errBase)
	}
	s.rememberResolvedBaseDir(resolvedBaseDir)
	path, _, _, errPath := s.resolveDeletePath(id, lexicalBaseDir, resolvedBaseDir)
	if errPath != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errPath)
	}
	cleanID, managed := relativePathWithin(resolvedBaseDir, path)
	if !managed {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errors.New("auth filestore: conditional delete path is outside base dir"))
	}
	root, errRoot := os.OpenRoot(resolvedBaseDir)
	if errRoot != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: open auth root: %w", errRoot))
	}
	defer closeFileTokenRoot(root)
	return s.DeleteAuthFileAtRootPreparedContext(ctx, lexicalBaseDir, root, cleanID, func(_ string, data []byte) error {
		if !cliproxyauth.SourceHashMatchesBytes(expectedSourceHash, data) {
			return authfileguard.ErrPersistGenerationStale
		}
		return nil
	})
}

// DeleteAuthFileAtRoot removes one managed auth file through a stable root while
// serializing against concurrent saves to the same store and path.
func (s *FileTokenStore) DeleteAuthFileAtRoot(baseDir string, root *os.Root, id string) (resultErr error) {
	return s.DeleteAuthFileAtRootContext(context.Background(), baseDir, root, id)
}

// DeleteAuthFileAtRootContext is DeleteAuthFileAtRoot with cancellable lock waiting.
func (s *FileTokenStore) DeleteAuthFileAtRootContext(ctx context.Context, baseDir string, root *os.Root, id string) (resultErr error) {
	return s.DeleteAuthFileAtRootPreparedContext(ctx, baseDir, root, id, nil)
}

// DeleteAuthFileAtRootPrepared runs prepare after locking and reading the
// current file, then removes that exact managed path.
func (s *FileTokenStore) DeleteAuthFileAtRootPrepared(baseDir string, root *os.Root, id string, prepare func(path string, data []byte) error) (resultErr error) {
	return s.DeleteAuthFileAtRootPreparedContext(context.Background(), baseDir, root, id, prepare)
}

// DeleteAuthFileAtRootPreparedContext is DeleteAuthFileAtRootPrepared with cancellable lock waiting.
func (s *FileTokenStore) DeleteAuthFileAtRootPreparedContext(ctx context.Context, baseDir string, root *os.Root, id string, prepare func(path string, data []byte) error) (resultErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errContext)
	}
	if root == nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: root is nil"))
	}
	id = strings.TrimSpace(id)
	cleanID := filepath.Clean(filepath.FromSlash(id))
	if cleanID == "." || cleanID == ".." || strings.HasPrefix(cleanID, ".."+string(os.PathSeparator)) || filepath.IsAbs(cleanID) {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: invalid auth identifier %s", id))
	}
	if authfileguard.IsPersistentLockPath(cleanID) {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errors.New("auth filestore: auth path uses a reserved lock name"))
	}
	_, resolvedBaseDir, errBase := resolveFileTokenBaseDir(baseDir, false)
	if errBase != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errBase)
	}
	guardBaseDir := resolvedBaseDir
	if guardBaseDir == "" {
		guardBaseDir = filepath.Clean(root.Name())
	}
	guardPath := filepath.Join(guardBaseDir, cleanID)

	unlockOperation, errOperationLock := s.lockOperation(ctx)
	if errOperationLock != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errOperationLock)
	}
	defer unlockOperation()
	unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(ctx, root)
	if errMutationLock != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: lock auth root for deletion: %w", errMutationLock))
	}
	defer func() {
		resultErr = joinFileTokenDeleteUnlock(resultErr, unlockRootMutation())
	}()
	// Keep the same path-before-target order used by Save and Delete so
	// different FileTokenStore instances cannot form a cross-lock cycle.
	unlockPath, errPathLock := authfileguard.LockContext(ctx, guardPath)
	if errPathLock != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: lock auth path for deletion: %w", errPathLock))
	}
	defer unlockPath()
	defer func() {
		if fileTokenDeleteConfirmed(resultErr) {
			authfileguard.ClearManagerPersistedGeneration(guardPath)
		}
	}()
	unlockTarget, errLock := lockRootAuthTarget(ctx, root, cleanID)
	if errLock != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: lock auth target for deletion: %w", errLock))
	}
	defer func() {
		resultErr = joinFileTokenDeleteUnlock(resultErr, unlockTarget())
	}()
	retiredSnapshot := authfileguard.CaptureRetired(guardPath)
	parentRoot, leaf, closeParent, errParent := openFileTokenParent(root, cleanID)
	if errParent != nil {
		if errors.Is(errParent, fs.ErrNotExist) {
			prepared := false
			if prepare != nil {
				if errPrepare := prepare(guardPath, nil); errPrepare != nil {
					return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: prepare missing deletion: %w", errPrepare))
				}
				prepared = true
			}
			checkRoot, checkLeaf, closeCheck, errCheck := openFileTokenParent(root, cleanID)
			if errCheck == nil {
				defer closeCheck()
				if _, errSnapshot := captureFileAuthSnapshot(checkRoot, checkLeaf); errSnapshot == nil {
					return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeUncertain, authfileguard.ErrPersistGenerationStale)
				} else if !errors.Is(errSnapshot, fs.ErrNotExist) {
					return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeUncertain, fmt.Errorf("auth filestore: recheck missing auth: %w", errSnapshot))
				}
			} else if !errors.Is(errCheck, fs.ErrNotExist) {
				outcome := cliproxyauth.DeleteOutcomeRolledBack
				if prepared {
					outcome = cliproxyauth.DeleteOutcomeUncertain
				}
				return cliproxyauth.NewDeleteOutcomeError(outcome, fmt.Errorf("auth filestore: recheck missing auth parent: %w", errCheck))
			}
			authfileguard.ClearRetiredSnapshot(retiredSnapshot)
			return nil
		}
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: open auth parent: %w", errParent))
	}
	defer closeParent()
	if errParentIdentity := revalidateFileTokenParent(root, cleanID, parentRoot); errParentIdentity != nil {
		return cliproxyauth.NewDeleteOutcomeError(
			cliproxyauth.DeleteOutcomeRolledBack,
			fmt.Errorf("auth filestore: auth parent changed before deletion: %w", errParentIdentity),
		)
	}
	prepared := false
	var preparedSnapshot *fileTokenSnapshot
	if prepare != nil {
		snapshot, errRead := openFileAuthSnapshot(parentRoot, leaf)
		if errRead != nil && !errors.Is(errRead, fs.ErrNotExist) {
			return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: read auth before deletion: %w", errRead))
		}
		if errRead == nil {
			defer snapshot.release()
			if errPrepare := prepare(guardPath, snapshot.data); errPrepare != nil {
				return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: prepare deletion: %w", errPrepare))
			}
			preparedSnapshot = snapshot
			prepared = true
		} else if errPrepare := prepare(guardPath, nil); errPrepare != nil {
			return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: prepare missing deletion: %w", errPrepare))
		} else {
			prepared = true
		}
	}
	if preparedSnapshot != nil {
		errRemove := removePreparedFileAuthSnapshot(parentRoot, leaf, *preparedSnapshot, s.syncRootDirectory)
		errParentIdentity := revalidateFileTokenParent(root, cleanID, parentRoot)
		if errRemove != nil || errParentIdentity != nil {
			return cliproxyauth.NewDeleteOutcomeError(
				cliproxyauth.DeleteOutcomeUncertain,
				errors.Join(errRemove, wrapFileTokenError("auth filestore: auth parent changed after deletion", errParentIdentity)),
			)
		}
		authfileguard.ClearRetiredSnapshot(retiredSnapshot)
		return nil
	}
	errRemove := parentRoot.Remove(leaf)
	if errRemove != nil {
		if !os.IsNotExist(errRemove) {
			outcome := cliproxyauth.DeleteOutcomeRolledBack
			if prepared {
				outcome = cliproxyauth.DeleteOutcomeUncertain
			}
			return cliproxyauth.NewDeleteOutcomeError(outcome, fmt.Errorf("auth filestore: delete failed: %w", errRemove))
		}
	}
	var errSync error
	if errRemove == nil {
		errSync = s.syncRootDirectory(parentRoot, ".")
	}
	errParentIdentity := revalidateFileTokenParent(root, cleanID, parentRoot)
	if errSync != nil || errParentIdentity != nil {
		return cliproxyauth.NewDeleteOutcomeError(
			cliproxyauth.DeleteOutcomeUncertain,
			errors.Join(
				wrapFileTokenError("auth filestore: sync deleted auth", errSync),
				wrapFileTokenError("auth filestore: auth parent changed after deletion", errParentIdentity),
			),
		)
	}
	authfileguard.ClearRetiredSnapshot(retiredSnapshot)
	return nil
}

func removePreparedFileAuthSnapshot(root *os.Root, relativePath string, expected fileTokenSnapshot, syncDirectory func(*os.Root, string) error) error {
	displacedPath := filepath.Join(filepath.Dir(relativePath), ".auth-delete-"+uuid.NewString())
	if errMove := root.Rename(relativePath, displacedPath); errMove != nil {
		return fmt.Errorf("auth filestore: move prepared auth for deletion: %w", errMove)
	}
	displaced, errDisplaced := captureFileAuthSnapshot(root, displacedPath)
	if errDisplaced == nil && os.SameFile(expected.info, displaced.info) && bytes.Equal(expected.data, displaced.data) {
		return discardFileTokenSnapshot(root, displacedPath, syncDirectory)
	}
	errRestore := restoreDisplacedFileTokenSnapshot(root, displacedPath, relativePath, syncDirectory)
	return errors.Join(errDisplaced, authfileguard.ErrPersistGenerationStale, errRestore)
}

func restoreDisplacedFileTokenSnapshot(root *os.Root, displacedPath, relativePath string, syncDirectory func(*os.Root, string) error) error {
	cleanupWarning, errRestore := authfileguard.InstallStagedFileNoReplace(root, displacedPath, relativePath)
	if errRestore != nil {
		if errors.Is(errRestore, authfileguard.ErrPersistGenerationStale) {
			return errors.Join(errRestore, syncDirectory(root, filepath.Dir(relativePath)))
		}
		return errRestore
	}
	if errRestore == nil {
		if errors.Is(cleanupWarning, authfileguard.ErrStagedFileCleanupRequired) {
			return errors.Join(cleanupWarning, discardFileTokenSnapshot(root, displacedPath, syncDirectory))
		}
	}
	return errors.Join(cleanupWarning, syncDirectory(root, filepath.Dir(relativePath)))
}

func wrapFileTokenError(message string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", message, err)
}

func joinFileTokenDeleteUnlock(resultErr, errUnlock error) error {
	if errUnlock == nil {
		return resultErr
	}
	if resultErr == nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeCommitted, errUnlock)
	}
	outcome, explicit := cliproxyauth.DeleteOutcomeFromError(resultErr)
	if !explicit {
		return errors.Join(resultErr, errUnlock)
	}
	return cliproxyauth.NewDeleteOutcomeError(outcome, errors.Join(resultErr, errUnlock))
}
