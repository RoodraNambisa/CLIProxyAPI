package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

// List enumerates all auth JSON files under the configured directory.
func (s *GitTokenStore) List(ctx context.Context) ([]*cliproxyauth.Auth, error) {
	entries, _, err := s.ListWithReport(ctx)
	return entries, err
}

// ListWithReport reports individual credential files skipped during a Git
// workspace scan while preserving fatal repository and path validation errors.
func (s *GitTokenStore) ListWithReport(ctx context.Context) ([]*cliproxyauth.Auth, cliproxyauth.StoreLoadReport, error) {
	report := cliproxyauth.StoreLoadReport{}
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return nil, report, errContext
	}
	s.bindingMu.RLock()
	defer s.bindingMu.RUnlock()
	if repoDir, baseDir := s.repoDirSnapshot(), s.baseDirSnapshot(); repoDir != "" && baseDir != "" {
		if errValidate := validateGitAuthDirectoryTree(repoDir, baseDir, true); errValidate != nil {
			return nil, report, errValidate
		}
	}
	if err := s.ensureRepositoryLocked(ctx); err != nil {
		return nil, report, err
	}
	dir := s.baseDirSnapshot()
	if dir == "" {
		return nil, report, fmt.Errorf("auth filestore: directory not configured")
	}
	if errValidate := validateGitAuthFilesystemPath(s.repoDirSnapshot(), dir, false, true); errValidate != nil {
		return nil, report, errValidate
	}
	entries := make([]*cliproxyauth.Auth, 0)
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		info, errInfo := d.Info()
		if errInfo != nil {
			return errInfo
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: %s is a symbolic link", errUnsafeGitAuthPath, path)
		}
		if d.IsDir() {
			return nil
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%w: %s is not a regular file", errUnsafeGitAuthPath, path)
		}
		if !strings.HasSuffix(strings.ToLower(d.Name()), ".json") {
			return nil
		}
		report.Scanned++
		auth, err := s.readAuthFile(path, dir)
		if err != nil {
			if errors.Is(err, errUnsafeGitAuthPath) {
				return err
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
func (s *GitTokenStore) Delete(ctx context.Context, id string) error {
	baseDir := s.baseDirSnapshot()
	if strings.TrimSpace(baseDir) == "" {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: directory not configured"))
	}
	return s.authFileDeletionAtBaseDir(ctx, baseDir, nil, id, true, "")
}

// DeleteIfSourceHashMatches deletes an auth only when its persisted source generation matches.
func (s *GitTokenStore) DeleteIfSourceHashMatches(ctx context.Context, id, expectedSourceHash string) error {
	expectedSourceHash = strings.TrimSpace(expectedSourceHash)
	if expectedSourceHash == "" {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errors.New("git token store: expected source hash is empty"))
	}
	baseDir := s.baseDirSnapshot()
	if strings.TrimSpace(baseDir) == "" {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: directory not configured"))
	}
	return s.authFileDeletionAtBaseDir(ctx, baseDir, nil, id, true, expectedSourceHash)
}

// FinalizeAuthFileDeletionAtBaseDir commits and pushes a deletion using an immutable auth directory snapshot.
func (s *GitTokenStore) FinalizeAuthFileDeletionAtBaseDir(ctx context.Context, baseDir string, id string) error {
	return s.authFileDeletionAtBaseDir(ctx, baseDir, nil, id, false, "")
}

// DeleteAuthFileAtRoot removes, commits, and pushes one auth file while holding
// the store binding lock against concurrent saves and preserving root safety.
func (s *GitTokenStore) DeleteAuthFileAtRoot(ctx context.Context, baseDir string, root *os.Root, id string) error {
	if root == nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: root is nil"))
	}
	return s.authFileDeletionAtBaseDir(ctx, baseDir, root, id, true, "")
}

// DeleteAuthFileAtRootIfSourceHashMatches removes a managed auth only when its generation matches.
func (s *GitTokenStore) DeleteAuthFileAtRootIfSourceHashMatches(ctx context.Context, baseDir string, root *os.Root, id, expectedSourceHash string) error {
	if root == nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: root is nil"))
	}
	expectedSourceHash = strings.TrimSpace(expectedSourceHash)
	if expectedSourceHash == "" {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errors.New("git token store: expected source hash is empty"))
	}
	return s.authFileDeletionAtBaseDir(ctx, baseDir, root, id, true, expectedSourceHash)
}

func (s *GitTokenStore) authFileDeletionAtBaseDir(ctx context.Context, baseDir string, root *os.Root, id string, remove bool, expectedSourceHash string) (resultErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errContext)
	}
	s.bindingMu.Lock()
	defer s.bindingMu.Unlock()
	cleanID, errID := authFileNameAtBaseDir(baseDir, id)
	if errID != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errID)
	}
	previousBaseDir := s.baseDirSnapshot()
	s.setBaseDirLocked(baseDir)
	defer s.setBaseDirLocked(previousBaseDir)
	if err := s.ensureRepositoryLocked(ctx); err != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, err)
	}
	path := filepath.Join(s.baseDirSnapshot(), cleanID)
	rel, errRel := s.relativeToRepo(path)
	if errRel != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errRel)
	}
	if remove && root == nil {
		var errRoot error
		root, errRoot = os.OpenRoot(s.baseDirSnapshot())
		if errRoot != nil {
			return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("auth filestore: open auth root: %w", errRoot))
		}
		defer func() {
			if errClose := root.Close(); errClose != nil {
				log.WithError(errClose).Error("git token store: close auth root after deletion")
			}
		}()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if errContext := ctx.Err(); errContext != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errContext)
	}
	unlockRepository, errRepositoryLock := lockGitRepository(s.repoDirSnapshot())
	if errRepositoryLock != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errRepositoryLock)
	}
	defer func() {
		resultErr = joinAuthDeleteParentClose(resultErr, unlockRepository())
	}()
	if remove {
		unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(ctx, root)
		if errMutationLock != nil {
			return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("git token store: lock auth root for deletion: %w", errMutationLock))
		}
		defer func() {
			resultErr = joinAuthDeleteParentClose(resultErr, unlockRootMutation())
		}()
	}
	unlockPath, errPathLock := authfileguard.LockContext(ctx, path)
	if errPathLock != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, fmt.Errorf("git token store: lock auth path for deletion: %w", errPathLock))
	}
	defer unlockPath()
	retiredSnapshot := authfileguard.CaptureRetired(path)
	remoteState, errRemote := s.remoteBranchPreconditionLocked(ctx)
	if errRemote != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errRemote)
	}
	originalRemoteBlob, errBlob := readGitRemoteAuthBlob(s.repoDirSnapshot(), remoteState, rel)
	if errBlob != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errBlob)
	}
	if !remove {
		return s.finalizeRetiredAuthDeletionAgainstRemoteLocked(ctx, path, rel, remoteState, retiredSnapshot)
	}
	remoteIdentity := "missing"
	if remoteState.exists {
		remoteIdentity = remoteState.branch.String() + "@" + remoteState.hash.String()
	}
	localSnapshot, errLocalSnapshot := captureAuthFileSnapshot(root, cleanID)
	if errLocalSnapshot != nil {
		return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, errLocalSnapshot)
	}
	if expectedSourceHash != "" {
		if !cliproxyauth.SourceHashMatchesBytes(expectedSourceHash, localSnapshot.data) ||
			!originalRemoteBlob.exists ||
			!cliproxyauth.SourceHashMatchesBytes(expectedSourceHash, originalRemoteBlob.data) {
			return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeRolledBack, authfileguard.ErrPersistGenerationStale)
		}
	}
	deleteCtx, prepareDelete, clearDelete := durableAuthDelete(
		ctx,
		s.ConfigPath(),
		s.baseDirSnapshot(),
		path,
		localSnapshot.data,
		"git:"+filepath.ToSlash(rel),
		remoteIdentity,
		true,
		originalRemoteBlob.exists,
		originalRemoteBlob.data,
	)
	deleteRemote := func() error {
		return s.commitAndPushAgainstRemoteWithSnapshotsLocked(
			deleteCtx,
			fmt.Sprintf("Delete auth %s", filepath.ToSlash(rel)),
			remoteState,
			map[string]authFileSnapshot{rel: {}},
			rel,
		)
	}
	errDelete := deleteAuthFileTransactionLockedContext(deleteCtx, root, cleanID, func(original authFileSnapshot) error {
		if !sameAuthFileGeneration(original, localSnapshot) {
			return authfileguard.ErrPersistGenerationStale
		}
		return prepareDelete()
	}, deleteRemote, func() (authDeleteProbeState, error) {
		return s.remoteAuthBlobDeleteStateLocked(authRollbackContext(deleteCtx), rel, originalRemoteBlob)
	})
	errDelete = finishDurableAuthDelete(errDelete, clearDelete)
	if deleteOutcomeIsCommitted(errDelete) {
		authfileguard.ClearRetiredSnapshot(retiredSnapshot)
	}
	return errDelete
}

func (s *GitTokenStore) finalizeRetiredAuthDeletionAgainstRemoteLocked(ctx context.Context, path, rel string, remoteState gitRemotePrecondition, retiredSnapshot authfileguard.RetiredSnapshot) error {
	remoteBlob, errBlob := readGitRemoteAuthBlob(s.repoDirSnapshot(), remoteState, rel)
	if errBlob != nil {
		return errBlob
	}
	if !remoteBlob.exists || !cliproxyauth.IsRetiredGeminiCLIAuthFileData(remoteBlob.data) {
		authfileguard.ClearRetiredSnapshot(retiredSnapshot)
		return nil
	}
	remoteIdentity := "missing"
	if remoteState.exists {
		remoteIdentity = remoteState.branch.String() + "@" + remoteState.hash.String()
	}
	switch matchExpectedAuthDeleteGeneration(ctx, "git:"+filepath.ToSlash(rel), remoteIdentity, true, remoteBlob.data) {
	case authDeleteGenerationUncertain, authDeleteGenerationReplaced:
		return authfileguard.ErrDeleteGenerationUncertain
	}
	errDelete := s.commitAndPushAgainstRemoteWithSnapshotsLocked(
		ctx,
		fmt.Sprintf("Delete auth %s", filepath.ToSlash(rel)),
		remoteState,
		map[string]authFileSnapshot{rel: {}},
		rel,
	)
	if errDelete == nil {
		authfileguard.ClearRetiredSnapshot(retiredSnapshot)
		return nil
	}
	remoteDeleteState, errProbe := s.remoteAuthBlobDeleteStateLocked(authRollbackContext(ctx), rel, remoteBlob)
	if errProbe != nil {
		return cliproxyauth.NewDeleteOutcomeError(
			cliproxyauth.DeleteOutcomeUncertain,
			errors.Join(errDelete, fmt.Errorf("git token store: verify retired auth deletion: %w", errProbe)),
		)
	}
	if remoteDeleteState == authDeleteProbeAbsent {
		authfileguard.ClearRetiredSnapshot(retiredSnapshot)
		return nil
	}
	return cliproxyauth.NewDeleteOutcomeError(cliproxyauth.DeleteOutcomeUncertain, errDelete)
}

func authFileNameAtBaseDir(baseDir, id string) (string, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return "", fmt.Errorf("auth filestore: id is empty")
	}
	cleanID := filepath.Clean(filepath.FromSlash(id))
	if filepath.IsAbs(cleanID) {
		rel, errRel := filepath.Rel(filepath.Clean(baseDir), cleanID)
		if errRel != nil {
			return "", fmt.Errorf("auth filestore: resolve auth identifier %s: %w", id, errRel)
		}
		cleanID = rel
	}
	if cleanID == "." || cleanID == ".." || strings.HasPrefix(cleanID, ".."+string(os.PathSeparator)) || filepath.IsAbs(cleanID) {
		return "", fmt.Errorf("auth filestore: invalid auth identifier %s", id)
	}
	if errReserved := rejectReservedAuthLockPath(cleanID); errReserved != nil {
		return "", fmt.Errorf("auth filestore: %w", errReserved)
	}
	return cleanID, nil
}

func (s *GitTokenStore) remoteAuthBlobDeleteStateLocked(ctx context.Context, rel string, original gitRemoteAuthBlob) (authDeleteProbeState, error) {
	remoteState, errRemoteState := s.remoteBranchPreconditionLocked(ctx)
	if errRemoteState != nil {
		return authDeleteProbeOriginal, fmt.Errorf("git token store: refresh remote for delete verification: %w", errRemoteState)
	}
	current, errBlob := readGitRemoteAuthBlob(s.repoDirSnapshot(), remoteState, rel)
	if errBlob != nil {
		return authDeleteProbeOriginal, fmt.Errorf("git token store: inspect remote auth during delete verification: %w", errBlob)
	}
	if !current.exists {
		return authDeleteProbeAbsent, nil
	}
	if original.exists && current.mode == original.mode && bytes.Equal(current.data, original.data) {
		return authDeleteProbeOriginal, nil
	}
	return authDeleteProbeReplaced, nil
}

func (s *GitTokenStore) remoteBranchMatchesLocalHeadLocked(ctx context.Context) (bool, error) {
	localHead, errLocalHead := captureGitLocalHead(s.repoDirSnapshot())
	if errLocalHead != nil {
		return false, errLocalHead
	}
	remoteState, errRemoteState := s.remoteBranchPreconditionLocked(ctx)
	if errRemoteState != nil {
		return false, fmt.Errorf("git token store: refresh remote for save verification: %w", errRemoteState)
	}
	return localHead.exists && remoteState.exists && localHead.name == remoteState.branch && localHead.hash == remoteState.hash, nil
}
