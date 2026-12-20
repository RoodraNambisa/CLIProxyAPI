package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/filemode"
	"github.com/go-git/go-git/v6/plumbing/object"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

// PersistAuthFiles commits and pushes the provided paths to the remote repository.
// It no-ops when the store is not fully configured or when there are no paths.
func (s *GitTokenStore) PersistAuthFiles(ctx context.Context, message string, paths ...string) (resultErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return errContext
	}
	if len(paths) == 0 {
		return nil
	}
	s.bindingMu.RLock()
	defer s.bindingMu.RUnlock()
	if err := s.ensureRepositoryLocked(ctx); err != nil {
		return err
	}

	filtered, errPaths := s.authPersistencePaths(paths)
	if errPaths != nil {
		return errPaths
	}
	if len(filtered) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if errContext := ctx.Err(); errContext != nil {
		return errContext
	}
	unlockRepository, errRepositoryLock := lockGitRepository(s.repoDirSnapshot())
	if errRepositoryLock != nil {
		return errRepositoryLock
	}
	defer func() {
		if errUnlock := unlockRepository(); errUnlock != nil {
			log.WithError(errUnlock).Error("git token store: unlock repository after auth persistence")
		}
	}()
	repoDir := s.repoDirSnapshot()
	baseDir := s.baseDirSnapshot()
	root, errRoot := os.OpenRoot(repoDir)
	if errRoot != nil {
		return fmt.Errorf("git token store: open repository root for auth persistence: %w", errRoot)
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.WithError(errClose).Error("git token store: close repository root after auth persistence")
		}
	}()
	pathLockTargets, persistentLockTargets, errLockTargets := gitAuthPersistenceLockTargets(root, repoDir, filtered)
	if errLockTargets != nil {
		return errLockTargets
	}
	authRoot, errAuthRoot := os.OpenRoot(baseDir)
	if errAuthRoot != nil {
		return fmt.Errorf("git token store: open auth root for persistence: %w", errAuthRoot)
	}
	defer func() {
		resultErr = errors.Join(resultErr, authRoot.Close())
	}()
	unlockRootMutation, errMutationLock := authfileguard.LockRootMutationContext(ctx, authRoot)
	if errMutationLock != nil {
		return fmt.Errorf("git token store: lock auth root for persistence: %w", errMutationLock)
	}
	defer func() {
		if errUnlock := unlockRootMutation(); errUnlock != nil {
			log.WithError(errUnlock).Error("git token store: unlock auth root after persistence")
		}
	}()
	unlockFiles, errLock := lockGitAuthFiles(ctx, root, pathLockTargets, persistentLockTargets)
	if errLock != nil {
		return errLock
	}
	defer func() { resultErr = errors.Join(resultErr, unlockFiles()) }()

	remoteState, errRemote := s.remoteBranchPreconditionLocked(ctx)
	if errRemote != nil {
		return errRemote
	}

	return s.persistCapturedAuthsLocked(ctx, root, repoDir, message, remoteState, filtered)
}

func (s *GitTokenStore) authPersistencePaths(paths []string) ([]string, error) {
	filtered := make([]string, 0, len(paths))
	seen := make(map[string]struct{}, len(paths))
	for _, p := range paths {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			continue
		}
		rel, err := s.relativeToRepo(trimmed)
		if err != nil {
			return nil, err
		}
		rel = filepath.Clean(rel)
		if errReserved := rejectReservedAuthLockPath(rel); errReserved != nil {
			return nil, fmt.Errorf("git token store: %w", errReserved)
		}
		if _, exists := seen[rel]; exists {
			continue
		}
		seen[rel] = struct{}{}
		filtered = append(filtered, rel)
	}

	sort.Strings(filtered)
	return filtered, nil
}

func (s *GitTokenStore) persistCapturedAuthsLocked(ctx context.Context, root *os.Root, repoDir, message string, remoteState gitRemotePrecondition, filtered []string) error {
	snapshots := make(map[string]authFileSnapshot, len(filtered))
	persistPaths := make([]string, 0, len(filtered))
	for _, rel := range filtered {
		path := filepath.Join(repoDir, filepath.FromSlash(rel))
		snapshot, errSnapshot := captureAuthFileSnapshot(root, filepath.FromSlash(rel))
		if errSnapshot == nil {
			errSnapshot = authfileguard.ValidatePersistSnapshot(ctx, snapshot.data, snapshot.exists)
		}
		if errSnapshot == nil {
			errSnapshot = snapshot.rejectRetiredGeminiCLIAuthPersistence()
		}
		if errors.Is(errSnapshot, cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly) {
			authfileguard.MarkRetired(path)
			remoteBlob, errBlob := readGitRemoteAuthBlob(repoDir, remoteState, rel)
			if errBlob != nil {
				return errBlob
			}
			if remoteBlob.exists && !cliproxyauth.IsRetiredGeminiCLIAuthFileData(remoteBlob.data) {
				errSnapshot = removeAuthFileAtRootTransactionTargetLockedContext(ctx, root, filepath.FromSlash(rel))
				if errSnapshot != nil {
					return errSnapshot
				}
				continue
			}
		}
		if errSnapshot != nil {
			return errSnapshot
		}
		if !snapshot.exists && authfileguard.DeleteGenerationFromContext(ctx) != nil {
			skip, err := reconcileGitWatcherDelete(ctx, root, repoDir, rel, remoteState, snapshot)
			if err != nil {
				return err
			}
			if skip {
				continue
			}
		}
		snapshots[rel] = snapshot
		persistPaths = append(persistPaths, rel)
	}
	if len(persistPaths) == 0 {
		return nil
	}
	for _, rel := range persistPaths {
		if !snapshots[rel].exists {
			continue
		}
		if errRetired := rejectRetiredGeminiCLIAuthGitRemoteMutation(repoDir, remoteState, rel); errRetired != nil {
			if errors.Is(errRetired, cliproxyauth.ErrRetiredGeminiCLIAuthReadOnly) {
				authfileguard.MarkRetired(filepath.Join(repoDir, filepath.FromSlash(rel)))
			}
			return errRetired
		}
	}

	if strings.TrimSpace(message) == "" {
		message = "Sync watcher updates"
	}
	return s.commitAndPushAgainstRemoteWithSnapshotsLocked(ctx, message, remoteState, snapshots, persistPaths...)
}

// A delete from the watcher names a previous generation. Restore a remote
// replacement locally instead of publishing a deletion of the newer file.
func reconcileGitWatcherDelete(ctx context.Context, root *os.Root, repoDir, rel string, remoteState gitRemotePrecondition, snapshot authFileSnapshot) (skip bool, err error) {
	remoteBlob, errBlob := readGitRemoteAuthBlob(repoDir, remoteState, rel)
	if errBlob != nil {
		return false, errBlob
	}
	if !remoteBlob.exists {
		return true, nil
	}
	identity := "missing"
	if remoteState.exists {
		identity = remoteState.branch.String() + "@" + remoteState.hash.String()
	}
	switch matchExpectedAuthDeleteGeneration(ctx, "git:"+filepath.ToSlash(rel), identity, true, remoteBlob.data) {
	case authDeleteGenerationUncertain:
		return false, authfileguard.ErrDeleteGenerationUncertain
	case authDeleteGenerationReplaced:
		errRestore := writeAuthFileAtomicallyAtRootTransactionTargetLockedContext(ctx, root, filepath.FromSlash(rel), remoteBlob.data, &snapshot)
		if errRestore != nil {
			return false, fmt.Errorf("git token store: restore remote auth replacement %s: %w", rel, errRestore)
		}
		return true, nil
	}

	return false, nil
}

func rejectRetiredGeminiCLIAuthGitRemoteMutation(repoDir string, remoteState gitRemotePrecondition, rel string) error {
	remoteBlob, errBlob := readGitRemoteAuthBlob(repoDir, remoteState, rel)
	if errBlob != nil {
		return errBlob
	}
	if !remoteBlob.exists {
		return nil
	}
	if errRetired := cliproxyauth.RejectRetiredGeminiCLIAuthFileMutation(remoteBlob.data); errRetired != nil {
		return fmt.Errorf("git token store: %w", errRetired)
	}
	return nil
}

func readGitRemoteAuthBlob(repoDir string, remoteState gitRemotePrecondition, rel string) (gitRemoteAuthBlob, error) {
	if !remoteState.exists {
		return gitRemoteAuthBlob{}, nil
	}
	repo, errOpen := git.PlainOpen(repoDir)
	if errOpen != nil {
		return gitRemoteAuthBlob{}, fmt.Errorf("git token store: inspect existing auth: %w", errOpen)
	}
	commit, errCommit := repo.CommitObject(remoteState.hash)
	if errCommit != nil {
		return gitRemoteAuthBlob{}, fmt.Errorf("git token store: inspect remote auth commit: %w", errCommit)
	}
	tree, errTree := commit.Tree()
	if errTree != nil {
		return gitRemoteAuthBlob{}, fmt.Errorf("git token store: inspect remote auth tree: %w", errTree)
	}
	entry, exists, errEntry := findGitTreeEntry(tree, filepath.ToSlash(rel))
	if errEntry != nil {
		return gitRemoteAuthBlob{}, errEntry
	}
	if !exists {
		return gitRemoteAuthBlob{}, nil
	}
	if !isGitRegularBlobMode(entry.Mode) {
		return gitRemoteAuthBlob{}, fmt.Errorf("%w: remote %s has mode %s", errUnsafeGitAuthPath, filepath.ToSlash(rel), entry.Mode)
	}
	file, errFile := tree.TreeEntryFile(entry)
	if errFile != nil {
		return gitRemoteAuthBlob{}, fmt.Errorf("git token store: open remote auth path: %w", errFile)
	}
	contents, errContents := file.Contents()
	if errContents != nil {
		return gitRemoteAuthBlob{}, fmt.Errorf("git token store: read remote auth path: %w", errContents)
	}
	return gitRemoteAuthBlob{data: []byte(contents), mode: entry.Mode, exists: true}, nil
}

func findGitTreeEntry(tree *object.Tree, rel string) (*object.TreeEntry, bool, error) {
	if tree == nil {
		return nil, false, fmt.Errorf("git token store: remote auth tree is nil")
	}
	clean := strings.Trim(filepath.ToSlash(rel), "/")
	if clean == "" {
		return nil, false, fmt.Errorf("%w: remote auth path is empty", errUnsafeGitAuthPath)
	}
	parts := strings.Split(clean, "/")
	current := tree
	for indexPart, part := range parts {
		if part == "" || part == "." || part == ".." {
			return nil, false, fmt.Errorf("%w: invalid remote auth path %s", errUnsafeGitAuthPath, rel)
		}
		var entry *object.TreeEntry
		for indexEntry := range current.Entries {
			if current.Entries[indexEntry].Name == part {
				entryCopy := current.Entries[indexEntry]
				entry = &entryCopy
				break
			}
		}
		if entry == nil {
			return nil, false, nil
		}
		if indexPart == len(parts)-1 {
			return entry, true, nil
		}
		if entry.Mode != filemode.Dir {
			return nil, false, fmt.Errorf("%w: remote path component %s has mode %s", errUnsafeGitAuthPath, part, entry.Mode)
		}
		next, errNext := current.Tree(part)
		if errNext != nil {
			return nil, false, fmt.Errorf("git token store: read remote auth directory %s: %w", part, errNext)
		}
		current = next
	}
	return nil, false, nil
}

func isGitRegularBlobMode(mode filemode.FileMode) bool {
	return mode.IsRegular() || mode == filemode.Executable
}
