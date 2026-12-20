package store

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/client"
	"github.com/go-git/go-git/v6/plumbing/format/index"
	"github.com/go-git/go-git/v6/plumbing/transport"
)

func (s *GitTokenStore) checkoutConfiguredBranch(ctx context.Context, repo *git.Repository, worktree *git.Worktree, clientOptions []client.Option) error {
	branchRefName := plumbing.NewBranchReferenceName(s.branch)
	headRef, errHead := repo.Head()
	switch {
	case errHead == nil && headRef.Name() == branchRefName:
		return nil
	case errHead != nil && !errors.Is(errHead, plumbing.ErrReferenceNotFound):
		return fmt.Errorf("git token store: get head: %w", errHead)
	}

	if err := worktree.Checkout(&git.CheckoutOptions{Branch: branchRefName}); err == nil {
		return nil
	} else if _, errRef := repo.Reference(branchRefName, true); errRef == nil {
		return fmt.Errorf("git token store: checkout branch %s: %w", s.branch, err)
	} else if !errors.Is(errRef, plumbing.ErrReferenceNotFound) {
		return fmt.Errorf("git token store: inspect branch %s: %w", s.branch, errRef)
	} else if err := s.checkoutConfiguredRemoteTrackingBranch(ctx, repo, worktree, branchRefName, clientOptions); err != nil {
		return fmt.Errorf("git token store: checkout branch %s: %w", s.branch, err)
	}

	return nil
}

func (s *GitTokenStore) checkoutConfiguredRemoteTrackingBranch(ctx context.Context, repo *git.Repository, worktree *git.Worktree, branchRefName plumbing.ReferenceName, clientOptions []client.Option) error {
	remoteRefName := plumbing.ReferenceName("refs/remotes/origin/" + s.branch)
	remoteRef, err := repo.Reference(remoteRefName, true)
	if errors.Is(err, plumbing.ErrReferenceNotFound) {
		if errSync := syncRemoteReferences(ctx, repo, clientOptions); errSync != nil {
			return fmt.Errorf("sync remote refs: %w", errSync)
		}
		remoteRef, err = repo.Reference(remoteRefName, true)
	}
	if err != nil {
		return err
	}
	if err := worktree.Checkout(&git.CheckoutOptions{Branch: branchRefName, Create: true, Hash: remoteRef.Hash()}); err != nil {
		return err
	}

	cfg, err := repo.Config()
	if err != nil {
		return fmt.Errorf("git token store: repo config: %w", err)
	}
	if _, ok := cfg.Branches[s.branch]; !ok {
		cfg.Branches[s.branch] = &config.Branch{Name: s.branch}
	}
	cfg.Branches[s.branch].Remote = "origin"
	cfg.Branches[s.branch].Merge = branchRefName
	if err := repo.SetConfig(cfg); err != nil {
		return fmt.Errorf("git token store: set branch config: %w", err)
	}
	return nil
}

func syncRemoteReferences(ctx context.Context, repo *git.Repository, clientOptions []client.Option) error {
	if err := repo.FetchContext(ctx, &git.FetchOptions{ClientOptions: clientOptions, RemoteName: "origin"}); err != nil && !errors.Is(err, git.NoErrAlreadyUpToDate) {
		return err
	}
	return nil
}

// resolveRemoteDefaultBranch queries the origin remote to determine the remote's default branch
// (the target of HEAD) and returns the corresponding local branch reference name (e.g. refs/heads/master).
func resolveRemoteDefaultBranch(ctx context.Context, repo *git.Repository, clientOptions []client.Option) (resolvedRemoteBranch, error) {
	if err := syncRemoteReferences(ctx, repo, clientOptions); err != nil {
		return resolvedRemoteBranch{}, fmt.Errorf("resolve remote default: sync remote refs: %w", err)
	}
	remote, err := repo.Remote("origin")
	if err != nil {
		return resolvedRemoteBranch{}, fmt.Errorf("resolve remote default: get remote: %w", err)
	}
	refs, err := remote.ListContext(ctx, &git.ListOptions{ClientOptions: clientOptions})
	if err != nil {
		if resolved, ok := resolveRemoteDefaultBranchFromLocal(repo); ok {
			return resolved, nil
		}
		return resolvedRemoteBranch{}, fmt.Errorf("resolve remote default: list remote refs: %w", err)
	}
	for _, r := range refs {
		if r.Name() == plumbing.HEAD {
			if r.Type() == plumbing.SymbolicReference {
				if target, ok := normalizeRemoteBranchReference(r.Target()); ok {
					return resolvedRemoteBranch{name: target}, nil
				}
			}
			s := r.String()
			if idx := strings.Index(s, "->"); idx != -1 {
				if target, ok := normalizeRemoteBranchReference(plumbing.ReferenceName(strings.TrimSpace(s[idx+2:]))); ok {
					return resolvedRemoteBranch{name: target}, nil
				}
			}
		}
	}
	if resolved, ok := resolveRemoteDefaultBranchFromLocal(repo); ok {
		return resolved, nil
	}
	for _, r := range refs {
		if normalized, ok := normalizeRemoteBranchReference(r.Name()); ok {
			return resolvedRemoteBranch{name: normalized, hash: r.Hash()}, nil
		}
	}
	return resolvedRemoteBranch{}, fmt.Errorf("resolve remote default: remote default branch not found")
}

func resolveRemoteDefaultBranchFromLocal(repo *git.Repository) (resolvedRemoteBranch, bool) {
	ref, err := repo.Reference(plumbing.ReferenceName("refs/remotes/origin/HEAD"), true)
	if err != nil || ref.Type() != plumbing.SymbolicReference {
		return resolvedRemoteBranch{}, false
	}
	target, ok := normalizeRemoteBranchReference(ref.Target())
	if !ok {
		return resolvedRemoteBranch{}, false
	}
	return resolvedRemoteBranch{name: target}, true
}

func normalizeRemoteBranchReference(name plumbing.ReferenceName) (plumbing.ReferenceName, bool) {
	switch {
	case strings.HasPrefix(name.String(), "refs/heads/"):
		return name, true
	case strings.HasPrefix(name.String(), "refs/remotes/origin/"):
		return plumbing.NewBranchReferenceName(strings.TrimPrefix(name.String(), "refs/remotes/origin/")), true
	default:
		return "", false
	}
}

func shouldFallbackToCurrentBranch(repo *git.Repository, err error) bool {
	if !errors.Is(err, transport.ErrAuthenticationRequired) && !errors.Is(err, transport.ErrEmptyRemoteRepository) {
		return false
	}
	_, headErr := repo.Head()
	return headErr == nil
}

// checkoutRemoteDefaultBranch ensures the working tree is checked out to the remote's default branch
// (the branch target of origin/HEAD). If the local branch does not exist it will be created to track
// the remote branch.
func checkoutRemoteDefaultBranch(ctx context.Context, repo *git.Repository, worktree *git.Worktree, clientOptions []client.Option) error {
	resolved, err := resolveRemoteDefaultBranch(ctx, repo, clientOptions)
	if err != nil {
		return err
	}
	branchRefName := resolved.name
	// If HEAD already points to the desired branch, nothing to do.
	headRef, errHead := repo.Head()
	if errHead == nil && headRef.Name() == branchRefName {
		return nil
	}
	// If local branch exists, attempt a checkout
	if _, err := repo.Reference(branchRefName, true); err == nil {
		if err := worktree.Checkout(&git.CheckoutOptions{Branch: branchRefName}); err != nil {
			return fmt.Errorf("checkout branch %s: %w", branchRefName.String(), err)
		}
		return nil
	}
	// Try to find the corresponding remote tracking ref (refs/remotes/origin/<name>)
	branchShort := strings.TrimPrefix(branchRefName.String(), "refs/heads/")
	remoteRefName := plumbing.ReferenceName("refs/remotes/origin/" + branchShort)
	hash := resolved.hash
	if remoteRef, err := repo.Reference(remoteRefName, true); err == nil {
		hash = remoteRef.Hash()
	} else if err != nil && !errors.Is(err, plumbing.ErrReferenceNotFound) {
		return fmt.Errorf("checkout remote default: remote ref %s: %w", remoteRefName.String(), err)
	}
	if hash == plumbing.ZeroHash {
		return fmt.Errorf("checkout remote default: remote ref %s not found", remoteRefName.String())
	}
	if err := worktree.Checkout(&git.CheckoutOptions{Branch: branchRefName, Create: true, Hash: hash}); err != nil {
		return fmt.Errorf("checkout create branch %s: %w", branchRefName.String(), err)
	}
	cfg, err := repo.Config()
	if err != nil {
		return fmt.Errorf("git token store: repo config: %w", err)
	}
	if _, ok := cfg.Branches[branchShort]; !ok {
		cfg.Branches[branchShort] = &config.Branch{Name: branchShort}
	}
	cfg.Branches[branchShort].Remote = "origin"
	cfg.Branches[branchShort].Merge = branchRefName
	if err := repo.SetConfig(cfg); err != nil {
		return fmt.Errorf("git token store: set branch config: %w", err)
	}
	return nil
}

func (s *GitTokenStore) remoteBranchPreconditionLocked(ctx context.Context) (gitRemotePrecondition, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return gitRemotePrecondition{}, errContext
	}
	repoDir := s.repoDirSnapshot()
	if repoDir == "" {
		return gitRemotePrecondition{}, fmt.Errorf("git token store: repository path not configured")
	}
	repo, err := git.PlainOpen(repoDir)
	if err != nil {
		return gitRemotePrecondition{}, fmt.Errorf("git token store: open repo for remote check: %w", err)
	}
	branch := plumbing.ReferenceName("")
	if s.branch != "" {
		branch = plumbing.NewBranchReferenceName(s.branch)
	} else {
		head, errHead := repo.Reference(plumbing.HEAD, false)
		if errHead != nil {
			return gitRemotePrecondition{}, fmt.Errorf("git token store: resolve target branch: %w", errHead)
		}
		if head.Type() == plumbing.SymbolicReference {
			branch = head.Target()
		} else {
			branch = head.Name()
		}
	}
	if !branch.IsBranch() {
		return gitRemotePrecondition{}, fmt.Errorf("git token store: target reference %s is not a branch", branch)
	}
	state := gitRemotePrecondition{branch: branch}
	remote, errRemote := repo.Remote("origin")
	if errRemote != nil {
		return gitRemotePrecondition{}, fmt.Errorf("git token store: open origin for remote check: %w", errRemote)
	}
	if err := s.checkGitOrigin(remote); err != nil {
		return gitRemotePrecondition{}, err
	}
	refs, errList := remote.ListContext(ctx, &git.ListOptions{ClientOptions: s.gitClientOptions()})
	if errList != nil {
		if errors.Is(errList, transport.ErrEmptyRemoteRepository) {
			return state, nil
		}
		return gitRemotePrecondition{}, fmt.Errorf("git token store: list origin for remote check: %w", errList)
	}
	found := false
	for _, ref := range refs {
		if ref != nil && ref.Name() == branch {
			found = true
			break
		}
	}
	if !found {
		return state, nil
	}

	remoteRef := plumbing.ReferenceName("refs/remotes/origin/" + strings.TrimPrefix(branch.String(), "refs/heads/"))
	refSpec := config.RefSpec("+" + branch.String() + ":" + remoteRef.String())
	errFetch := repo.FetchContext(ctx, &git.FetchOptions{
		ClientOptions: s.gitClientOptions(),
		RemoteName:    "origin",
		RefSpecs:      []config.RefSpec{refSpec},
		Force:         true,
		Tags:          plumbing.NoTags,
	})
	if errFetch != nil && !errors.Is(errFetch, git.NoErrAlreadyUpToDate) {
		return gitRemotePrecondition{}, fmt.Errorf("git token store: fetch target branch %s: %w", branch, errFetch)
	}
	fetched, errReference := repo.Reference(remoteRef, true)
	if errReference != nil {
		return gitRemotePrecondition{}, fmt.Errorf("git token store: resolve fetched target branch %s: %w", branch, errReference)
	}
	if fetched.Hash() == plumbing.ZeroHash {
		return gitRemotePrecondition{}, fmt.Errorf("git token store: fetched target branch %s has no commit", branch)
	}
	state.hash = fetched.Hash()
	state.exists = true
	return state, nil
}

func captureGitLocalHead(repoDir string) (gitLocalHeadSnapshot, error) {
	repo, errOpen := git.PlainOpen(repoDir)
	if errOpen != nil {
		return gitLocalHeadSnapshot{}, fmt.Errorf("git token store: open repo before save: %w", errOpen)
	}
	head, errHead := repo.Head()
	if errors.Is(errHead, plumbing.ErrReferenceNotFound) {
		return gitLocalHeadSnapshot{}, nil
	}
	if errHead != nil {
		return gitLocalHeadSnapshot{}, fmt.Errorf("git token store: resolve local head before save: %w", errHead)
	}
	return gitLocalHeadSnapshot{name: head.Name(), hash: head.Hash(), exists: true}, nil
}

func gitCommitIsAncestor(repoDir string, ancestorHash, descendantHash plumbing.Hash) (bool, error) {
	repo, errOpen := git.PlainOpen(repoDir)
	if errOpen != nil {
		return false, fmt.Errorf("git token store: open repo for commit ancestry: %w", errOpen)
	}
	ancestor, errAncestor := repo.CommitObject(ancestorHash)
	if errAncestor != nil {
		return false, fmt.Errorf("git token store: resolve written commit: %w", errAncestor)
	}
	descendant, errDescendant := repo.CommitObject(descendantHash)
	if errDescendant != nil {
		return false, fmt.Errorf("git token store: resolve remote commit: %w", errDescendant)
	}
	isAncestor, errCheck := ancestor.IsAncestor(descendant)
	if errCheck != nil {
		return false, fmt.Errorf("git token store: inspect remote commit ancestry: %w", errCheck)
	}
	return isAncestor, nil
}

func (s *GitTokenStore) resetGitWorkspaceAfterFailedSaveLocked(remote gitRemotePrecondition, local gitLocalHeadSnapshot, relPaths ...string) error {
	repo, errOpen := git.PlainOpen(s.repoDirSnapshot())
	if errOpen != nil {
		return fmt.Errorf("open repo: %w", errOpen)
	}
	worktree, errWorktree := repo.Worktree()
	if errWorktree != nil {
		return fmt.Errorf("open worktree: %w", errWorktree)
	}

	targetName := remote.branch
	targetHash := remote.hash
	targetExists := remote.exists
	if !targetExists && local.exists {
		targetName = local.name
		targetHash = local.hash
		targetExists = true
	}
	if targetExists {
		if errReference := repo.Storer.SetReference(plumbing.NewHashReference(targetName, targetHash)); errReference != nil {
			return fmt.Errorf("restore branch reference: %w", errReference)
		}
		if errReset := worktree.Reset(&git.ResetOptions{Commit: targetHash, Mode: git.MixedReset}); errReset != nil {
			return fmt.Errorf("reset index: %w", errReset)
		}
		return nil
	}

	if targetName != "" {
		if errRemove := repo.Storer.RemoveReference(targetName); errRemove != nil && !errors.Is(errRemove, plumbing.ErrReferenceNotFound) {
			return fmt.Errorf("remove failed branch reference: %w", errRemove)
		}
	}
	idx, errIndex := repo.Storer.Index()
	if errIndex != nil {
		return fmt.Errorf("load index: %w", errIndex)
	}
	for _, relPath := range relPaths {
		if _, errRemove := idx.Remove(relPath); errRemove != nil && !errors.Is(errRemove, index.ErrEntryNotFound) {
			return fmt.Errorf("remove %s from index: %w", relPath, errRemove)
		}
	}
	idx.Cache = nil
	if errStore := repo.Storer.SetIndex(idx); errStore != nil {
		return fmt.Errorf("store restored index: %w", errStore)
	}
	return nil
}

func wrapOptionalError(message string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", message, err)
}

func (s *GitTokenStore) commitAndPushLocked(ctx context.Context, message string, relPaths ...string) error {
	remoteState, errRemote := s.remoteBranchPreconditionLocked(ctx)
	if errRemote != nil {
		return errRemote
	}
	return s.commitAndPushAgainstRemoteLocked(ctx, message, remoteState, relPaths...)
}
