package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/client"
	"github.com/go-git/go-git/v6/plumbing/filemode"
	"github.com/go-git/go-git/v6/plumbing/format/index"
	"github.com/go-git/go-git/v6/plumbing/object"
	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/jsonsemantic"
	log "github.com/sirupsen/logrus"
)

func (s *GitTokenStore) commitAndPushAgainstRemoteLocked(ctx context.Context, message string, remoteState gitRemotePrecondition, relPaths ...string) error {
	return s.commitAndPushAgainstRemoteWithSnapshotsLocked(ctx, message, remoteState, nil, relPaths...)
}

func (s *GitTokenStore) commitAndPushAgainstRemoteWithSnapshotsLocked(ctx context.Context, message string, remoteState gitRemotePrecondition, snapshots map[string]authFileSnapshot, relPaths ...string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return errContext
	}
	repoDir := s.repoDirSnapshot()
	if repoDir == "" {
		return fmt.Errorf("git token store: repository path not configured")
	}
	repo, err := git.PlainOpen(repoDir)
	if err != nil {
		return fmt.Errorf("git token store: open repo: %w", err)
	}
	worktree, err := repo.Worktree()
	if err != nil {
		return fmt.Errorf("git token store: worktree: %w", err)
	}
	if remoteState.exists {
		head, errHead := repo.Head()
		if errHead != nil {
			return fmt.Errorf("git token store: resolve local branch before remote reset: %w", errHead)
		}
		if head.Name() != remoteState.branch {
			return fmt.Errorf("git token store: local branch %s does not match target branch %s", head.Name(), remoteState.branch)
		}
		if errReset := worktree.Reset(&git.ResetOptions{Commit: remoteState.hash, Mode: git.MixedReset}); errReset != nil {
			return fmt.Errorf("git token store: reset index to checked remote %s: %w", remoteState.hash, errReset)
		}
	}
	if errContext := ctx.Err(); errContext != nil {
		return errContext
	}
	added := false
	hasExistingSnapshot := false
	if snapshots != nil {
		// Stage captured bytes directly so a later working-tree change cannot replace validated content.
		idx, errIndex := repo.Storer.Index()
		if errIndex != nil {
			return fmt.Errorf("git token store: load index for auth snapshots: %w", errIndex)
		}
		for _, rel := range relPaths {
			if strings.TrimSpace(rel) == "" {
				continue
			}
			snapshot, ok := snapshots[rel]
			if !ok {
				return fmt.Errorf("git token store: missing immutable snapshot for %s", rel)
			}
			if !snapshot.exists {
				if _, errRemove := idx.Remove(rel); errRemove != nil && !errors.Is(errRemove, index.ErrEntryNotFound) {
					return fmt.Errorf("git token store: remove %s from index: %w", rel, errRemove)
				}
				added = true
				continue
			}
			hasExistingSnapshot = true

			blob := &plumbing.MemoryObject{}
			blob.SetType(plumbing.BlobObject)
			if _, errWrite := blob.Write(snapshot.data); errWrite != nil {
				return fmt.Errorf("git token store: encode auth snapshot %s: %w", rel, errWrite)
			}
			hash, errStore := repo.Storer.SetEncodedObject(blob)
			if errStore != nil {
				return fmt.Errorf("git token store: store auth snapshot %s: %w", rel, errStore)
			}
			entry, errEntry := idx.Entry(rel)
			if errors.Is(errEntry, index.ErrEntryNotFound) {
				entry, errEntry = idx.Add(rel)
				if errEntry != nil {
					return fmt.Errorf("git token store: add auth snapshot %s to index: %w", rel, errEntry)
				}
			} else if errEntry != nil {
				return fmt.Errorf("git token store: find auth snapshot %s in index: %w", rel, errEntry)
			}
			entry.Hash = hash
			entry.Size = uint32(len(snapshot.data))
			entry.Mode = filemode.Regular
			added = true
		}
		idx.Cache = nil
		if added {
			if errIndex := repo.Storer.SetIndex(idx); errIndex != nil {
				return fmt.Errorf("git token store: store auth snapshot index: %w", errIndex)
			}
		}
	} else {
		for _, rel := range relPaths {
			if strings.TrimSpace(rel) == "" {
				continue
			}
			if _, err = worktree.Add(rel); err != nil {
				if errors.Is(err, os.ErrNotExist) {
					if _, errRemove := worktree.Remove(rel); errRemove != nil && !errors.Is(errRemove, os.ErrNotExist) {
						return fmt.Errorf("git token store: remove %s: %w", rel, errRemove)
					}
				} else {
					return fmt.Errorf("git token store: add %s: %w", rel, err)
				}
			}
			added = true
		}
	}
	if !added {
		return nil
	}
	publishExistingHead := !remoteState.exists && (snapshots == nil || hasExistingSnapshot)
	if snapshots == nil {
		status, errStatus := gitStoreWorktreeStatus(worktree)
		if errStatus != nil {
			return fmt.Errorf("git token store: status: %w", errStatus)
		}
		if status.IsClean() && !publishExistingHead {
			return nil
		}
	}
	if strings.TrimSpace(message) == "" {
		message = "Update auth store"
	}
	message = gitCommitMessageWithReceipt(message)
	signature := &object.Signature{
		Name:  "CLIProxyAPI",
		Email: "cliproxy@local",
		When:  time.Now(),
	}
	commitHash, err := worktree.Commit(message, &git.CommitOptions{
		Author: signature,
		// Config publication can deliberately advance a lease on rollback.
		// Unchanged, confirmed configurations never enter this function.
		AllowEmptyCommits: snapshots != nil && len(relPaths) == 1 && relPaths[0] == gitConfigPath,
	})
	if err != nil {
		if errors.Is(err, git.ErrEmptyCommit) {
			if !publishExistingHead {
				return nil
			}
		} else {
			return fmt.Errorf("git token store: commit: %w", err)
		}
	}
	headRef, errHead := repo.Head()
	if errHead != nil {
		return fmt.Errorf("git token store: get head: %w", errHead)
	}
	if headRef.Name() != remoteState.branch {
		return fmt.Errorf("git token store: committed branch %s does not match target branch %s", headRef.Name(), remoteState.branch)
	}
	sourceHash := commitHash
	if err != nil {
		sourceHash = headRef.Hash()
	}
	if errRewrite := s.rewriteHeadAsSingleCommit(repo, headRef.Name(), sourceHash, message, signature); errRewrite != nil {
		return errRewrite
	}
	if errContext := ctx.Err(); errContext != nil {
		return errContext
	}
	pushHead, errPushHead := repo.Head()
	if errPushHead != nil {
		return fmt.Errorf("git token store: get candidate head before push: %w", errPushHead)
	}
	if pushHead.Name() != remoteState.branch {
		return fmt.Errorf("git token store: candidate branch %s does not match target branch %s", pushHead.Name(), remoteState.branch)
	}
	pushOpts := &git.PushOptions{
		RemoteURL:     s.remote,
		ClientOptions: append(s.gitClientOptions(), client.WithLoader(gitStoreFileLoader{ctx: ctx, expected: remoteState})),
		RefSpecs:      []config.RefSpec{config.RefSpec(remoteState.branch.String() + ":" + remoteState.branch.String())},
	}
	if remoteState.exists {
		pushOpts.ForceWithLease = &git.ForceWithLease{
			RefName: remoteState.branch,
			Hash:    remoteState.hash,
		}
	}
	observer, _ := ctx.Value(gitPushAttemptObserverContextKey{}).(*gitPushAttemptObserver)
	var pushStarted time.Time
	observePushStart := func() {
		pushStarted = time.Now()
		if observer != nil {
			observer.attempted = true
		}
	}
	switch {
	case s.pushRepoContext != nil:
		observePushStart()
		err = s.pushRepoContext(ctx, repo, pushOpts)
	case s.pushRepo != nil:
		if errContext := ctx.Err(); errContext != nil {
			return errContext
		}
		observePushStart()
		err = s.pushRepo(repo, pushOpts)
	default:
		observePushStart()
		err = repo.PushContext(ctx, pushOpts)
	}
	if observer != nil && !pushStarted.IsZero() {
		observer.duration += time.Since(pushStarted)
	}
	if err != nil {
		if errors.Is(err, git.NoErrAlreadyUpToDate) {
			s.maybeRunGC(repo)
			return nil
		}
		return &gitPushAttemptError{
			branch:   pushHead.Name(),
			hash:     pushHead.Hash(),
			rejected: isGitPushDefinitelyRejected(err),
			err:      fmt.Errorf("git token store: push: %w", err),
		}
	}
	s.maybeRunGC(repo)
	return nil
}

func gitCommitMessageWithReceipt(message string) string {
	return strings.TrimSpace(message) + "\n\nCLIProxy-Write-ID: " + uuid.NewString()
}

// rewriteHeadAsSingleCommit rewrites the current branch tip to a single-parentless commit and leaves history squashed.
func (s *GitTokenStore) rewriteHeadAsSingleCommit(repo *git.Repository, branch plumbing.ReferenceName, commitHash plumbing.Hash, message string, signature *object.Signature) error {
	commitObj, err := repo.CommitObject(commitHash)
	if err != nil {
		return fmt.Errorf("git token store: inspect head commit: %w", err)
	}
	squashed := &object.Commit{
		Author:       *signature,
		Committer:    *signature,
		Message:      message,
		TreeHash:     commitObj.TreeHash,
		ParentHashes: nil,
		Encoding:     commitObj.Encoding,
		ExtraHeaders: commitObj.ExtraHeaders,
	}
	mem := &plumbing.MemoryObject{}
	mem.SetType(plumbing.CommitObject)
	if err := squashed.Encode(mem); err != nil {
		return fmt.Errorf("git token store: encode squashed commit: %w", err)
	}
	newHash, err := repo.Storer.SetEncodedObject(mem)
	if err != nil {
		return fmt.Errorf("git token store: write squashed commit: %w", err)
	}
	if err := repo.Storer.SetReference(plumbing.NewHashReference(branch, newHash)); err != nil {
		return fmt.Errorf("git token store: update branch reference: %w", err)
	}
	return nil
}

func (s *GitTokenStore) maybeRunGC(repo *git.Repository) {
	now := time.Now()
	if now.Sub(s.lastGC) < gcInterval {
		return
	}
	s.lastGC = now

	pruneOpts := git.PruneOptions{
		OnlyObjectsOlderThan: now,
		Handler:              repo.DeleteObject,
	}
	if err := repo.Prune(pruneOpts); err != nil && !errors.Is(err, git.ErrLooseObjectsNotSupported) {
		return
	}
	_ = repo.RepackObjects(&git.RepackConfig{})
}

func ensureEmptyFile(path string) error {
	if _, err := os.Stat(path); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return os.WriteFile(path, []byte{}, 0o600)
		}
		return err
	}
	return nil
}

func writeAuthFileAtomically(path string, data []byte) error {
	return writeAuthFileAtomicallyForSnapshot(path, data, nil)
}

func writeAuthFileAtomicallyForSnapshot(path string, data []byte, expected *authFileSnapshot) error {
	_, err := writeAuthFileAtomicallyForSnapshotWithReceipt(path, data, expected)
	return err
}

func writeAuthFileAtomicallyForSnapshotWithReceipt(path string, data []byte, expected *authFileSnapshot) (authFileSnapshot, error) {
	root, errRoot := os.OpenRoot(filepath.Dir(path))
	if errRoot != nil {
		return authFileSnapshot{}, fmt.Errorf("auth filestore: open auth directory failed: %w", errRoot)
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.WithError(errClose).Error("git token store: close auth directory after write")
		}
	}()
	installed, errWrite := writeAuthFileAtomicallyAtRootWithReceipt(root, filepath.Base(path), data, expected)
	if errWrite != nil {
		return installed, fmt.Errorf("auth filestore: write auth file failed: %w", errWrite)
	}
	return installed, nil
}

func jsonEqual(a, b []byte) bool {
	objA, okA := decodeJSONForComparison(a)
	if !okA {
		return false
	}
	objB, okB := decodeJSONForComparison(b)
	if !okB {
		return false
	}
	return deepEqualJSON(objA, objB)
}

func decodeJSONForComparison(data []byte) (any, bool) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if errDecode := decoder.Decode(&value); errDecode != nil {
		return nil, false
	}
	var trailing any
	if errTrailing := decoder.Decode(&trailing); !errors.Is(errTrailing, io.EOF) {
		return nil, false
	}
	return value, true
}

func deepEqualJSON(a, b any) bool {
	switch valA := a.(type) {
	case map[string]any:
		valB, ok := b.(map[string]any)
		if !ok || len(valA) != len(valB) {
			return false
		}
		for key, subA := range valA {
			subB, ok1 := valB[key]
			if !ok1 || !deepEqualJSON(subA, subB) {
				return false
			}
		}
		return true
	case []any:
		sliceB, ok := b.([]any)
		if !ok || len(valA) != len(sliceB) {
			return false
		}
		for i := range valA {
			if !deepEqualJSON(valA[i], sliceB[i]) {
				return false
			}
		}
		return true
	case json.Number:
		valB, ok := b.(json.Number)
		if !ok {
			return false
		}
		return jsonsemantic.NumbersEqual(valA.String(), valB.String())
	case string:
		valB, ok := b.(string)
		if !ok {
			return false
		}
		return valA == valB
	case bool:
		valB, ok := b.(bool)
		if !ok {
			return false
		}
		return valA == valB
	case nil:
		return b == nil
	default:
		return false
	}
}
