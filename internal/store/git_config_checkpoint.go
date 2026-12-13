package store

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/transport"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// A credential-only push can move HEAD without changing config.yaml. Keep
// the independently observed base and outstanding publish digests outside
// the worktree. Writers hold the existing repository lock. The journal
// can inspect the atomic snapshot without taking a second lock.
const gitConfigCheckpointName = "cliproxy-config-v1"

var errGitConfigCheckpoint = errors.New("git token store: invalid configuration checkpoint")

type gitConfigCheckpoint struct {
	Origin  string                 `json:"origin"`
	Branch  plumbing.ReferenceName `json:"branch"`
	Base    string                 `json:"base"`
	Pending pendingConfigUploads   `json:"pending,omitempty"`
}

func gitConfigOrigin(remote string) (string, error) {
	ep, err := transport.ParseURL(remote)
	if err != nil {
		return "", errGitOriginChanged
	}
	if ep.Scheme == "file" {
		ep.Path, err = gitFileRepositoryPath(ep.Path)
		if err != nil {
			return "", errGitOriginChanged
		}
	}
	sum := gitRemoteDigest(ep)
	return hex.EncodeToString(sum[:]), nil
}

func validGitConfigDigest(tag string) bool {
	if len(tag) != 66 || tag[0] != '"' || tag[65] != '"' {
		return false
	}
	_, err := hex.DecodeString(tag[1:65])
	return err == nil
}

func readGitConfigCheckpoint(repo, remote string) (state gitConfigCheckpoint, result error) {
	origin, err := gitConfigOrigin(remote)
	if err != nil {
		return state, err
	}
	root, err := os.OpenRoot(filepath.Join(repo, ".git"))
	if err != nil {
		return state, err
	}
	defer func() { result = errors.Join(result, root.Close()) }()
	info, err := root.Lstat(gitConfigCheckpointName)
	if errors.Is(err, fs.ErrNotExist) {
		return gitConfigCheckpoint{Origin: origin}, nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() > 8192 {
		return state, errGitConfigCheckpoint
	}
	raw, err := root.ReadFile(gitConfigCheckpointName)
	if err != nil || json.Unmarshal(raw, &state) != nil || !state.Branch.IsBranch() || state.Branch.Validate() != nil ||
		state.Base != "" && !validGitConfigDigest(state.Base) || len(state.Pending) > maxPendingConfigUploads {
		return state, errGitConfigCheckpoint
	}
	for _, d := range state.Pending {
		if !validGitConfigDigest(d.Upload) || !validGitConfigDigest(d.Source) {
			return state, errGitConfigCheckpoint
		}
	}
	if state.Origin != origin {
		return state, errGitOriginChanged
	}
	return state, nil
}

func (state gitConfigCheckpoint) save(repo string) (result error) {
	data, err := json.Marshal(state)
	if err != nil {
		return errGitConfigCheckpoint
	}
	root, err := os.OpenRoot(filepath.Join(repo, ".git"))
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, root.Close()) }()
	return writeGitLocalFile(root, gitConfigCheckpointName, "cliproxy-tmp-"+rand.Text(), data, nil)
}

func gitConfigBranch(repo string) (plumbing.ReferenceName, error) {
	repository, err := git.PlainOpen(repo)
	if err != nil {
		return "", err
	}
	ref, err := repository.Reference(plumbing.HEAD, false)
	if err != nil || ref.Type() != plumbing.SymbolicReference || !ref.Target().IsBranch() {
		return "", errGitConfigCheckpoint
	}
	return ref.Target(), nil
}

// Reconcile only the exact upload that lost its acknowledgement. A match
// also recovers a randomly salted management key without hashing it again.
func (state *gitConfigCheckpoint) confirm(remote []byte) (source string) {
	tag := gitConfigTag(remote)
	if source = state.Pending.sourceFor(tag); source != "" {
		state.Base, state.Pending = tag, nil
	}
	return source
}

func (s *GitTokenStore) reconcileGitConfig(ctx context.Context, repo string, head []byte, diverged bool) error {
	state, err := readGitConfigCheckpoint(repo, s.remote)
	if err != nil {
		return err
	}
	previous := state
	branch, err := gitConfigBranch(repo)
	if err != nil {
		return err
	}
	headTag := gitConfigTag(head)
	if state.Branch != branch {
		state = gitConfigCheckpoint{Origin: state.Origin, Branch: branch, Base: headTag}
	}
	if diverged || len(state.Pending) != 0 || state.Base != headTag {
		// A failed push can also leave a speculative HEAD. Only a complete
		// remote read can distinguish it from another instance's commit.
		revision, errRead := s.remoteBranchPreconditionLocked(ctx)
		if errRead != nil {
			return errRead
		}
		if revision.branch != branch {
			return errRemoteConfigChanged
		}
		remote, errRead := gitConfigBlob(repo, revision)
		if errRead != nil {
			return errRead
		}
		current, errRead := readGitConfigFile(ctx, repo)
		if errRead != nil {
			return errRead
		}
		remoteTag, currentTag := gitConfigTag(remote), gitConfigTag(current)
		source := state.confirm(remote)
		switch {
		case currentTag == remoteTag:
			// A manual reconciliation can also converge on a peer's bytes.
			if remoteTag != state.Base {
				state.Base, state.Pending = remoteTag, nil
			}
		case len(state.Pending) != 0 && remoteTag != state.Base:
			// An unrelated writer won while our request was outstanding.
			// Even a local rollback to the old base is an intentional edit.
			return errRemoteConfigChanged
		case source != "" && currentTag != source:
			// The local file has another pending edit, based on this upload.
		case source != "" || remoteTag != state.Base && currentTag == state.Base:
			if remote == nil {
				return errRemoteConfigChanged
			}
			if err = config.ValidateConfigMirror(remote); err != nil {
				return err
			}
			if err = installConfigMirror(filepath.Join(repo, gitConfigPath), current, remote); err != nil {
				return err
			}
			state.Base = remoteTag
		case remoteTag != state.Base:
			return errRemoteConfigChanged
		}
	}
	if state.Branch != previous.Branch || state.Base != previous.Base || len(state.Pending) != len(previous.Pending) {
		if err = state.save(repo); err != nil {
			return err
		}
	}
	s.configBase = gitConfigBase{repo: repo, tag: state.Base}
	return nil
}

func (s *GitTokenStore) publishGitConfig(ctx context.Context, repo string, source []byte) error {
	state, err := readGitConfigCheckpoint(repo, s.remote)
	if err != nil {
		return err
	}
	// Validate before contacting the remote on the normal path. During
	// recovery, first try to reuse the exact, already validated upload.
	var prepared []byte
	if len(state.Pending) == 0 {
		prepared, err = config.PrepareConfigUpload(source)
		if err != nil {
			return err
		}
	}
	revision, err := s.remoteBranchPreconditionLocked(ctx)
	if err != nil {
		return err
	}
	remote, err := gitConfigBlob(repo, revision)
	if err != nil {
		return err
	}
	if state.Branch == "" {
		head, errHead := gitHeadConfig(repo)
		if errHead != nil {
			return errHead
		}
		state.Branch, state.Base = revision.branch, gitConfigTag(head)
	}
	if state.Branch != revision.branch {
		return errRemoteConfigChanged
	}
	if s.configBase.repo == repo && s.configBase.tag != state.Base && !bytes.Equal(source, remote) {
		return errRemoteConfigChanged
	}
	before := state
	if len(state.Pending) != 0 {
		if state.confirm(remote) == gitConfigTag(source) {
			prepared = remote
		} else {
			prepared, err = config.PrepareConfigUpload(source)
			if err != nil {
				return err
			}
		}
	}
	base := gitConfigBase{repo: repo, tag: state.Base}
	// A rollback to the unchanged base must still advance the branch lease:
	// an older request can complete after we fetched this tip. Do not add
	// the base itself as a candidate when that acknowledgement is lost.
	fence := len(state.Pending) != 0 && bytes.Equal(prepared, remote) && gitConfigTag(remote) == state.Base
	err = base.publish(ctx, source, prepared, remote, fence, func(snapshot authFileSnapshot) error {
		previous := state
		if !fence {
			state.Pending = state.Pending.remember(source, snapshot.data)
			if errSave := state.save(repo); errSave != nil {
				return errSave
			}
		}
		s.configBase = base
		errPush := s.commitAndPushAgainstRemoteWithSnapshotsLocked(ctx, "Update config", revision, map[string]authFileSnapshot{gitConfigPath: snapshot}, gitConfigPath)
		if errPush != nil {
			if attempt, sent := gitPushAttemptFromError(errPush); !fence && (!sent || attempt.rejected) {
				return errors.Join(errPush, previous.save(repo))
			}
		}
		return errPush
	})
	if err != nil {
		return err
	}
	state.Base, state.Pending = base.tag, nil
	if state.Base != before.Base || len(before.Pending) != 0 || !bytes.Equal(remote, prepared) {
		if err = state.save(repo); err != nil {
			return err
		}
	}
	s.configBase = base
	return nil
}
