package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

const gitConfigPath = "config/config.yaml"

// Keep a config-specific baseline. Unrelated commits may advance HEAD without
// updating the local configuration or its still-pending watcher notification.
type gitConfigBase struct {
	repo string
	tag  string
}

func gitConfigTag(data []byte) string {
	if data == nil {
		return ""
	}
	return config.SourceETag(data)
}

func readGitConfigFile(ctx context.Context, repo string) ([]byte, error) {
	path := filepath.Join(repo, gitConfigPath)
	if err := validateGitAuthFilesystemPath(repo, path, true, false); err != nil {
		return nil, err
	}
	data, err := config.ReadConfigForPersistence(ctx, path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return data, err
}

func gitConfigBlob(repo string, revision gitRemotePrecondition) ([]byte, error) {
	blob, err := readGitRemoteAuthBlob(repo, revision, gitConfigPath)
	if err != nil {
		return nil, fmt.Errorf("git token store: inspect config: %w", err)
	}
	if !blob.exists {
		return nil, nil
	}
	return blob.data, nil
}

func gitHeadConfig(repo string) ([]byte, error) {
	head, err := captureGitLocalHead(repo)
	if err != nil {
		return nil, err
	}
	return gitConfigBlob(repo, gitRemotePrecondition{exists: head.exists, hash: head.hash, branch: head.name})
}

// Called under the repository lock only during explicit bootstrap. A deleted
// tracked file must never cause startup to seed over the remote config.
func (s *GitTokenStore) bootstrapGitConfig(ctx context.Context, repo string, before, oldHead []byte) error {
	head, err := gitHeadConfig(repo)
	if err != nil {
		return err
	}
	current, err := readGitConfigFile(ctx, repo)
	if err != nil {
		return err
	}
	if err = checkGitConfigCheckout(filepath.Join(repo, gitConfigPath), before, oldHead, current, head); err != nil {
		return err
	}
	s.configBase = gitConfigBase{repo: repo, tag: gitConfigTag(head)}
	return nil
}

func checkGitConfigCheckout(path string, before, oldHead, current, head []byte) error {
	if current == nil && head != nil {
		return fmt.Errorf("git token store: tracked configuration missing: %w", config.ErrConfigSourceChanged)
	}
	if current == nil && before != nil {
		return errors.Join(errRemoteConfigChanged, installConfigMirror(path, nil, before))
	}
	if current == nil {
		return nil
	}
	if before != nil && !bytes.Equal(before, oldHead) && !bytes.Equal(head, oldHead) && !bytes.Equal(before, head) {
		// Retain a dirty local configuration when the checked-out branch also
		// changed it. Never restore over a third, independently edited version.
		if bytes.Equal(current, head) {
			return errors.Join(errRemoteConfigChanged, installConfigMirror(path, current, before))
		}
		return errRemoteConfigChanged
	}
	if head != nil && !bytes.Equal(current, head) {
		if err := config.ValidateConfigMirror(head); err != nil {
			return err
		}
		// Correct checkout line-ending filters only for a fresh or previously
		// clean checkout. Preserve the exact bytes of a pre-existing local edit.
		if (before == nil || bytes.Equal(before, oldHead)) && !bytes.Equal(current, before) && sameGitConfigLines(current, head) {
			return installConfigMirror(path, current, head)
		}
	}
	if err := config.ValidateConfigMirror(current); err != nil {
		if before != nil && bytes.Equal(current, head) && !bytes.Equal(before, current) {
			return errors.Join(err, config.WriteConfigFileFromSnapshot(path, current, before))
		}
		return err
	}
	return nil
}

func sameGitConfigLines(a, b []byte) bool {
	if bytes.IndexByte(a, 0) >= 0 || bytes.IndexByte(b, 0) >= 0 {
		return false
	}
	crlf, lf := []byte("\r\n"), []byte("\n")
	return bytes.Equal(bytes.ReplaceAll(a, crlf, lf), bytes.ReplaceAll(b, crlf, lf))
}

// PersistConfig stages the exact validated bytes and uses the existing Git
// branch lease. Never pull into a working tree with a pending local edit.
func (s *GitTokenStore) PersistConfig(ctx context.Context) (err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	s.bindingMu.RLock()
	defer s.bindingMu.RUnlock()
	if err = s.ensureRepositoryLockedWithRemoteSync(ctx, false); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	repo := s.repoDirSnapshot()
	unlock, err := lockGitRepository(repo)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, unlock()) }()
	source, err := readGitConfigFile(ctx, repo)
	if err != nil || len(bytes.TrimSpace(source)) == 0 {
		return err
	}
	prepared, err := config.PrepareConfigUpload(source)
	if err != nil {
		return err
	}
	if s.configBase.repo != repo {
		head, errHead := gitHeadConfig(repo)
		if errHead != nil {
			return errHead
		}
		s.configBase = gitConfigBase{repo: repo, tag: gitConfigTag(head)}
	}
	remoteState, err := s.remoteBranchPreconditionLocked(ctx)
	if err != nil {
		return err
	}
	remote, err := gitConfigBlob(repo, remoteState)
	if err != nil {
		return err
	}
	return s.configBase.publish(ctx, source, prepared, remote, func(snapshot authFileSnapshot) error {
		return s.commitAndPushAgainstRemoteWithSnapshotsLocked(ctx, "Update config", remoteState, map[string]authFileSnapshot{gitConfigPath: snapshot}, gitConfigPath)
	})
}

func (base *gitConfigBase) publish(ctx context.Context, source, prepared, remote []byte, send func(authFileSnapshot) error) error {
	if !bytes.Equal(remote, prepared) {
		if base.tag != gitConfigTag(remote) {
			return errRemoteConfigChanged
		}
		current, err := readGitConfigFile(ctx, base.repo)
		if err != nil {
			return err
		}
		if !bytes.Equal(current, source) {
			return config.ErrConfigSourceChanged
		}
		if err = send(authFileSnapshot{data: prepared, exists: true}); err != nil {
			return err
		}
	}
	base.tag = gitConfigTag(prepared)
	if !bytes.Equal(source, prepared) {
		return installConfigMirror(filepath.Join(base.repo, gitConfigPath), source, prepared)
	}
	return nil
}
