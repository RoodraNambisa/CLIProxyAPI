package store

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/go-git/go-git/v6"
	gitconfig "github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func openConfigTestMirror(t *testing.T, remote, workspace, branch string) *GitTokenStore {
	t.Helper()
	s := NewGitTokenStore(remote, "", "", branch)
	s.SetBaseDir(filepath.Join(workspace, "auths"))
	if err := s.EnsureRepository(); err != nil {
		t.Fatal(err)
	}
	return s
}

func publishConfigTestBytes(t *testing.T, s *GitTokenStore, data []byte) error {
	t.Helper()
	if err := os.WriteFile(s.ConfigPath(), data, 0600); err != nil {
		t.Fatal(err)
	}
	return s.PersistConfig(config.WithConfigSourceETag(t.Context(), config.SourceETag(data)))
}

func TestGitConfigRecoveryAfterLostAcknowledgement(t *testing.T) {
	for _, mode := range []string{"same", "newer", "revert", "hashed", "reopen", "not-sent", "peer", "second-timeout"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			remote := setupGitRemoteRepository(t, root, "main", testBranchSpec{name: "main", contents: "initial"})
			work := filepath.Join(root, "work")
			s := openConfigTestMirror(t, remote, work, "main")
			old := []byte("request-retry: 1\n---\narchive: original\n")
			if err := publishConfigTestBytes(t, s, old); err != nil {
				t.Fatal(err)
			}
			second := []byte("request-retry: 2\n---\narchive: second\n")
			if mode == "hashed" {
				second = []byte("remote-management:\n  secret-key: fixture-private\n---\narchive: second\n")
			}
			lost := errors.New("response unavailable")
			pushes := 0
			s.pushRepoContext = func(ctx context.Context, repo *git.Repository, opts *git.PushOptions) error {
				pushes++
				if mode != "not-sent" {
					if err := repo.PushContext(ctx, opts); err != nil {
						return err
					}
				}
				return lost
			}
			if err := publishConfigTestBytes(t, s, second); !errors.Is(err, lost) {
				t.Fatal("missing confirmation accepted", err)
			}
			path := filepath.Join(work, ".git", gitConfigCheckpointName)
			checkpoint, err := os.ReadFile(path)
			if err != nil || bytes.Contains(checkpoint, []byte("fixture-private")) || bytes.Contains(checkpoint, []byte(remote)) || bytes.Contains(checkpoint, []byte("archive")) {
				t.Fatal("checkpoint contained private data", err)
			}
			if info, errStat := os.Stat(path); errStat != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
				t.Fatal("checkpoint permissions", errStat)
			}
			next := second
			switch mode {
			case "newer", "second-timeout":
				next = []byte("request-retry: 3\n---\narchive: latest\n")
			case "revert":
				next = old
			case "reopen", "not-sent":
				s = openConfigTestMirror(t, remote, work, "main")
			case "peer":
				p := openConfigTestMirror(t, remote, filepath.Join(root, "peer"), "main")
				unrelated := []byte("request-retry: 2\n---\narchive: peer\n")
				if err = publishConfigTestBytes(t, p, unrelated); err != nil {
					t.Fatal(err)
				}
				if err = s.PersistConfig(t.Context()); !errors.Is(err, errRemoteConfigChanged) {
					t.Fatal("peer edit not protected", err)
				}
				assertRemoteBranchFileContents(t, remote, "main", gitConfigPath, string(unrelated))
				if err = os.WriteFile(s.ConfigPath(), old, 0600); err != nil {
					t.Fatal(err)
				}
				reopened := NewGitTokenStore(remote, "", "", "main")
				reopened.SetBaseDir(s.AuthDir())
				if err = reopened.EnsureRepository(); !errors.Is(err, errRemoteConfigChanged) {
					t.Fatal("local rollback was replaced by an unrelated edit", err)
				}
				requireMirrorBytes(t, s.ConfigPath(), old)
				if err = os.WriteFile(s.ConfigPath(), unrelated, 0600); err != nil {
					t.Fatal(err)
				}
				if err = reopened.EnsureRepository(); err != nil {
					t.Fatal("manual reconciliation did not settle the conflict", err)
				}
				requireMirrorBytes(t, s.ConfigPath(), unrelated)
				return
			}
			if mode == "second-timeout" {
				if err = publishConfigTestBytes(t, s, next); !errors.Is(err, lost) {
					t.Fatal("second missing confirmation", err)
				}
			}
			s.pushRepoContext = nil
			if err = publishConfigTestBytes(t, s, next); err != nil {
				t.Fatal("recovery failed", err)
			}
			if mode == "hashed" {
				next, err = os.ReadFile(s.ConfigPath())
				if err != nil || bytes.Contains(next, []byte("fixture-private")) || !bytes.HasSuffix(next, []byte("---\narchive: second\n")) {
					t.Fatal("normalized stream was not recovered")
				}
			}
			assertRemoteBranchFileContents(t, remote, "main", gitConfigPath, string(next))
			requireMirrorBytes(t, s.ConfigPath(), next)
			if pushes != 1 && mode != "second-timeout" {
				t.Fatal("duplicate push")
			}
		})
	}
}

func TestGitConfigRestartAfterCredentialOnlyPublication(t *testing.T) {
	for _, mode := range []string{"pinned", "default", "dirty", "peer-only", "sdk-list"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			remote := setupGitRemoteRepository(t, root, "main", testBranchSpec{name: "main", contents: "initial"})
			work := filepath.Join(root, "work")
			branch := "main"
			if mode == "default" {
				branch = ""
			}
			peer := openConfigTestMirror(t, remote, filepath.Join(root, "other"), branch)
			old := []byte("request-retry: 1\n---\narchive: old\n")
			if err := publishConfigTestBytes(t, peer, old); err != nil {
				t.Fatal(err)
			}
			s := NewGitTokenStore(remote, "", "", branch)
			s.SetBaseDir(filepath.Join(work, "auths"))
			if mode == "sdk-list" {
				if _, err := s.List(t.Context()); err != nil {
					t.Fatal(err)
				}
			} else if err := s.EnsureRepository(); err != nil {
				t.Fatal(err)
			}
			newer := []byte("request-retry: 2\n---\narchive: peer\n")
			if err := publishConfigTestBytes(t, peer, newer); err != nil {
				t.Fatal(err)
			}
			if mode == "peer-only" {
				reopened := openConfigTestMirror(t, remote, work, branch)
				requireMirrorBytes(t, reopened.ConfigPath(), newer)
				return
			}
			if _, err := s.Save(t.Context(), &cliproxyauth.Auth{ID: "test.json", FileName: "test.json", Provider: "codex", Metadata: map[string]any{"type": "codex", "access_token": "synthetic"}}); err != nil {
				t.Fatal(err)
			}
			requireMirrorBytes(t, s.ConfigPath(), old)
			if err := s.PersistConfig(t.Context()); !errors.Is(err, errRemoteConfigChanged) {
				t.Fatal("old baseline was lost", err)
			}
			if mode == "dirty" {
				local := []byte("request-retry: 4\n---\narchive: local\n")
				if err := os.WriteFile(s.ConfigPath(), local, 0600); err != nil {
					t.Fatal(err)
				}
				reopened := NewGitTokenStore(remote, "", "", branch)
				reopened.SetBaseDir(s.AuthDir())
				if err := reopened.EnsureRepository(); !errors.Is(err, errRemoteConfigChanged) {
					t.Fatal("dirty mirror accepted", err)
				}
				requireMirrorBytes(t, s.ConfigPath(), local)
				assertRemoteBranchFileContents(t, remote, "main", gitConfigPath, string(newer))
				return
			}
			reopened := openConfigTestMirror(t, remote, work, branch)
			requireMirrorBytes(t, reopened.ConfigPath(), newer)
			next := bytes.Replace(newer, []byte("retry: 2"), []byte("retry: 3"), 1)
			if err := publishConfigTestBytes(t, reopened, next); err != nil {
				t.Fatal(err)
			}
			assertRemoteBranchFileContents(t, remote, "main", gitConfigPath, string(next))
		})
	}
}

func TestGitConfigRejectsDifferentRemoteBeforeIO(t *testing.T) {
	root := t.TempDir()
	remote := setupGitRemoteRepository(t, root, "main", testBranchSpec{name: "main", contents: "fixture"})
	work := filepath.Join(root, "work")
	s := openConfigTestMirror(t, remote, work, "")
	original := []byte("request-retry: 1\n")
	if err := publishConfigTestBytes(t, s, original); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); w.WriteHeader(503) }))
	defer server.Close()
	other := NewGitTokenStore(server.URL, "fixture", "placeholder", "")
	other.SetBaseDir(s.AuthDir())
	if err := other.EnsureRepository(); !errors.Is(err, errGitOriginChanged) {
		t.Fatal("wrong origin accepted", err)
	}
	if _, err := other.RefreshJournalFor(nil); err == nil {
		t.Fatal("different remote accepted for the receipt journal")
	}
	if err := other.PersistConfig(t.Context()); !errors.Is(err, errGitOriginChanged) {
		t.Fatal("wrong publish accepted", err)
	}
	repo, err := git.PlainOpen(work)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := repo.Config()
	if err != nil {
		t.Fatal(err)
	}
	cfg.Remotes["origin"].URLs = []string{remote, server.URL}
	if err = repo.SetConfig(cfg); err != nil {
		t.Fatal(err)
	}
	if err = publishConfigTestBytes(t, s, []byte("port: 9191\n")); !errors.Is(err, errGitOriginChanged) {
		t.Fatal("push override accepted", err)
	}
	if calls.Load() != 0 {
		t.Fatal("contacted a different remote")
	}
	assertRemoteBranchFileContents(t, remote, "main", gitConfigPath, string(original))
}

func TestGitConfigInvalidCheckpointIsNotAColdCache(t *testing.T) {
	root := t.TempDir()
	remote := setupGitRemoteRepository(t, root, "main", testBranchSpec{name: "main", contents: "fixture"})
	work := filepath.Join(root, "work")
	s := openConfigTestMirror(t, remote, work, "main")
	path := filepath.Join(work, ".git", gitConfigCheckpointName)
	if err := os.WriteFile(path, []byte(strings.Repeat("x", 100)), 0600); err != nil {
		t.Fatal(err)
	}
	if err := publishConfigTestBytes(t, s, []byte("port: 8589\n")); !errors.Is(err, errGitConfigCheckpoint) {
		t.Fatal("invalid state silently replaced", err)
	}
	assertRemoteBranchFileMissing(t, remote, "main", gitConfigPath)
}

func TestGitConfigRevertInvalidatesLateLease(t *testing.T) {
	root := t.TempDir()
	remote := setupGitRemoteRepository(t, root, "main", testBranchSpec{name: "main", contents: "fixture"})
	s := openConfigTestMirror(t, remote, filepath.Join(root, "work"), "main")
	base := []byte("port: 1234\n---\narchive: original\n")
	if err := publishConfigTestBytes(t, s, base); err != nil {
		t.Fatal(err)
	}
	var late func() error
	lost := errors.New("lost acknowledgement")
	s.pushRepoContext = func(ctx context.Context, repo *git.Repository, opts *git.PushOptions) error {
		head, err := repo.Head()
		if err != nil {
			return err
		}
		if err = repo.Storer.SetReference(plumbing.NewHashReference(plumbing.NewBranchReferenceName("delayed"), head.Hash())); err != nil {
			return err
		}
		opts.RefSpecs = []gitconfig.RefSpec{"refs/heads/delayed:refs/heads/main"}
		late = func() error { return repo.PushContext(ctx, opts) }
		return lost
	}
	if err := publishConfigTestBytes(t, s, []byte("port: 4321\n")); !errors.Is(err, lost) || late == nil {
		t.Fatal("missing delayed update", err)
	}
	s.pushRepoContext = nil
	if err := publishConfigTestBytes(t, s, base); err != nil {
		t.Fatal("revert failed", err)
	}
	if err := late(); err == nil {
		t.Fatal("delayed request still owned the old lease")
	}
	assertRemoteBranchFileContents(t, remote, "main", gitConfigPath, string(base))
	s.pushRepoContext = func(context.Context, *git.Repository, *git.PushOptions) error {
		t.Fatal("repeated an already confirmed revert")
		return nil
	}
	if err := s.PersistConfig(t.Context()); err != nil {
		t.Fatal(err)
	}
}
