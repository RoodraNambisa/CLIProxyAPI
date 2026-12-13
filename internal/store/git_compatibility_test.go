package store

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/go-git/go-billy/v6/osfs"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/transport"
	"github.com/go-git/go-git/v6/storage/filesystem"
)

func TestGitRefreshJournalStableCacheIdentity(t *testing.T) {
	for _, tc := range []struct{ raw, canonical string }{
		{"https://fixture.invalid:443/team/a%20b.git", "https://fixture.invalid/team/a b.git"},
		{"http://fixture.invalid:80/old", "http://fixture.invalid/old"},
		{"ssh://git@fixture.invalid:22/dir/repo", "ssh://git@fixture.invalid/dir/repo"},
		{"git@fixture.invalid:dir/repo", "ssh://git@fixture.invalid\x00dir/repo"},
		{"https://example:fake-password@fixture.invalid/team/a.git", "https://example@fixture.invalid/team/a.git"},
		{"https://fixture.invalid:8443/team/a.git", "https://fixture.invalid:8443/team/a.git"},
	} {
		ep, err := transport.ParseURL(tc.raw)
		if err != nil || gitRemoteDigest(ep) != sha256.Sum256([]byte(tc.canonical)) {
			t.Fatal("journal cache identity changed", tc.canonical)
		}
	}
	for _, pair := range [][2]string{
		{"https://fixture.invalid/a%3Fb", "https://fixture.invalid/a?b"},
		{"https://fixture.invalid/a%2Fb", "https://fixture.invalid/a/b"},
		{"git@fixture.invalid:dir/repo", "ssh://git@fixture.invalid/dir/repo"},
	} {
		a, errA := transport.ParseURL(pair[0])
		b, errB := transport.ParseURL(pair[1])
		if errA != nil || errB != nil || gitRemoteDigest(a) == gitRemoteDigest(b) {
			t.Fatal("repository identities were conflated", pair)
		}
	}
}

func TestGitRefreshJournalEscapedPathKeepsHistoryPin(t *testing.T) {
	remote, repo := newRefreshBare(t)
	fixture := newGitRefreshTransport(t, remote)
	fixture.repos["/0/fixture with space.git"] = remote
	mirror := t.TempDir()
	j := fixture.newWireJournal(t, mirror, 0)
	j.store.remote = gitRefreshFixtureScheme + "://fixture.invalid/0/fixture%20with%20space.git"
	key := strings.Repeat("d", 64)
	requireRefreshClaim(t, j, key)
	ref, err := repo.Reference(plumbing.ReferenceName(gitRefreshNamespace+"dd"), false)
	if err != nil {
		t.Fatal(err)
	}
	if err = j.RefreshComplete(t.Context(), key, []byte(gitRefreshTestReceipt)); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte(gitRefreshFixtureScheme + "://fixture.invalid/0/fixture with space.git"))
	pin := filepath.Join(mirror, ".git", "cliproxy-refresh-v1", hex.EncodeToString(digest[:]), "tip-dd")
	if info, errStat := os.Stat(pin); errStat != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
		t.Fatal("private pin missing", errStat)
	}
	if err = repo.Storer.SetReference(ref); err != nil {
		t.Fatal(err)
	}
	reopened := fixture.newWireJournal(t, mirror, 0)
	reopened.store.remote = j.store.remote
	if _, err = reopened.RefreshRead(t.Context(), key); err == nil {
		t.Fatal("remote rollback was accepted")
	}
}

func TestGitBranchLegacyEndingsAndSharedMode(t *testing.T) {
	for _, ending := range []string{"\n", "\r\n", ""} {
		t.Run(map[string]string{"\n": "lf", "\r\n": "crlf", "": "no-lf"}[ending], func(t *testing.T) {
			root := t.TempDir()
			remote := setupGitRemoteRepository(t, root, "main", testBranchSpec{name: "main", contents: "fixture"})
			repo, err := git.PlainOpen(remote)
			if err != nil {
				t.Fatal(err)
			}
			head, err := repo.Head()
			if err != nil {
				t.Fatal(err)
			}
			ref := filepath.Join(remote, "refs", "heads", "main")
			if err = os.WriteFile(ref, []byte(head.Hash().String()+ending), 0600); err != nil {
				t.Fatal(err)
			}
			if err = os.Chmod(ref, 0664); err != nil {
				t.Fatal(err)
			}
			s := openConfigTestMirror(t, remote, filepath.Join(root, "client"), "main")
			content := []byte("port: 6077\n---\narchive: preserved\n")
			if err = publishConfigTestBytes(t, s, content); err != nil {
				t.Fatal(err)
			}
			assertRemoteBranchFileContents(t, remote, "main", gitConfigPath, string(content))
			if info, errStat := os.Stat(ref); errStat != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0664 {
				t.Fatal("branch mode changed", errStat)
			}
			j := newRefreshFixture(t, remote)
			key := strings.Repeat("e", 64)
			requireRefreshClaim(t, j, key)
			path := filepath.Join(remote, gitRefreshNamespace+"ee")
			if info, errStat := os.Stat(path); errStat != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
				t.Fatal("private note permissions changed", errStat)
			}
			raw, errRead := os.ReadFile(path)
			if errRead != nil {
				t.Fatal(errRead)
			}
			if err = os.WriteFile(path, raw[:40], 0600); err != nil {
				t.Fatal(err)
			}
			if _, err = j.RefreshRead(t.Context(), key); err == nil {
				t.Fatal("truncated private ref accepted")
			}
		})
	}
}

func TestGitRefreshObjectSyncBeforeReadOnly(t *testing.T) {
	dir, _ := newRefreshBare(t)
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			t.Error(errClose)
		}
	}()
	rooted, err := osfs.FromRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	db := filesystem.NewStorage(gitRefreshSyncFS{rooted}, nil)
	defer func() {
		if errClose := db.Close(); errClose != nil {
			t.Error(errClose)
		}
	}()
	obj := &plumbing.MemoryObject{}
	obj.SetType(plumbing.BlobObject)
	if _, err = obj.Write([]byte("fixture")); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		id, errWrite := db.SetEncodedObject(obj)
		if errWrite != nil || id != obj.Hash() {
			t.Fatal("temporary object sync failed", errWrite)
		}
		name := id.String()
		f, errOpen := root.Open(filepath.Join("objects", name[:2], name[2:]))
		if errOpen != nil {
			t.Fatal(errOpen)
		}
		errVerify := verifyGitRefreshFile(f, id)
		if errClose := f.Close(); errClose != nil || errVerify != nil {
			t.Fatal("stored object verification failed", errVerify, errClose)
		}
	}
}

func TestGitSharedBranchCreationKeepsNotesPrivate(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX file modes")
	}
	for _, tc := range []struct {
		setting string
		want    os.FileMode
	}{{"group", 0660}, {"all", 0664}, {"0640", 0640}} {
		t.Run(tc.setting, func(t *testing.T) {
			remote, repo := newRefreshBare(t)
			cfg, err := repo.Config()
			if err != nil {
				t.Fatal(err)
			}
			cfg.Raw.Section("core").SetOption("sharedrepository", tc.setting)
			if err = repo.SetConfig(cfg); err != nil {
				t.Fatal(err)
			}
			openConfigTestMirror(t, remote, filepath.Join(t.TempDir(), "work"), "team/main")
			info, err := os.Stat(filepath.Join(remote, "refs", "heads", "team", "main"))
			if err != nil || info.Mode().Perm() != tc.want {
				t.Fatal("new branch ignored shared repository mode", info, err)
			}
			j := newRefreshFixture(t, remote)
			requireRefreshClaim(t, j, strings.Repeat("c", 64))
			info, err = os.Stat(filepath.Join(remote, gitRefreshNamespace+"cc"))
			if err != nil || info.Mode().Perm() != 0600 {
				t.Fatal("receipt inherited branch sharing", info, err)
			}
		})
	}
}
