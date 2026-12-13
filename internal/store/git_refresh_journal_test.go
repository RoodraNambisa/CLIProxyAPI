package store

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
)

const gitRefreshTestReceipt = `{"stage":"transport"}`

func newRefreshFixture(t testing.TB, dir string) *gitRefreshJournal {
	t.Helper()
	j, err := NewGitTokenStore(dir, "", "", "").RefreshJournalFor(nil)
	if err != nil {
		t.Fatal(err)
	}
	return j.(*gitRefreshJournal)
}

func newRefreshBare(t testing.TB) (string, *git.Repository) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "fixture.git")
	repo, err := git.PlainInit(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	return dir, repo
}

func requireRefreshClaim(t testing.TB, j *gitRefreshJournal, key string) {
	t.Helper()
	if ok, err := j.RefreshClaim(t.Context(), key); !ok || err != nil {
		t.Fatalf("claim failed: %v", err)
	}
}

func requireGitRefreshValue(t testing.TB, j *gitRefreshJournal, key, want string) {
	t.Helper()
	got, err := j.RefreshRead(t.Context(), key)
	if err != nil || string(got) != want || (got == nil) != (want == "") {
		t.Fatalf("unexpected journal entry (length %d): %v", len(got), err)
	}
}

func TestGitRefreshJournalConcurrentOwners(t *testing.T) {
	dir, _ := newRefreshBare(t)
	key := strings.Repeat("a", 64)
	owners := make(chan *gitRefreshJournal, 24)
	var group sync.WaitGroup
	for range cap(owners) {
		j := newRefreshFixture(t, dir)
		group.Go(func() {
			if claimed, err := j.RefreshClaim(t.Context(), key); err != nil {
				t.Error(err)
			} else if claimed {
				owners <- j
			}
		})
	}
	group.Wait()
	if len(owners) != 1 {
		t.Fatalf("owners=%d", len(owners))
	}
	owner := <-owners
	peer := newRefreshFixture(t, dir)
	if peer.RefreshRelease(t.Context(), key) == nil {
		t.Fatal("non-owner released claim")
	}
	requireGitRefreshValue(t, peer, key, codex.PendingRefreshReceipt)
	old, _ := owner.owners.Load(key)
	if err := owner.RefreshRelease(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	requireGitRefreshValue(t, peer, key, "")
	requireRefreshClaim(t, peer, key)
	for _, release := range []bool{false, true} {
		owner.owners.Store(key, old)
		var err error
		if release {
			err = owner.RefreshRelease(t.Context(), key)
		} else {
			err = owner.RefreshComplete(t.Context(), key, []byte(gitRefreshTestReceipt))
		}
		if err == nil {
			t.Fatal("accepted a stale owner")
		}
	}
	if err := peer.RefreshComplete(t.Context(), key, []byte(gitRefreshTestReceipt)); err != nil {
		t.Fatal(err)
	}
	restarted := newRefreshFixture(t, dir)
	if ok, err := restarted.RefreshClaim(t.Context(), key); ok || err != nil {
		t.Fatalf("replayed a completed claim: %v", err)
	}
	requireGitRefreshValue(t, restarted, key, gitRefreshTestReceipt)
	if peer.RefreshRelease(t.Context(), key) == nil {
		t.Fatal("completed receipt deleted")
	}
}

func TestGitRefreshJournalFileAliasesShareLock(t *testing.T) {
	work := filepath.Join(t.TempDir(), "work")
	if _, err := git.PlainInit(work, false); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(filepath.Join(work, ".git"), alias); err != nil {
		t.Skip("symlinks unavailable")
	}
	key := strings.Repeat("a", 64)
	j := newRefreshFixture(t, work)
	requireRefreshClaim(t, j, key)
	root, err := os.OpenRoot(filepath.Join(work, ".git", "cliproxy-refresh-v1"))
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	unlock, err := authfileguard.LockRootTarget(root, key[:2])
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Millisecond)
	defer cancel()
	peer := newRefreshFixture(t, alias)
	_, err = peer.RefreshRead(ctx, key)
	if errUnlock := unlock(); errUnlock != nil || err == nil || !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatalf("alias lock not respected: %v, %v", err, errUnlock)
	}
	requireGitRefreshValue(t, peer, key, codex.PendingRefreshReceipt)
}

func gitRefreshSealedFixture(t testing.TB, grant, next string) (string, []byte) {
	t.Helper()
	digest := sha256.Sum256([]byte(codex.ClientID + "\x00" + grant))
	key := hex.EncodeToString(digest[:])
	secret := sha256.Sum256([]byte("codex-refresh-receipt-v1\x00" + codex.ClientID + "\x00" + grant))
	block, err := aes.NewCipher(secret[:])
	if err != nil {
		t.Fatal(err)
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(codex.CodexTokenData{AccessToken: "private-access-" + next, RefreshToken: next, Expire: time.Now().Add(time.Hour).Format(time.RFC3339)})
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := json.Marshal(map[string][]byte{"sealed_v1": aead.Seal(nil, nil, raw, []byte(key))})
	if err != nil {
		t.Fatal(err)
	}
	return key, sealed
}

func TestGitRefreshJournalSealedChain(t *testing.T) {
	dir, repo := newRefreshBare(t)
	for n := range 2 {
		key, sealed := gitRefreshSealedFixture(t, fmt.Sprintf("fake-grant-%d", n), fmt.Sprintf("fake-grant-%d", n+1))
		j := newRefreshFixture(t, dir)
		requireRefreshClaim(t, j, key)
		if err := j.RefreshComplete(t.Context(), key, sealed); err != nil {
			t.Fatal(err)
		}
	}
	got, err := codex.ReadRefreshReceipt(t.Context(), newRefreshFixture(t, dir), "fake-grant-0")
	if err != nil || got.RefreshToken != "fake-grant-2" || got.AccessToken != "private-access-fake-grant-2" {
		t.Fatalf("receipt follow failed: %v", err)
	}
	iter, err := repo.Storer.IterEncodedObjects(plumbing.AnyObject)
	if err != nil {
		t.Fatal(err)
	}
	defer iter.Close()
	if err = iter.ForEach(func(o plumbing.EncodedObject) error {
		r, err := o.Reader()
		if err != nil {
			return err
		}
		defer r.Close()
		raw, err := io.ReadAll(r)
		if bytes.Contains(raw, []byte("private-access")) || bytes.Contains(raw, []byte("fake-grant")) {
			return errors.New("plaintext in git object")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestGitRefreshJournalReferenceIsolation(t *testing.T) {
	dir := setupGitRemoteRepository(t, t.TempDir(), "main", testBranchSpec{name: "main", contents: "fixture"})
	repo, err := git.PlainOpen(dir)
	if err != nil {
		t.Fatal(err)
	}
	before, err := repo.Head()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repo.CreateTag("fixture", before.Hash(), nil); err != nil {
		t.Fatal(err)
	}
	clone := func() *git.Repository {
		client, err := git.PlainClone(t.TempDir(), &git.CloneOptions{URL: dir})
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	existing := clone()
	j := newRefreshFixture(t, dir)
	// Exercise several buckets and repeated updates under the same ref.
	for i := range 16 {
		key := fmt.Sprintf("%02x%02x%060x", i%2, (i/2)%3, i)
		requireRefreshClaim(t, j, key)
		if err = j.RefreshComplete(t.Context(), key, []byte(gitRefreshTestReceipt)); err != nil {
			t.Fatal(err)
		}
	}
	refs, err := repo.References()
	if err != nil {
		t.Fatal(err)
	}
	var tips []plumbing.Hash
	if err = refs.ForEach(func(ref *plumbing.Reference) error {
		switch ref.Name().String() {
		case "HEAD":
			if ref.Target() != before.Name() {
				return errors.New("HEAD moved")
			}
		case "refs/heads/main", "refs/tags/fixture":
			if ref.Hash() != before.Hash() {
				return errors.New("user ref moved")
			}
		case gitRefreshNamespace + "00", gitRefreshNamespace + "01":
			tips = append(tips, ref.Hash())
		default:
			return fmt.Errorf("unexpected ref %s", ref.Name())
		}
		return nil
	}); err != nil || len(tips) != 2 {
		t.Fatal("unexpected ref set", len(tips), err)
	}
	for _, tip := range tips {
		for i := 0; i < 16; i++ {
			commit, err := repo.CommitObject(tip)
			if err != nil {
				t.Fatal(err)
			}
			if i == 15 {
				if len(commit.ParentHashes) != 0 {
					t.Fatal("journal history linked to auth history")
				}
			} else if len(commit.ParentHashes) != 1 {
				t.Fatal("missing parent")
			} else {
				tip = commit.ParentHashes[0]
			}
		}
	}
	if err = existing.FetchContext(t.Context(), &git.FetchOptions{}); err != nil && !errors.Is(err, git.NoErrAlreadyUpToDate) {
		t.Fatal(err)
	}
	for _, client := range []*git.Repository{existing, clone()} {
		for _, tip := range tips {
			if err := client.Storer.HasEncodedObject(tip); !errors.Is(err, plumbing.ErrObjectNotFound) {
				t.Fatalf("ordinary clone or fetch downloaded a journal tip: %v", err)
			}
		}
	}
	if _, errGit := exec.LookPath("git"); errGit == nil {
		// Exercise the default native fetch refspec as well. Disable the
		// local hardlink shortcut so this actually negotiates a pack.
		base := t.TempDir()
		if out, errClone := isolatedGitCommand(t.Context(), base, "clone", "--no-local", dir, "client").CombinedOutput(); errClone != nil {
			t.Fatalf("clone: %v %s", errClone, out)
		}
		clientDir := filepath.Join(base, "client")
		if out, errFetch := isolatedGitCommand(t.Context(), clientDir, "fetch", "origin").CombinedOutput(); errFetch != nil {
			t.Fatalf("fetch: %v %s", errFetch, out)
		}
		for _, tip := range tips {
			if errExists := isolatedGitCommand(t.Context(), clientDir, "cat-file", "-e", tip.String()).Run(); errExists == nil {
				t.Fatal("native fetch obtained notes history")
			}
		}
		for _, args := range [][]string{{"fsck", "--strict", "--no-dangling"}, {"pack-refs", "--all"}, {"repack", "-ad"}} {
			if output, errGit := isolatedGitCommand(t.Context(), dir, args...).CombinedOutput(); errGit != nil {
				t.Fatalf("fixture %s failed: %v %s", args[0], errGit, output)
			}
		}
		key := strings.Repeat("0", 64)
		requireGitRefreshValue(t, newRefreshFixture(t, dir), key, gitRefreshTestReceipt)
		requireRefreshClaim(t, j, strings.Repeat("0", 63)+"1")
		requireGitRefreshValue(t, j, key, gitRefreshTestReceipt)
	}
}

func TestGitRefreshJournalFileFaults(t *testing.T) {
	for _, mode := range []string{"rewind", "delete", "bad-ref", "bad-object", "foreign-lock", "bad-checkpoint", "cancel", "invalid-key"} {
		t.Run(mode, func(t *testing.T) {
			dir, repo := newRefreshBare(t)
			j := newRefreshFixture(t, dir)
			key := strings.Repeat("a", 64)
			requireRefreshClaim(t, j, key)
			name := plumbing.ReferenceName(gitRefreshNamespace + "aa")
			old, err := repo.Reference(name, false)
			if err != nil {
				t.Fatal(err)
			}
			if err = j.RefreshComplete(t.Context(), key, []byte(gitRefreshTestReceipt)); err != nil {
				t.Fatal(err)
			}
			refPath := filepath.Join(dir, filepath.FromSlash(name.String()))
			ctx := t.Context()
			switch mode {
			case "rewind":
				err = repo.Storer.SetReference(old)
			case "delete":
				err = repo.Storer.RemoveReference(name)
			case "bad-ref":
				err = os.WriteFile(refPath, []byte("invalid"), 0600)
			case "bad-object":
				head, e := repo.Reference(name, false)
				if e != nil {
					t.Fatal(e)
				}
				id := head.Hash().String()
				path := filepath.Join(dir, "objects", id[:2], id[2:])
				if e = os.Remove(path); e != nil {
					t.Fatal(e)
				}
				err = os.WriteFile(path, []byte("damaged"), 0600)
			case "foreign-lock":
				err = os.WriteFile(refPath+".lock", []byte("fixture"), 0600)
				key = key[:63] + "b"
			case "bad-checkpoint":
				err = os.WriteFile(filepath.Join(dir, "cliproxy-refresh-v1", "tip-aa"), []byte("bad"), 0600)
			case "cancel":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			case "invalid-key":
				key = "../other"
			}
			if err != nil {
				t.Fatal(err)
			}
			restarted := newRefreshFixture(t, dir)
			if ok, errClaim := restarted.RefreshClaim(ctx, key); ok || errClaim == nil || strings.Contains(errClaim.Error(), dir) {
				t.Fatal("unsafe grant", errClaim)
			}
			if mode == "foreign-lock" {
				data, e := os.ReadFile(refPath + ".lock")
				if e != nil || string(data) != "fixture" {
					t.Fatal("clobbered foreign lock", e)
				}
				return
			}
			if got, errRead := restarted.RefreshRead(ctx, key); got != nil || errRead == nil || strings.Contains(errRead.Error(), dir) {
				t.Fatal("unsafe read", errRead)
			}
		})
	}
}

func TestGitRefreshJournalRejectsPlaintext(t *testing.T) {
	dir, _ := newRefreshBare(t)
	j := newRefreshFixture(t, dir)
	for n, invalid := range []string{"", `{"access_token":"private-access-marker"}`, `{"stage":"private-access-marker"}`, `{"rejected":"invalid_grant","other":"private-access-marker"}`, `{"sealed_v1":"c2hvcnQ="}`} {
		key := fmt.Sprintf("%064x", n)
		requireRefreshClaim(t, j, key)
		if err := j.RefreshComplete(t.Context(), key, []byte(invalid)); err == nil || strings.Contains(err.Error(), "private-access") {
			t.Fatal("unsafe receipt accepted or exposed")
		}
		if err := j.RefreshRelease(t.Context(), key); err == nil {
			t.Fatal("released after invalid receipt")
		}
		requireGitRefreshValue(t, j, key, codex.PendingRefreshReceipt)
	}
}

// A separate process exits immediately after the durable boundary. No
// deferred cleanup or shared in-memory state participates in recovery.
func TestGitRefreshJournalCrash(t *testing.T) {
	const childFlag = "CPA_TEST_GIT_REFRESH_EXIT"
	if mode := os.Getenv(childFlag); mode == "pending" || mode == "done" {
		dir, err := os.Getwd()
		if err != nil || filepath.Base(dir) != "fixture.git" || !strings.Contains(dir, "TestGitRefreshJournalCrash") {
			t.Fatal("invalid crash fixture")
		}
		j := newRefreshFixture(t, dir)
		key := strings.Repeat("f", 64)
		requireRefreshClaim(t, j, key)
		if mode == "done" {
			if err := j.RefreshComplete(t.Context(), key, []byte(gitRefreshTestReceipt)); err != nil {
				t.Fatal(err)
			}
		}
		os.Exit(42)
	}
	for _, mode := range []string{"pending", "done"} {
		t.Run(mode, func(t *testing.T) {
			dir, _ := newRefreshBare(t)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestGitRefreshJournalCrash$")
			cmd.Dir = dir
			cmd.Env = []string{childFlag + "=" + mode, "HOME=" + dir, "TMPDIR=" + os.TempDir(), "GOMAXPROCS=3", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull, "SYSTEMROOT=" + os.Getenv("SYSTEMROOT")}
			out, err := cmd.CombinedOutput()
			var exited *exec.ExitError
			if !errors.As(err, &exited) || exited.ExitCode() != 42 {
				t.Fatalf("child failed: %v %s", err, out)
			}
			j := newRefreshFixture(t, dir)
			key := strings.Repeat("f", 64)
			if claimed, err := j.RefreshClaim(t.Context(), key); claimed || err != nil {
				t.Fatal("claim replay after exit", err)
			}
			want := codex.PendingRefreshReceipt
			if mode == "done" {
				want = gitRefreshTestReceipt
			}
			requireGitRefreshValue(t, j, key, want)
		})
	}
}

func TestGitRefreshJournalUnsupportedLocalFormats(t *testing.T) {
	for _, setting := range []string{"objectformat = sha256", "refstorage = reftable"} {
		t.Run(setting, func(t *testing.T) {
			dir, repo := newRefreshBare(t)
			if err := os.WriteFile(filepath.Join(dir, "config"), []byte("[core]\n\tbare = true\n\trepositoryformatversion = 1\n[extensions]\n\t"+setting+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
			j := newRefreshFixture(t, dir)
			if claimed, err := j.RefreshClaim(t.Context(), strings.Repeat("a", 64)); claimed || err == nil {
				t.Fatal("unsupported repository was changed")
			}
			if _, err := repo.Reference(plumbing.ReferenceName(gitRefreshNamespace+"aa"), false); !errors.Is(err, plumbing.ErrReferenceNotFound) {
				t.Fatal("unexpected ref", err)
			}
		})
	}
}

func TestGitRefreshJournalOutcomes(t *testing.T) {
	dir, _ := newRefreshBare(t)
	for _, tc := range []struct {
		grant, receipt, stage string
	}{
		{"synthetic-denied", `{"rejected":"invalid_grant","http_status":400}`, "response-status"},
		{"synthetic-lost", `{"stage":"response-read"}`, "response-read"},
		{"synthetic-cancelled", gitRefreshTestReceipt, "pending"},
	} {
		t.Run(tc.grant, func(t *testing.T) {
			digest := sha256.Sum256([]byte(codex.ClientID + "\x00" + tc.grant))
			key := hex.EncodeToString(digest[:])
			j := newRefreshFixture(t, dir)
			requireRefreshClaim(t, j, key)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.stage == "pending" {
				cancel()
			}
			err := j.RefreshComplete(ctx, key, []byte(tc.receipt))
			if (err != nil) != (tc.stage == "pending") {
				t.Fatal("unexpected completion", err)
			}
			if j.RefreshRelease(t.Context(), key) == nil {
				t.Fatal("completion allowed a subsequent release")
			}
			reopened := newRefreshFixture(t, dir)
			if claimed, err := reopened.RefreshClaim(t.Context(), key); err != nil || claimed {
				t.Fatal("replayed grant", err)
			}
			data, err := codex.ReadRefreshReceipt(t.Context(), reopened, tc.grant)
			if data != nil || codex.RefreshFailureStage(err) != tc.stage {
				t.Fatal("lost failure stage", err)
			}
			var rejected *codex.RefreshRejectedError
			if tc.stage == "response-status" {
				if !errors.As(err, &rejected) || rejected.Code != "invalid_grant" || rejected.RejectionStatus() != 400 {
					t.Fatal("invalid rejection", err)
				}
			} else if !codex.RefreshOutcomeUnknown(err) {
				t.Fatal("lost unknown outcome", err)
			}
		})
	}
}

// A loose object with the right name may have been left damaged on disk.
// Reusing it must never publish an unreadable receipt over a valid claim.
func TestGitRefreshJournalExistingCorruptObject(t *testing.T) {
	dir, repo := newRefreshBare(t)
	key := strings.Repeat("a", 64)
	j := newRefreshFixture(t, dir)
	requireRefreshClaim(t, j, key)
	ref := plumbing.ReferenceName(gitRefreshNamespace + "aa")
	before, err := repo.Reference(ref, false)
	if err != nil {
		t.Fatal(err)
	}
	raw := &plumbing.MemoryObject{}
	raw.SetType(plumbing.BlobObject)
	if _, err = raw.Write([]byte(gitRefreshTestReceipt)); err != nil {
		t.Fatal(err)
	}
	hash := raw.Hash().String()
	path := filepath.Join(dir, "objects", hash[:2], hash[2:])
	if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, []byte("invalid loose object"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = j.RefreshComplete(t.Context(), key, []byte(gitRefreshTestReceipt)); err == nil {
		t.Fatal("confirmed damaged receipt")
	}
	after, err := repo.Reference(ref, false)
	if err != nil || after.Hash() != before.Hash() {
		t.Fatalf("pending claim replaced: %v, %v", after, err)
	}
	requireGitRefreshValue(t, newRefreshFixture(t, dir), key, codex.PendingRefreshReceipt)
}
