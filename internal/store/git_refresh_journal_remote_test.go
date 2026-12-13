package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/client"
	"github.com/go-git/go-git/v6/plumbing/transport"
	"github.com/go-git/go-git/v6/storage"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
)

// Exercise the wire protocol against real upload-pack and receive-pack over
// local pipes. The only allowed destinations are the synthetic bare repos.
type gitRefreshFixtureTransport struct {
	legacy      bool
	repos       map[string]string
	beforePush  func(context.Context, *transport.PushRequest) error
	afterPush   func() error
	beforeFetch func(*transport.FetchRequest)
	offline     atomic.Bool
	dropPush    bool
}

const gitRefreshFixtureScheme = "cliproxyjournalfixture"

func newGitRefreshTransport(t testing.TB, dirs ...string) *gitRefreshFixtureTransport {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("native Git not installed")
	}
	f := &gitRefreshFixtureTransport{repos: map[string]string{}}
	for i, dir := range dirs {
		f.repos[fmt.Sprintf("/%d/fixture.git", i)] = dir
	}
	return f
}

func (f *gitRefreshFixtureTransport) newWireJournal(t testing.TB, mirror string, repo int) *gitRefreshJournal {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(mirror, ".git"), 0700); err != nil {
		t.Fatal(err)
	}
	j := newRefreshFixture(t, fmt.Sprintf("%s://fixture.invalid/%d/fixture.git", gitRefreshFixtureScheme, repo))
	j.options = []client.Option{client.WithTransport(gitRefreshFixtureScheme, f)}
	j.store.SetBaseDir(filepath.Join(mirror, "auths"))
	return j
}

type gitRefreshTestCommand struct {
	*exec.Cmd
	input  io.WriteCloser
	output io.ReadCloser
}

func isolatedGitCommand(ctx context.Context, dir string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "TMPDIR=" + os.TempDir(), "GIT_CONFIG_GLOBAL=" + os.DevNull, "GIT_CONFIG_NOSYSTEM=1", "GIT_TERMINAL_PROMPT=0", "SYSTEMROOT=" + os.Getenv("SYSTEMROOT")}
	return cmd
}

func (f *gitRefreshFixtureTransport) Handshake(ctx context.Context, req *transport.Request) (transport.Session, error) {
	if f.offline.Load() {
		return nil, errors.New("synthetic-sensitive-remote-url")
	}
	dir, ok := f.repos[req.URL.Path]
	if !ok || req.URL.Host != "fixture.invalid" || (req.Command != transport.UploadPackService && req.Command != transport.ReceivePackService) {
		return nil, errors.New("unexpected Git endpoint")
	}
	cmd := isolatedGitCommand(ctx, dir, transport.ServiceName(req.Command), ".")
	if !f.legacy && req.Command == transport.UploadPackService {
		cmd.Env = append(cmd.Env, "GIT_PROTOCOL="+transport.GitProtocolEnv(req.Protocol))
	}
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		_ = in.Close()
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		_ = in.Close()
		_ = out.Close()
		return nil, err
	}
	conn := &gitRefreshTestCommand{Cmd: cmd, input: in, output: out}
	session, err := transport.NewStreamSession(conn, req.Command)
	if err != nil {
		return nil, err
	}
	return &gitRefreshFixtureSession{session, f}, nil
}
func (c *gitRefreshTestCommand) Reader() io.Reader      { return c.output }
func (c *gitRefreshTestCommand) Writer() io.WriteCloser { return c.input }
func (c *gitRefreshTestCommand) Close() error {
	// Finish an advertisement-only connection without sending a request.
	_, _ = io.WriteString(c.input, "0000")
	_ = c.input.Close()
	return c.Wait()
}

type gitRefreshFixtureSession struct {
	transport.Session
	fixture *gitRefreshFixtureTransport
}

func (c *gitRefreshFixtureSession) Push(ctx context.Context, db storage.Storer, r *transport.PushRequest) error {
	if len(r.Commands) != 1 || r.Commands[0].New.IsZero() || !strings.HasPrefix(r.Commands[0].Name.String(), gitRefreshNamespace) {
		return errors.New("unexpected ref mutation")
	}
	if h := c.fixture.beforePush; h != nil {
		if err := h(ctx, r); err != nil {
			return err
		}
	}
	if c.fixture.dropPush {
		return nil
	}
	if err := c.Session.Push(ctx, db, r); err != nil {
		return err
	}
	if h := c.fixture.afterPush; h != nil {
		return h()
	}
	return nil
}
func (c *gitRefreshFixtureSession) Fetch(ctx context.Context, db storage.Storer, r *transport.FetchRequest) error {
	if h := c.fixture.beforeFetch; h != nil {
		h(r)
	}
	return c.Session.Fetch(ctx, db, r)
}

func TestGitRefreshJournalWireIncremental(t *testing.T) {
	a, repo := newRefreshBare(t)
	b, _ := newRefreshBare(t)
	f := newGitRefreshTransport(t, a, b)
	mirror := t.TempDir()
	j := f.newWireJournal(t, mirror, 0)
	other := f.newWireJournal(t, mirror, 1)
	key := strings.Repeat("a", 64)
	requireRefreshClaim(t, j, key)
	requireGitRefreshValue(t, other, key, "")
	requireRefreshClaim(t, other, key)
	requireGitRefreshValue(t, j, key, codex.PendingRefreshReceipt)
	peerDir := t.TempDir()
	peer := f.newWireJournal(t, peerDir, 0)
	cold, warm := 0, 0
	f.beforeFetch = func(r *transport.FetchRequest) {
		if len(r.Wants) != 1 || r.IncludeTags {
			t.Error("broad fetch")
		}
		if r.Depth == 1 && len(r.Haves) == 0 {
			cold++
		} else if len(r.Haves) == 1 {
			warm++
		} else {
			t.Error("unbounded history request")
		}
	}
	requireGitRefreshValue(t, peer, key, codex.PendingRefreshReceipt)
	if err := j.RefreshComplete(t.Context(), key, []byte(gitRefreshTestReceipt)); err != nil {
		t.Fatal(err)
	}
	requireGitRefreshValue(t, f.newWireJournal(t, peerDir, 0), key, gitRefreshTestReceipt)
	requireGitRefreshValue(t, peer, key, gitRefreshTestReceipt)
	if cold != 1 || warm != 1 {
		t.Fatalf("cold=%d warm=%d", cold, warm)
	}
	if ref, err := repo.Reference(plumbing.ReferenceName(gitRefreshNamespace+"aa"), false); err != nil || ref.Hash().IsZero() {
		t.Fatal("no remote tip", err)
	}
	f.offline.Store(true)
	if claimed, err := j.RefreshClaim(t.Context(), key); err == nil || claimed || strings.Contains(err.Error(), "sensitive") {
		t.Fatal("offline claim", err)
	}
	if raw, err := peer.RefreshRead(t.Context(), key); err == nil || raw != nil || strings.Contains(err.Error(), "sensitive") {
		t.Fatal("offline read", err)
	}
	f.offline.Store(false)
	requireGitRefreshValue(t, other, key, codex.PendingRefreshReceipt)
}

func TestGitRefreshJournalWireCAS(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	dir, _ := newRefreshBare(t)
	f := newGitRefreshTransport(t, dir)
	const writers = 4
	start := make(chan struct{})
	var arrivals atomic.Int32
	f.beforePush = func(ctx context.Context, r *transport.PushRequest) error {
		if r.Commands[0].Old.IsZero() {
			if arrivals.Add(1) == writers {
				close(start)
			}
			select {
			case <-start:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	var wg sync.WaitGroup
	for i := range writers {
		j := f.newWireJournal(t, t.TempDir(), 0)
		wg.Go(func() {
			key := fmt.Sprintf("aabb%060x", i)
			claimed, err := j.RefreshClaim(ctx, key)
			if err != nil || !claimed {
				t.Errorf("lost key %d: %v", i, err)
				return
			}
			if err := j.RefreshComplete(ctx, key, []byte(gitRefreshTestReceipt)); err != nil {
				t.Error("complete", i, err)
			}
		})
	}
	wg.Wait()
	peer := f.newWireJournal(t, t.TempDir(), 0)
	for i := range writers {
		requireGitRefreshValue(t, peer, fmt.Sprintf("aabb%060x", i), gitRefreshTestReceipt)
	}

	// Race the creation of a different shard with exactly the same key.
	start = make(chan struct{})
	arrivals.Store(0)
	var wins atomic.Int32
	key := strings.Repeat("b", 64)
	for range writers {
		j := f.newWireJournal(t, t.TempDir(), 0)
		wg.Go(func() {
			ok, err := j.RefreshClaim(ctx, key)
			if err != nil {
				t.Error(err)
			}
			if ok {
				wins.Add(1)
			}
		})
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("same-key winners: %d", wins.Load())
	}
	requireGitRefreshValue(t, peer, key, codex.PendingRefreshReceipt)
}

func TestGitRefreshJournalWireFailureRecovery(t *testing.T) {
	dir, repo := newRefreshBare(t)
	f := newGitRefreshTransport(t, dir)
	mirror := t.TempDir()
	j := f.newWireJournal(t, mirror, 0)
	key := strings.Repeat("c", 64)
	f.legacy = true
	f.dropPush = true
	if ok, err := j.RefreshClaim(t.Context(), key); ok || err == nil {
		t.Fatal("unpublished claim was accepted")
	}
	f.dropPush = false
	f.afterPush = func() error { return errors.New("lost-ack-sensitive") }
	if ok, err := j.RefreshClaim(t.Context(), key); ok || err != nil {
		t.Fatal("unconfirmed ownership", err)
	}
	if err := j.RefreshRelease(t.Context(), key); err == nil {
		t.Fatal("uncertain owner released")
	}
	peer := f.newWireJournal(t, t.TempDir(), 0)
	requireGitRefreshValue(t, peer, key, codex.PendingRefreshReceipt)
	f.afterPush = nil
	second := key[:63] + "b"
	requireRefreshClaim(t, j, second)
	ref := plumbing.ReferenceName(gitRefreshNamespace + "cc")
	pending, err := repo.Reference(ref, false)
	if err != nil {
		t.Fatal(err)
	}
	f.afterPush = func() error { return errors.New("lost-ack-sensitive") }
	if err = j.RefreshComplete(t.Context(), second, []byte(gitRefreshTestReceipt)); err != nil {
		t.Fatal("lost receipt acknowledgement not reconciled", err)
	}
	f.afterPush = nil
	requireGitRefreshValue(t, peer, second, gitRefreshTestReceipt)
	f.beforePush = func(context.Context, *transport.PushRequest) error { return errors.New("rejected-sensitive") }
	if ok, errDenied := j.RefreshClaim(t.Context(), key[:63]+"d"); ok || errDenied == nil || strings.Contains(errDenied.Error(), "sensitive") {
		t.Fatal("push failed open", errDenied)
	}
	f.beforePush = nil
	if err = repo.Storer.SetReference(pending); err != nil {
		t.Fatal(err)
	}
	if ok, errClaim := f.newWireJournal(t, mirror, 0).RefreshClaim(t.Context(), key[:63]+"e"); errClaim == nil || ok {
		t.Fatal("remote rewind accepted")
	}
	if err = repo.Storer.RemoveReference(ref); err != nil {
		t.Fatal(err)
	}
	if _, errRead := peer.RefreshRead(t.Context(), key); errRead == nil {
		t.Fatal("remote deletion accepted")
	}
}

func TestGitRefreshJournalWireRepairsOnlyVerifiedCache(t *testing.T) {
	dir, repo := newRefreshBare(t)
	f := newGitRefreshTransport(t, dir)
	mirror := t.TempDir()
	j := f.newWireJournal(t, mirror, 0)
	key := strings.Repeat("a", 64)
	requireRefreshClaim(t, j, key)
	if err := j.RefreshComplete(t.Context(), key, []byte(gitRefreshTestReceipt)); err != nil {
		t.Fatal(err)
	}
	tip, err := repo.Reference(plumbing.ReferenceName(gitRefreshNamespace+"aa"), false)
	if err != nil {
		t.Fatal(err)
	}
	id := tip.Hash().String()
	matches, err := filepath.Glob(filepath.Join(mirror, ".git", "cliproxy-refresh-v1", "*", "objects", id[:2], id[2:]))
	if err != nil || len(matches) != 1 {
		t.Fatalf("cached object not found: %v", err)
	}
	if err = os.Remove(matches[0]); err != nil {
		t.Fatal(err)
	}
	f.offline.Store(true)
	if got, err := j.RefreshRead(t.Context(), key); err == nil || got != nil {
		t.Fatal("trusted offline cache")
	}
	f.offline.Store(false)
	fetches := 0
	f.beforeFetch = func(r *transport.FetchRequest) {
		fetches++
		if r.Depth != 1 || len(r.Wants) != 1 || r.Wants[0] != tip.Hash() || len(r.Haves) != 0 {
			t.Error("invalid repair request")
		}
	}
	f.beforePush = func(context.Context, *transport.PushRequest) error {
		t.Error("repair tried to write")
		return errors.New("unexpected push")
	}
	requireGitRefreshValue(t, f.newWireJournal(t, mirror, 0), key, gitRefreshTestReceipt)
	if claimed, err := j.RefreshClaim(t.Context(), key); err != nil || claimed || fetches != 1 {
		t.Fatalf("repair failed: %v, fetches=%d", err, fetches)
	}
}
