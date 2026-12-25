package sentinel

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelconfig"
)

func TestComputeSDKConnectionsBelongToGeneration(t *testing.T) {
	var opened atomic.Int32
	closed := make(chan struct{}, 8)
	upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/unexpected", http.StatusFound)
			return
		}
		if r.URL.Path != "/" {
			t.Error("followed a redirect")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	upstream.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		switch s {
		case http.StateNew:
			opened.Add(1)
		case http.StateClosed:
			closed <- struct{}{}
		}
	}
	upstream.Start()
	defer upstream.Close()
	newServer := func() *ComputeServer {
		instance, err := NewComputeServer(sentinelconfig.Server{Enabled: true, SDKFallbackEnabled: true, APIKeys: []string{"fixture"}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(instance.Close)
		return instance
	}
	a, b := newServer(), newServer()
	if a.current.source.client != nil || b.current.source.client != nil {
		t.Fatal("eager SDK transport")
	}
	get := func(g *computeGeneration, path string, want int) *http.Client {
		t.Helper()
		c, err := g.source.acquire()
		if err != nil {
			t.Fatal(err)
		}
		r, err := c.Get(upstream.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		if r.StatusCode != want {
			t.Fatalf("status %d", r.StatusCode)
		}
		return c
	}
	c1 := get(a.current, "/", 204)
	if c1 != get(a.current, "/redirect", 302) {
		t.Fatal("client not reused")
	}
	c2 := get(b.current, "/", 204)
	if c1 == c2 || c1.Transport == c2.Transport || c1.Transport == http.DefaultTransport || opened.Load() != 2 {
		t.Fatalf("SDK pool ownership, opened %d connections", opened.Load())
	}
	a.Close()
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("first transport not released")
	}
	if _, err := a.current.source.acquire(); err == nil {
		t.Fatal("resurrected retired source")
	}
	if get(b.current, "/", 204) != c2 || opened.Load() != 2 {
		t.Fatal("closing first service disconnected second")
	}
	b.Close()
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("second transport not released")
	}
}

func TestComputePoolRetiresSourceAfterLastPinnedSession(t *testing.T) {
	_, endpoint := computeTestServer(t)
	node := sentinelconfig.Node{Name: "local", URL: endpoint.URL, APIKey: "key-a"}
	pool := computeTestPool(t, node)
	initial := pool.local
	first, err := initial.source.acquire()
	if err != nil {
		t.Fatal(err)
	}
	session, err := pool.Begin(t.Context(), "images", computeTestInput(), ComputeHooks{})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if err := pool.UpdateConfig("remote", sentinelconfig.Remote{Nodes: []sentinelconfig.Node{node}}, RuntimeConfig{Workers: 3}); err != nil {
		t.Fatal(err)
	}
	if pool.local == initial || session.generation != initial {
		t.Fatal("missing pinned generation")
	}
	current, err := pool.local.source.acquire()
	if err != nil || current == first {
		t.Fatal("new generation reused previous client")
	}
	pool.Close()
	if _, err = pool.local.source.acquire(); err == nil {
		t.Fatal("unused current generation still active")
	}
	if pinned, err := initial.source.acquire(); err != nil || pinned != first {
		t.Fatal("pinned session retired early")
	}
	session.Close()
	if _, err = initial.source.acquire(); err == nil {
		t.Fatal("released generation still active")
	}
}

func TestComputeSourceHonorsInjectedFetcher(t *testing.T) {
	g := &computeGeneration{sdk: true}
	defer g.close()
	var n int
	override := func(context.Context, string, int64) ([]byte, string, string, error) { n++; return nil, "", "", nil }
	state, err := g.newState(t.Context(), computeTestInput(), nil, ComputeHooks{Fetcher: override}, true)
	if err != nil {
		t.Fatal(err)
	}
	defer state.close()
	_, _, _, err = state.hooks.Fetcher(t.Context(), "", 1)
	if err != nil || n != 1 || g.source.client != nil {
		t.Fatal("overrode caller-owned fetcher")
	}
}

type stalledComputeWriter struct {
	*httptest.ResponseRecorder
	writing chan struct{}
	resume  chan struct{}
}

func (w *stalledComputeWriter) WriteHeader(code int) {
	close(w.writing)
	<-w.resume
	w.ResponseRecorder.WriteHeader(code)
}

func TestComputeSessionCloseInterruptsBlockedRPC(t *testing.T) {
	for _, stage := range []string{"solve", "snapshot"} {
		t.Run(stage, func(t *testing.T) {
			node, err := NewComputeServer(sentinelconfig.Server{Enabled: true, APIKeys: []string{"test-key"}})
			if err != nil {
				t.Fatal(err)
			}
			defer node.Close()
			started, release := make(chan struct{}), make(chan struct{})
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, "/"+stage) {
					node.ServeHTTP(w, r)
					return
				}
				_, _ = io.Copy(io.Discard, r.Body)
				if requests.Add(1) == 1 {
					close(started)
				}
				select {
				case <-r.Context().Done():
				case <-release:
				}
			}))
			defer server.Close()
			defer close(release)
			pool := computeTestPool(t, sentinelconfig.Node{Name: "blocked", URL: server.URL, APIKey: "test-key"})
			session, err := pool.Begin(t.Context(), "images", computeTestInput(), ComputeHooks{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(session.Close)
			if stage == "snapshot" {
				if _, err = session.Solve(t.Context(), Challenge{}); err != nil {
					t.Fatal(err)
				}
			}
			result := make(chan error, 1)
			go func() {
				var err error
				if stage == "solve" {
					_, err = session.Solve(context.Background(), Challenge{})
				} else {
					_, err = session.Snapshot(context.Background())
				}
				result <- err
			}()
			select {
			case <-started:
			case err := <-result:
				t.Fatalf("RPC ended before reaching the node: %v", err)
			case <-time.After(3 * time.Second):
				t.Fatal("RPC never started")
			}
			closed := make(chan struct{})
			go func() { session.Close(); close(closed) }()
			select {
			case <-closed:
			case <-time.After(3 * time.Second):
				t.Fatal("session close blocked on RPC")
			}
			if err = <-result; err == nil || requests.Load() != 1 {
				t.Errorf("canceled operation: err=%v requests=%d", err, requests.Load())
			}
		})
	}
}

func TestComputeOperationCancellationAndRenewal(t *testing.T) {
	node, _ := computeTestServer(t)
	sessionCtx, end := context.WithCancel(t.Context())
	defer end()
	now := time.Now()
	node.mu.Lock()
	session := &computeServerSession{
		id: "test", lock: make(chan struct{}, 1), generation: node.current, cancel: end,
		state: &computeState{ctx: sessionCtx}, lease: time.Minute, lastUsed: now,
	}
	node.current.refs++
	node.sessions[session.id] = session
	node.reserved += computeSessionReservation
	node.sessionWG.Add(1)
	node.mu.Unlock()
	// A stale sweep must not cancel the new operation. A forced removal must
	// stop only the current one, even while its exclusive lock is held.
	first, cancelFirst := context.WithCancel(t.Context())
	defer cancelFirst()
	session.lock <- struct{}{}
	if !node.attachOperation(session, cancelFirst) {
		<-session.lock
		t.Fatal("first operation refused")
	}
	node.detachOperation(session)
	current, cancelCurrent := context.WithCancel(t.Context())
	defer cancelCurrent()
	session.lock <- struct{}{}
	defer node.detachOperation(session)
	if !node.attachOperation(session, cancelCurrent) {
		t.Fatal("second operation refused")
	}
	node.retire(session, now)
	if current.Err() != nil || sessionCtx.Err() != nil {
		t.Fatal("stale expiry cancelled a renewed lease")
	}
	node.retire(session, time.Time{})
	node.retire(session, time.Time{})
	if current.Err() == nil || sessionCtx.Err() == nil || first.Err() != nil {
		t.Fatal("incorrect operation lifetime")
	}
	if node.attachOperation(session, cancelFirst) {
		t.Fatal("retired session admitted a new operation")
	}
}

func TestComputeStopReleasesSessionBeforeHTTPWrite(t *testing.T) {
	node, err := NewComputeServer(sentinelconfig.Server{Enabled: true, APIKeys: []string{"fixture"}})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	writer := &stalledComputeWriter{httptest.NewRecorder(), make(chan struct{}), make(chan struct{})}
	input := computeTestInput()
	data, err := json.Marshal(sentinelComputeRequest{Version: ComputeProtocol, SessionID: uuid.NewString(), OperationID: uuid.NewString(), BudgetMillis: 5000, Input: &input})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/sentinel/sessions", bytes.NewReader(data))
	req.Header.Set("Authorization", "Bearer fixture")
	var wg sync.WaitGroup
	wg.Go(func() { node.ServeHTTP(writer, req) })
	defer func() {
		close(writer.resume)
		wg.Wait()
		if writer.Code != 200 {
			t.Errorf("create status %d", writer.Code)
		}
	}()
	select {
	case <-writer.writing:
	case <-time.After(3 * time.Second):
		t.Fatal("no write")
	}
	if node.Snapshot().Sessions != 1 {
		t.Fatal("session not registered")
	}
	done := make(chan struct{})
	go func() { node.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("response writer blocked shutdown")
	}
	if node.Snapshot().Sessions != 0 {
		t.Error("node returned before releasing sessions")
	}
	if _, err = node.current.source.acquire(); err == nil {
		t.Error("generation remained alive")
	}
}
