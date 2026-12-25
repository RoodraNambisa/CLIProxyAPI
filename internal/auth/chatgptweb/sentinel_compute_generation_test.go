package chatgptweb

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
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
	newServer := func() *SentinelComputeServer {
		instance, err := NewSentinelComputeServer(sentinelconfig.Server{Enabled: true, SDKFallbackEnabled: true, APIKeys: []string{"fixture"}})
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
	session, err := pool.Begin(t.Context(), "images", computeTestInput(), SentinelComputeHooks{})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if err := pool.UpdateConfig("remote", sentinelconfig.Remote{Nodes: []sentinelconfig.Node{node}}, SentinelRuntimeConfig{Workers: 3}); err != nil {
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
	state, err := g.newState(t.Context(), computeTestInput(), nil, SentinelComputeHooks{Fetcher: override}, true)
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

func TestComputeStopReleasesSessionBeforeHTTPWrite(t *testing.T) {
	node, err := NewSentinelComputeServer(sentinelconfig.Server{Enabled: true, APIKeys: []string{"fixture"}})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	writer := &stalledComputeWriter{httptest.NewRecorder(), make(chan struct{}), make(chan struct{})}
	input := computeTestInput()
	data, err := json.Marshal(sentinelComputeRequest{Version: SentinelComputeProtocol, SessionID: uuid.NewString(), OperationID: uuid.NewString(), BudgetMillis: 5000, Input: &input})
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
