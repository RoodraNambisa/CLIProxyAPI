package executor

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestSessionRuntimeWebsocketOwnership(t *testing.T) {
	for _, provider := range []string{"codex", "xai"} {
		t.Run(provider, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(core.WithDownstreamWebsocket(t.Context()), 10*time.Second)
			defer cancel()
			var dials atomic.Int32
			closed := make(chan int32, 8)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				id := dials.Add(1)
				defer func() { _ = conn.Close(); closed <- id }()
				for {
					if _, _, err := conn.ReadMessage(); err != nil {
						return
					}
					final := `{"type":"response.completed","response":{"id":"fixture","model":"gpt-5.4","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}`
					if provider == "xai" {
						final = xaiCompletedEvent
					}
					if conn.WriteMessage(websocket.TextMessage, []byte(final)) != nil {
						return
					}
				}
			}))
			defer upstream.Close()
			var first, peer SessionRuntime
			defer first.Close()
			defer peer.Close()
			key := &auth.Auth{ID: "shared", Provider: provider, ProxyURL: "direct", Attributes: map[string]string{
				"base_url": upstream.URL, "api_key": "fixture", "websockets": "true",
			}}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: true, Metadata: map[string]any{core.ExecutionSessionMetadataKey: t.Name()}}
			turn := func(owner *SessionRuntime, count int32) {
				t.Helper()
				var stream *core.StreamResult
				var err error
				if provider == "xai" {
					e := owner.XAI(&config.Config{})
					stream, err = e.ExecuteStream(ctx, key, xaiStreamRequest(), opts)
					defer e.CloseExecutionSession(auth.CloseAllExecutionSessionsID)
				} else {
					e := owner.Codex(&config.Config{})
					stream, err = e.ExecuteStream(ctx, key, core.Request{Model: "gpt-5.4", Payload: []byte(`{"model":"gpt-5.4","input":"fixture"}`)}, opts)
					defer e.CloseExecutionSession(auth.CloseAllExecutionSessionsID)
				}
				if err != nil {
					t.Fatal(err)
				}
				for part := range stream.Chunks {
					if part.Err != nil {
						t.Fatal(part.Err)
					}
				}
				if got := dials.Load(); got != count {
					t.Fatalf("handshakes=%d, want %d", got, count)
				}
			}
			turn(&first, 1)
			turn(&peer, 2)
			turn(&first, 2)
			first.Close()
			select {
			case n := <-closed:
				if n != 1 {
					t.Fatalf("peer socket closed %d", n)
				}
			case <-ctx.Done():
				t.Fatal("socket not reclaimed")
			}
			turn(&peer, 2)
			peer.Close()
			select {
			case n := <-closed:
				if n != 2 {
					t.Fatal("unexpected session closed")
				}
			case <-ctx.Done():
				t.Fatal("peer not reclaimed")
			}
		})
	}
}

func TestSessionRuntimeCodexTurnOriginScope(t *testing.T) {
	var a, b SessionRuntime
	t.Cleanup(a.Close)
	t.Cleanup(b.Close)
	first := a.Codex(nil)
	header := http.Header{codexTurnStateHeader: []string{"opaque-state"}}
	user := &auth.Auth{ID: "owner"}
	first.httpExec.successfulResponseHeaders(user, header)
	owner := a.Codex(nil).wsExec
	peer := b.Codex(nil).wsExec
	for _, tc := range []struct {
		exec    *CodexWebsocketsExecutor
		account string
		keep    bool
	}{
		{owner, "owner", true}, {owner, "another", false}, {peer, "owner", false},
	} {
		headers := header.Clone()
		tc.exec.guardTurnState(config.CodexTurnStatePolicySameAccountOnly, &auth.Auth{ID: tc.account}, headers)
		if (headers.Get(codexTurnStateHeader) != "") != tc.keep {
			t.Error("turn origin crossed the ownership boundary")
		}
	}
	a.Close()
	first.httpExec.successfulResponseHeaders(user, header)
	if a.turnOrigins().origins != nil {
		t.Error("late headers reopened account tracker")
	}
}

func TestSessionRuntimeConcurrentCloseAndLateRelease(t *testing.T) {
	var r SessionRuntime
	e := r.XAI(nil)
	c := r.Codex(nil)
	s := r.xaiIDs.acquire("in-flight", true)
	var group sync.WaitGroup
	for range 12 {
		group.Go(func() {
			for range 12 {
				e.UpstreamDisconnectChan("key")
				c.UpstreamDisconnectChan("key")
				r.xaiIDs.release(r.xaiIDs.acquire("key", true))
			}
		})
	}
	group.Go(r.Close)
	group.Wait()
	r.xaiIDs.release(s)
	r.Close()
	r.xaiIDs.mu.Lock()
	defer r.xaiIDs.mu.Unlock()
	if len(r.codex.sessions)+len(r.xai.sessions)+len(r.xaiIDs.sessions)+r.xaiIDs.idle.Len() != 0 || r.xaiIDs.timer != nil {
		t.Fatal("closed runtime retained sessions or timers")
	}
}
