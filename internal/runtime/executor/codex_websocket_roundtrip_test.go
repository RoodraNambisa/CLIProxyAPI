package executor

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

// Use a real duplex connection, one session and alternating delivery modes.
// One fresh handshake suffices only if the reader and lock transfer cleanly.
func newCodexRoundTrip(t testing.TB, deltas int) (*CodexWebsocketsExecutor, *cliproxyauth.Auth, core.Options, *atomic.Int64) {
	t.Helper()
	var count atomic.Int64
	final := []byte(`{"type":"response.completed","response":{"id":"resp-roundtrip","model":"gpt-5.4","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}`)
	delta := []byte(`{"type":"response.output_text.delta","delta":"test","output_index":0,"content_index":0}`)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade: %v", err)
			return
		}
		count.Add(1)
		defer func() { _ = c.Close() }()
		for {
			_, data, err := c.ReadMessage()
			if err != nil {
				return
			}
			if gjson.GetBytes(data, "type").Str != "response.create" || gjson.GetBytes(data, "model").Str != "gpt-5.4" {
				t.Error("bad wire envelope")
				return
			}
			for range deltas {
				if c.WriteMessage(websocket.TextMessage, delta) != nil {
					return
				}
			}
			if c.WriteMessage(websocket.TextMessage, final) != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	e := NewCodexWebsocketsExecutor(&config.Config{})
	e.store = &codexWebsocketSessionStore{sessions: map[string]*codexWebsocketSession{}}
	t.Cleanup(func() { e.CloseExecutionSession("roundtrip") })
	auth := &cliproxyauth.Auth{ID: "roundtrip", Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{"api_key": "fixture", "base_url": srv.URL, "websockets": "true"}}
	opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Metadata: map[string]any{core.ExecutionSessionMetadataKey: "roundtrip"}}
	return e, auth, opts, &count
}

func TestCodexWebsocketAlternatingReaders(t *testing.T) {
	e, a, opts, dials := newCodexRoundTrip(t, 1)
	for i := range 6 {
		input := `{"model":"gpt-5.4","input":[{"role":"user","content":"hello"}]}`
		if i > 0 {
			input = `{"model":"gpt-5.4","previous_response_id":"resp-roundtrip","input":[{"role":"user","content":"next"}]}`
		}
		req := core.Request{Model: "gpt-5.4", Payload: []byte(input)}
		opts.Stream = i%2 == 1
		opts.Metadata[core.TrustUpstreamSSEMetadataKey] = i%4 < 2
		if !opts.Stream {
			resp, err := e.Execute(t.Context(), a, req, opts)
			if err != nil || gjson.GetBytes(resp.Payload, "id").Str != "resp-roundtrip" {
				t.Fatalf("turn %d: expected collected completion, err=%v", i, err)
			}
		} else {
			stream, err := e.ExecuteStream(t.Context(), a, req, opts)
			if err != nil {
				t.Fatalf("turn %d: %v", i, err)
			}
			terminals := 0
			for chunk := range stream.Chunks {
				if chunk.Err != nil {
					t.Fatal(chunk.Err)
				}
				if bytes.Contains(chunk.Payload, []byte("response.completed")) {
					terminals++
				}
			}
			if terminals != 1 {
				t.Fatalf("turn %d: %d completions", i, terminals)
			}
		}
		if !bytes.Equal(req.Payload, []byte(input)) {
			t.Fatal("caller input mutated")
		}
	}
	if dials.Load() != 1 {
		t.Fatalf("got %d handshakes", dials.Load())
	}
}

func BenchmarkCodexWebsocketRoundTrip(b *testing.B) {
	for _, tc := range []struct {
		name         string
		size, deltas int
		stream       bool
	}{
		{"collected", 128, 0, false}, {"stream", 128, 2, true}, {"many_events", 128, 128, true}, {"large", 1 << 20, 1, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			e, a, opts, _ := newCodexRoundTrip(b, tc.deltas)
			req := core.Request{Model: "gpt-5.4", Payload: []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"` + strings.Repeat("x", tc.size) + `"}]}`)}
			opts.Stream = tc.stream
			b.ReportAllocs()
			for b.Loop() {
				if !tc.stream {
					if _, err := e.Execute(b.Context(), a, req, opts); err != nil {
						b.Fatal(err)
					}
					continue
				}
				res, err := e.ExecuteStream(b.Context(), a, req, opts)
				if err != nil {
					b.Fatal(err)
				}
				for chunk := range res.Chunks {
					if chunk.Err != nil {
						b.Fatal(chunk.Err)
					}
				}
			}
		})
	}
}

func TestCodexWebsocketReaderBackpressureKeepsBurstAndTerminal(t *testing.T) {
	const burst = 1024
	e, a, opts, dials := newCodexRoundTrip(t, burst)
	opts.Stream = true
	req := core.Request{Model: "gpt-5.4", Payload: []byte(`{"model":"gpt-5.4","input":"hello"}`)}
	for range 2 {
		res, err := e.ExecuteStream(t.Context(), a, req, opts)
		if err != nil {
			t.Fatal(err)
		}
		events, terminal := 0, false
		for chunk := range res.Chunks {
			if chunk.Err != nil {
				t.Fatal(chunk.Err)
			}
			if terminal && len(chunk.Payload) > 0 {
				t.Fatal("event after completion")
			}
			if bytes.Contains(chunk.Payload, []byte("response.output_text.delta")) {
				events++
			}
			if bytes.Contains(chunk.Payload, []byte("response.completed")) {
				terminal = true
			}
		}
		if events != burst || !terminal {
			t.Fatalf("events=%d completed=%v", events, terminal)
		}
	}
	if dials.Load() != 1 {
		t.Fatalf("got %d handshakes", dials.Load())
	}
}

func TestCodexHTTPOnlyAttemptRetiresIdleWebsocket(t *testing.T) {
	e, ws, opts, dials := newCodexRoundTrip(t, 0)
	exec := &CodexAutoExecutor{wsExec: e, httpExec: e.CodexExecutor}
	signal := exec.UpstreamDisconnectChan("roundtrip")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if websocket.IsWebSocketUpgrade(r) {
			t.Error("HTTP-only channel dialed WebSocket")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(`data: {"type":"response.completed","response":{"id":"http","status":"completed","model":"gpt-5.4","output":[]}}

`))
	}))
	defer server.Close()
	httpAuth := &cliproxyauth.Auth{ID: "http", Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{"api_key": "fixture", "base_url": server.URL}}
	req := core.Request{Model: "gpt-5.4", Payload: []byte(`{"model":"gpt-5.4","input":"next"}`)}
	opts.Stream = true
	turn := &core.WebsocketTurn{}
	ctx := core.WithWebsocketTurn(core.WithDownstreamWebsocket(t.Context()), turn)
	for i, auth := range []*cliproxyauth.Auth{ws, httpAuth, ws} {
		stream, err := exec.ExecuteStream(ctx, auth, req, opts)
		if err != nil {
			t.Fatal(err)
		}
		for c := range stream.Chunks {
			if c.Err != nil {
				t.Fatal(c.Err)
			}
		}
		if turn.UsedHTTPFallback() != (i == 1) {
			t.Fatalf("turn %d: stale transport", i)
		}
		sess := e.getOrCreateSession("roundtrip")
		sess.connMu.Lock()
		attached := sess.conn != nil
		sess.connMu.Unlock()
		if attached != (i != 1) {
			t.Fatal("stale upstream connection")
		}
		select {
		case <-signal:
			t.Fatal("idle peer closed downstream socket")
		default:
		}
	}
	if dials.Load() != 2 || !turn.ConnectionChanged() {
		t.Fatalf("dials %d", dials.Load())
	}
}
