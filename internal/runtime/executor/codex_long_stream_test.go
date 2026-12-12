package executor

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

type codexDeadlineConn struct {
	net.Conn
	reads atomic.Int64
}

func (c *codexDeadlineConn) SetReadDeadline(t time.Time) error {
	if t.After(time.Now()) {
		c.reads.Add(1)
	}
	return c.Conn.SetReadDeadline(t)
}

func TestCodexWebsocketActivityRenewsReadDeadline(t *testing.T) {
	peers := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrade := websocket.Upgrader{}
		peer, err := upgrade.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		peers <- peer
	}))
	defer srv.Close()
	var recorded *codexDeadlineConn
	dialer := websocket.Dialer{NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		recorded = &codexDeadlineConn{Conn: raw}
		return recorded, nil
	}}
	conn, _, err := dialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	peer := <-peers
	defer func() { _ = peer.Close() }()
	var session *codexWebsocketSession
	for _, mode := range []string{"raw", "idle", "active", "idle", "new turn"} {
		if session == nil && mode == "idle" {
			session = &codexWebsocketSession{}
		}
		session.configureConn(conn)
		before := recorded.reads.Load()
		want := int64(2)
		if session != nil {
			if mode == "idle" {
				session.setActiveForConn(nil, conn)
				want = 0
			} else {
				session.setActiveForConn(make(chan codexWebsocketRead), conn)
				want++
			}
		}
		for _, kind := range []int{websocket.PingMessage, websocket.PongMessage, websocket.TextMessage} {
			if err = peer.WriteMessage(kind, []byte("heartbeat")); err != nil {
				t.Fatal(err)
			}
		}
		if _, _, err = conn.ReadMessage(); err != nil {
			t.Fatal(err)
		}
		if got := recorded.reads.Load() - before; got != want {
			t.Fatalf("%s renewed %d times, want %d", mode, got, want)
		}
	}
}

func TestCodexStreamBootstrapTimeCeiling(t *testing.T) {
	for _, transport := range []string{"sse", "ws", "images"} {
		for _, failure := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/failure=%t", transport, failure), func(t *testing.T) {
				release := make(chan struct{})
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					terminal := codexTestBootstrapCompleted
					if failure {
						terminal = codexTestBootstrapFailure
					}
					if transport == "ws" {
						upgrade := websocket.Upgrader{}
						peer, err := upgrade.Upgrade(w, r, nil)
						if err != nil {
							t.Error(err)
							return
						}
						defer func() { _ = peer.Close() }()
						_, _, _ = peer.ReadMessage()
						_ = peer.WriteMessage(websocket.TextMessage, []byte(codexTestBootstrapCreated))
						select {
						case <-release:
						case <-ctx.Done():
							return
						}
						_ = peer.WriteMessage(websocket.TextMessage, []byte(terminal))
						_, _, _ = peer.ReadMessage()
						return
					}
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = fmt.Fprint(w, ": ping\n\n")
					w.(http.Flusher).Flush()
					select {
					case <-release:
					case <-ctx.Done():
						return
					}
					_, _ = fmt.Fprintf(w, "data: %s\n\n", terminal)
				}))
				defer srv.Close()
				defer cancel()
				cfg := &config.Config{Codex: config.CodexConfig{StreamBootstrapBuffering: true, StreamBootstrapTimeout: "1ns"}}
				var exec auth.ProviderExecutor = NewCodexExecutor(cfg)
				opts := core.Options{Stream: true, SourceFormat: translator.FromString("codex")}
				req := core.Request{Model: "gpt-5.4", Payload: []byte(`{"input":[]}`)}
				if transport == "ws" {
					exec = NewCodexWebsocketsExecutor(cfg)
				}
				if transport == "images" {
					req.Model = "gpt-image-2"
					req.Payload = []byte(`{"prompt":"test"}`)
					opts.Alt = codexOpenAIImageGenerations
					opts.SourceFormat = translator.FromString(codexOpenAIImageSourceFormat)
				}
				credential := &auth.Auth{ID: "time-fixture", Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{"api_key": "test", "base_url": srv.URL}}
				result, err := exec.ExecuteStream(ctx, credential, req, opts)
				if err != nil {
					t.Fatal(err)
				}
				if !core.IsBootstrapCommitStreamChunk(<-result.Chunks) {
					t.Fatal("heartbeat did not release bootstrap")
				}
				close(release)
				var output strings.Builder
				for chunk := range result.Chunks {
					output.Write(chunk.Payload)
					if chunk.Err != nil {
						err = chunk.Err
					}
				}
				if (err != nil) != failure || !failure && !strings.Contains(output.String(), "response.completed") {
					t.Fatalf("stream=%s err=%v", output.String(), err)
				}
			})
		}
	}
}

func TestCodexBootstrapTimeoutFrozenAcrossRetries(t *testing.T) {
	cfg := &config.Config{Codex: config.CodexConfig{StreamBootstrapBuffering: true, StreamBootstrapTimeout: "20s"}}
	first := NewCodexExecutor(cfg)
	req := core.Request{Payload: []byte(`{"input":[]}`)}
	opts, err := first.ensureCodexPreparedSessionIdentity(t.Context(), req, core.Options{}, core.RequestOperationStream)
	if err != nil {
		t.Fatal(err)
	}
	next := NewCodexExecutor(&config.Config{})
	if next.codexPreparedSessionIdentity(t.Context(), req, opts).StreamBootstrapTimeout != 20*time.Second {
		t.Fatal("hot reload changed retry budget")
	}
}
