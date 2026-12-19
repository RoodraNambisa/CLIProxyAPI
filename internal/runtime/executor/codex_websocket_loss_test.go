package executor

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestCodexWebsocketLossBeforeActivation(t *testing.T) {
	for _, mode := range []string{"EOF", "binary", "1009", "retired"} {
		t.Run(mode, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				peer, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer func() { _ = peer.Close() }()
				switch mode {
				case "binary":
					err = peer.WriteMessage(websocket.BinaryMessage, []byte("fixture"))
				case "1009":
					err = peer.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(1009, "private"))
				}
				if err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			s := &codexWebsocketSession{conn: conn, readerConn: conn, terminated: mode == "retired"}
			s.configureConn(conn)
			// Drain the reader completely before installing the first turn.
			NewCodexWebsocketsExecutor(&config.Config{}).readUpstreamLoop(s, conn)
			ch := make(chan codexWebsocketRead, 1)
			s.setActiveForConn(ch, conn)
			select {
			case event := <-ch:
				var binary codexWebsocketBinaryError
				if event.conn != conn || event.err == nil ||
					mode == "EOF" && !helps.IsCodexWebsocketTransportLoss(event.err) ||
					mode == "binary" && !errors.As(event.err, &binary) ||
					mode == "1009" && !helps.IsWebsocketMessageTooBig(event.err) ||
					mode == "retired" && !errors.Is(event.err, errCodexWebsocketSessionTerminated) {
					t.Fatalf("wrong terminal event: %+v", event)
				}
			default:
				t.Fatal("activation left a dead reader's channel pending")
			}
			if mode == "EOF" {
				if err := s.beforeCreate(t.Context(), conn); !helps.CanRedialCodexWebsocket(err) {
					t.Fatalf("pre-write EOF did not allow a safe redial: %v", err)
				}
			}
			next, _ := codexCaptureConn(t, false)
			s.configureConn(next)
			fresh := make(chan codexWebsocketRead, 1)
			s.setActiveForConn(fresh, next)
			if active, _ := s.activeForConn(next); active != fresh || s.terminalError(conn) != nil {
				t.Fatal("terminal state leaked across connections")
			}
			s.clearActiveForConn(fresh, next)
		})
	}
}

func codexLossTurn(ctx context.Context, epoch *atomic.Uint64) context.Context {
	ctx = core.WithWebsocketTurn(core.WithDownstreamWebsocket(ctx), &core.WebsocketTurn{})
	return helps.WithCodexWebsocketInputEpoch(ctx, epoch, epoch.Load())
}

func requireCodexLossReplay(t *testing.T, err error, committed bool) {
	t.Helper()
	var replay *core.UpstreamWebsocketReplayRequiredError
	var marker interface{ RequestCommitted() bool }
	if !errors.As(err, &replay) || !strings.Contains(err.Error(), "resend the full conversation") ||
		(errors.As(err, &marker) && marker.RequestCommitted()) != committed {
		t.Fatalf("expected replay required, committed=%t, got %v", committed, err)
	}
}

func TestCodexWebsocketLossBetweenTurns(t *testing.T) {
	for _, mode := range []string{"in flight", "terminal queued", "idle"} {
		t.Run(mode, func(t *testing.T) {
			var dials atomic.Int32
			var epoch atomic.Uint64
			closeIdle := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := dials.Add(1)
				peer, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer func() { _ = peer.Close() }()
				if _, _, err = peer.ReadMessage(); err != nil {
					return
				}
				if mode != "in flight" || n > 1 {
					_ = peer.WriteMessage(websocket.TextMessage, []byte(codexTestBootstrapCompleted))
				}
				if n > 1 {
					_, _, _ = peer.ReadMessage()
				} else if mode == "idle" {
					<-closeIdle
				}
			}))
			defer server.Close()
			exec := NewCodexWebsocketsExecutor(&config.Config{})
			exec.store = &codexWebsocketSessionStore{}
			defer exec.CloseExecutionSession(t.Name())
			disconnected := exec.UpstreamDisconnectChan(t.Name())
			a := &auth.Auth{ID: t.Name(), Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{"api_key": "fixture", "base_url": server.URL}}
			opts := core.Options{Stream: true, SourceFormat: translator.FormatOpenAIResponse, Metadata: map[string]any{core.ExecutionSessionMetadataKey: t.Name()}}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			run := func(ctx context.Context, body string) error {
				result, err := exec.ExecuteStream(ctx, a, core.Request{Model: "gpt-5.4", Payload: []byte(body)}, opts)
				if err != nil {
					return err
				}
				for chunk := range result.Chunks {
					if chunk.Err != nil {
						err = chunk.Err
					}
				}
				return err
			}
			const full = `{"model":"gpt-5.4","input":"hello"}`
			queued := codexLossTurn(ctx, &epoch)
			err := run(queued, full)
			close(closeIdle)
			if mode != "in flight" {
				if err != nil {
					t.Fatalf("EOF overtook the terminal frame: %v", err)
				}
			} else {
				requireCodexLossReplay(t, err, true)
			}
			for epoch.Load() == 0 {
				select {
				case <-ctx.Done():
					t.Fatal("loss did not advance the epoch")
				case <-time.After(time.Millisecond):
				}
			}
			requireCodexLossReplay(t, run(queued, full), false)
			requireCodexLossReplay(t, run(codexLossTurn(ctx, &epoch), `{"model":"gpt-5.4","input":[],"previous_response_id":"done"}`), false)
			if dials.Load() != 1 || epoch.Load() != 1 {
				t.Fatalf("lost turn was replayed: dials=%d epoch=%d", dials.Load(), epoch.Load())
			}
			if err := run(codexLossTurn(ctx, &epoch), full); err != nil || dials.Load() != 2 {
				t.Fatalf("fresh full request failed: %v, dials=%d", err, dials.Load())
			}
			select {
			case err := <-disconnected:
				t.Fatalf("recoverable loss closed downstream: %v", err)
			default:
			}
		})
	}
}

func TestCodexWebsocketLossWriteBarriers(t *testing.T) {
	conn, sink := codexCaptureConn(t, false)
	s := &codexWebsocketSession{conn: conn}
	var epoch atomic.Uint64
	stale := codexLossTurn(t.Context(), &epoch)
	epoch.Add(1)
	write := func(ctx context.Context) error {
		_, err := writeCurrentCodexWebsocketMessage(ctx, nil, s, conn, []byte("fixture"), nil, nil)
		return err
	}
	requireCodexLossReplay(t, write(stale), false)
	canceled, cancel := context.WithCancel(stale)
	cancel()
	if err := write(canceled); !errors.Is(err, context.Canceled) || helps.CanRedialCodexWebsocket(err) {
		t.Fatalf("canceled write: %v", err)
	}
	s.terminated = true
	ctx := codexLossTurn(t.Context(), &epoch)
	err := codexWebsocketContinuationError(ctx, nil, write(ctx))
	if !errors.Is(err, errCodexWebsocketSessionTerminated) || helps.CanRedialCodexWebsocket(err) {
		t.Fatalf("retired session: %v", err)
	}
	if sink.raw.Len() != 0 {
		t.Fatal("blocked create wrote application data")
	}
}

// Forward the entire frame, then fail the same write. The server can observe
// the create even though Gorilla reports a write failure to the executor.
type codexLostWriteConn struct {
	net.Conn
	fail atomic.Bool
}

func (c *codexLostWriteConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if err == nil && c.fail.Swap(false) {
		return n, io.ErrUnexpectedEOF
	}
	return n, err
}

func TestCodexWebsocketLossScheduler(t *testing.T) {
	for _, mode := range []string{"write", "stream write", "legacy write", "read", "safe redial"} {
		t.Run(mode, func(t *testing.T) {
			var dials, creates atomic.Int32
			received := make(chan struct{}, 4)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := dials.Add(1)
				peer, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer func() { _ = peer.Close() }()
				if _, _, err = peer.ReadMessage(); err != nil {
					return
				}
				creates.Add(1)
				received <- struct{}{}
				if n > 1 {
					_ = peer.WriteMessage(websocket.TextMessage, []byte(codexTestBootstrapCompleted))
					_, _, _ = peer.ReadMessage()
				}
			}))
			defer server.Close()
			cfg := &config.Config{}
			exec := NewCodexWebsocketsExecutor(cfg)
			exec.store = &codexWebsocketSessionStore{}
			defer exec.CloseExecutionSession(t.Name())
			m := auth.NewManager(nil, &auth.FillFirstSelector{}, nil)
			m.SetConfig(cfg)
			m.SetRetryConfig(2, 0, 0)
			m.RegisterExecutor(exec)
			const model = "gpt-5.4"
			var first *auth.Auth
			for _, priority := range []string{"10", "0"} {
				id := t.Name() + priority
				a, err := m.Register(auth.WithSkipPersist(t.Context()), &auth.Auth{
					ID: id, Provider: "codex", Status: auth.StatusActive, ProxyURL: "direct",
					Attributes: map[string]string{"base_url": server.URL, "websockets": "true", "api_key": "fixture", "priority": priority},
				})
				if err != nil {
					t.Fatal(err)
				}
				if first == nil {
					first = a
				}
				registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: model}})
				t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var epoch atomic.Uint64
			if mode == "legacy write" {
				ctx = core.WithDownstreamWebsocket(ctx)
			} else {
				ctx = codexLossTurn(ctx, &epoch)
			}
			s := exec.getOrCreateSession(t.Name())
			if mode != "read" {
				dialer := websocket.Dialer{NetDialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
					c, err := (&net.Dialer{}).DialContext(ctx, network, address)
					if err != nil {
						return nil, err
					}
					return &codexLostWriteConn{Conn: c}, nil
				}}
				wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/responses"
				conn, _, err := dialer.DialContext(ctx, wsURL, nil)
				if err != nil {
					t.Fatal(err)
				}
				// No reader until redial. Only the write path can report loss.
				s.conn, s.readerConn, s.wsURL = conn, conn, wsURL
				s.authID, s.authInstanceID = first.ID, first.RuntimeInstanceID()
				s.proxyBindingID, s.proxyIdentity = first.EffectiveProxyBindingID(), websocketProxyIdentity(cfg, first)
				s.configureConn(conn)
				if mode == "safe redial" {
					if err := conn.WriteMessage(websocket.CloseMessage, nil); err != nil {
						t.Fatal(err)
					}
				} else {
					conn.UnderlyingConn().(*codexLostWriteConn).fail.Store(true)
				}
			}
			req := core.Request{Model: model, Payload: []byte(`{"model":"gpt-5.4","input":"fixture"}`)}
			opts := core.Options{Stream: mode != "write", SourceFormat: translator.FormatCodex, Metadata: map[string]any{core.ExecutionSessionMetadataKey: t.Name()}}
			var err error
			if opts.Stream {
				var stream *core.StreamResult
				stream, err = m.ExecuteStream(ctx, []string{"codex"}, req, opts)
				if err == nil {
					for chunk := range stream.Chunks {
						if chunk.Err != nil {
							err = chunk.Err
						}
					}
				}
			} else {
				_, err = m.Execute(ctx, []string{"codex"}, req, opts)
			}
			select {
			case <-received:
			case <-ctx.Done():
				t.Fatalf("no upstream create, err=%v", err)
			}
			if mode == "legacy write" {
				if !errors.Is(err, io.ErrUnexpectedEOF) || creates.Load() != 1 || dials.Load() != 1 || m.SnapshotRequestErrorRetryPolicy(ctx)(err) {
					t.Fatalf("unsafe SDK retry: dials=%d creates=%d err=%v", dials.Load(), creates.Load(), err)
				}
				select {
				case cause := <-s.upstreamDisconnectCh:
					if !errors.Is(cause, io.ErrUnexpectedEOF) {
						t.Fatalf("lost SDK disconnect cause: %v", cause)
					}
				default:
					t.Fatal("legacy SDK did not receive its disconnect")
				}
				return
			}
			if mode == "safe redial" {
				if err != nil || dials.Load() != 2 || creates.Load() != 1 {
					t.Fatalf("safe redial failed: dials=%d creates=%d err=%v", dials.Load(), creates.Load(), err)
				}
			} else {
				requireCodexLossReplay(t, err, true)
				if dials.Load() != 1 || creates.Load() != 1 || epoch.Load() != 1 || m.SnapshotRequestErrorRetryPolicy(ctx)(err) {
					t.Fatalf("unsafe recovery: dials=%d creates=%d epoch=%d err=%v", dials.Load(), creates.Load(), epoch.Load(), err)
				}
			}
			select {
			case err := <-s.upstreamDisconnectCh:
				t.Fatalf("lost turn also notified disconnect subscriber: %v", err)
			default:
			}
		})
	}
}
