package executor

import (
	"bytes"
	"context"
	"fmt"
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
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestXAIPartialResponseSettlesOnce(t *testing.T) {
	for _, transport := range []string{"websocket", "sse", "buffered"} {
		for _, event := range []string{"response.incomplete", "response.done", "response.completed"} {
			t.Run(transport+"/"+event, func(t *testing.T) { testXAIPartial(t, transport, event) })
		}
	}
}

func testXAIPartial(t *testing.T, transport, kind string) {
	frame := fmt.Sprintf(`{"type":"%s","response":{"id":"partial","status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"output":[],"usage":{"input_tokens":7,"output_tokens":2,"total_tokens":9}}}`, kind)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if transport == "websocket" {
			up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
			conn, err := up.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			if _, _, err = conn.ReadMessage(); err != nil {
				return
			}
			_ = conn.WriteMessage(websocket.TextMessage, []byte(frame))
			<-release
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", kind, frame)
		if transport == "sse" {
			w.(http.Flusher).Flush()
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
	}))
	defer server.Close()
	defer close(release)
	a := &auth.Auth{ID: t.Name(), Provider: "xai", Attributes: map[string]string{"base_url": server.URL, "api_key": "fixture"}}
	records := make(chan usage.Record, 2)
	usage.RegisterPlugin(&streamTerminalUsagePlugin{authID: a.ID, records: records})
	opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: transport != "buffered", Metadata: map[string]any{core.ExecutionSessionMetadataKey: t.Name(), core.StreamTerminalMarkerMetadataKey: true}}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	var data []byte
	if transport == "buffered" {
		resp, err := NewXAIExecutor(&config.Config{}).Execute(ctx, a, xaiStreamRequest(), opts)
		if err != nil {
			t.Fatal(err)
		}
		data = resp.Payload
	} else {
		var stream *core.StreamResult
		var err error
		if transport == "websocket" {
			a.Attributes["websockets"] = "true"
			exec := NewXAIAutoExecutor(&config.Config{})
			defer exec.CloseExecutionSession(t.Name())
			stream, err = exec.ExecuteStream(core.WithDownstreamWebsocket(ctx), a, xaiStreamRequest(), opts)
		} else {
			stream, err = NewXAIExecutor(&config.Config{}).ExecuteStream(ctx, a, xaiStreamRequest(), opts)
		}
		if err != nil {
			t.Fatal(err)
		}
		payloads, markers, failures := collectStreamTerminalChunks(t, stream)
		if ctx.Err() != nil || markers != 1 || len(failures) != 0 {
			t.Fatalf("did not settle before EOF: markers=%d errors=%v ctx=%v", markers, failures, ctx.Err())
		}
		data = bytes.Join(payloads, []byte("\n"))
		if !strings.Contains(string(data), `"type":"response.incomplete"`) {
			t.Fatalf("missing partial event: %s", data)
		}
	}
	if !bytes.Contains(data, []byte(`"status":"incomplete"`)) {
		t.Fatalf("lost partial response: %s", data)
	}
	select {
	case r := <-records:
		if r.Failed || r.Execution.Status != usage.StatusIncomplete || r.Execution.IncompleteReason != usage.IncompleteTokens || r.Detail.TotalTokens != 9 {
			t.Fatalf("unexpected evidence: failed=%v status=%v reason=%v tokens=%v", r.Failed, r.Execution.Status, r.Execution.IncompleteReason, r.Detail.TotalTokens)
		}
	case <-ctx.Done():
		t.Fatal("no usage record")
	}
}

func TestXAIWebsocketNoLateFrameAfterAbandonedTurn(t *testing.T) {
	for _, cause := range []string{"cancel", "malformed"} {
		t.Run(cause, func(t *testing.T) { testXAIAbandonedTurn(t, cause) })
	}
}

func testXAIAbandonedTurn(t *testing.T, cause string) {
	var connections atomic.Int32
	// The first connection can send a delayed response to the first turn
	// after a second message. A fresh connection answers only its own turn.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		current := connections.Add(1)
		if _, _, err = conn.ReadMessage(); err != nil {
			return
		}
		id := "current"
		if current == 1 {
			id = "late"
			first := `{"type":"response.created","response":{"id":"late"}}`
			if cause == "malformed" {
				first = `{"type":"response.output_text.delta","delta":`
			}
			if err = conn.WriteMessage(websocket.TextMessage, []byte(first)); err != nil {
				return
			}
			if _, _, err = conn.ReadMessage(); err != nil {
				return
			}
		}
		_ = conn.WriteMessage(websocket.TextMessage, []byte(strings.ReplaceAll(xaiCompletedEvent, "resp_1", id)))
		_, _, _ = conn.ReadMessage()
	}))
	defer server.Close()
	e := NewXAIWebsocketsExecutor(&config.Config{})
	defer e.CloseExecutionSession(t.Name())
	a := &auth.Auth{ID: t.Name(), Provider: "xai", Attributes: map[string]string{"base_url": server.URL, "api_key": "fixture"}}
	opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: true, Metadata: map[string]any{core.ExecutionSessionMetadataKey: t.Name()}}
	ctx, end := context.WithTimeout(core.WithDownstreamWebsocket(t.Context()), 3*time.Second)
	defer end()
	firstCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	first, err := e.executeStream(firstCtx, a, xaiStreamRequest(), opts)
	if err != nil {
		t.Fatal(err)
	}
	chunk, open := <-first.Chunks
	if !open {
		t.Fatal("no initial event or failure")
	}
	if cause == "malformed" && chunk.Err == nil {
		t.Error("sent corrupt frame to client")
	}
	if cause == "cancel" && chunk.Err != nil {
		t.Fatal(chunk.Err)
	}
	cancel()
	for range first.Chunks {
	}
	second, err := e.executeStream(ctx, a, xaiStreamRequest(), opts)
	if err != nil {
		t.Fatal(err)
	}
	payloads, _, errs := collectStreamTerminalChunks(t, second)
	if len(errs) != 0 || len(payloads) != 1 || !bytes.Contains(payloads[0], []byte(`"id":"current"`)) || connections.Load() != 2 {
		t.Fatalf("stale turn or unexpected reconnect, connections=%d payloads=%q errors=%v", connections.Load(), payloads, errs)
	}
}

func TestXAIReaderKeepsDisconnectBeforeActivationAndAfterFullQueue(t *testing.T) {
	for _, queued := range []int{0, codexWebsocketReadBuffer} {
		t.Run(fmt.Sprint(queued), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
				conn, err := up.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer conn.Close()
				for i := range queued {
					if err := conn.WriteMessage(websocket.TextMessage, []byte(fmt.Sprint(i))); err != nil {
						return
					}
				}
				_ = conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, "fixture"))
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			conn, hs, err := websocket.DefaultDialer.DialContext(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			closeHTTPResponseBody(hs, "close fixture handshake")
			sess := &codexWebsocketSession{conn: conn, readerConn: conn, upstreamDisconnectCh: make(chan error, 1)}
			ch := make(chan codexWebsocketRead, codexWebsocketReadBuffer)
			defer sess.clearActiveForConn(ch, conn)
			if queued > 0 {
				sess.activateReader(ch, conn)
			}
			exec := NewXAIWebsocketsExecutor(&config.Config{})
			done := make(chan struct{})
			go func() { defer close(done); exec.readUpstreamLoop(sess, conn) }()
			select {
			case <-sess.upstreamDisconnectCh:
			case <-ctx.Done():
				t.Fatal("reader failed to report disconnect")
			}
			if queued == 0 && sess.activateReader(ch, conn) {
				t.Fatal("registered a reader that already exited")
			}
			for i := range queued {
				_, data, err := readXAIWebsocketMessage(ctx, sess, conn, ch)
				if err != nil || string(data) != fmt.Sprint(i) {
					t.Fatalf("frame %d lost: %v", i, err)
				}
			}
			if _, _, err := readXAIWebsocketMessage(ctx, sess, conn, ch); !websocket.IsCloseError(err, websocket.CloseGoingAway) {
				t.Fatalf("lost original close cause: %v", err)
			}
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal("reader not released")
			}
		})
	}
}
