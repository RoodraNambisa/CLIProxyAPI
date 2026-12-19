package openai

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"github.com/tidwall/gjson"
)

func TestResponsesWebsocketIdlePingBeforeFirstRequestAndAfterTerminal(t *testing.T) {
	gin.SetMode(gin.TestMode)
	base := handlers.NewBaseAPIHandlers(&config.SDKConfig{Streaming: config.StreamingConfig{KeepAliveSeconds: 1}}, nil)
	router := gin.New()
	router.GET("/v1/responses", NewOpenAIResponsesAPIHandler(base).ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses", nil)
	if err != nil {
		t.Fatal(err)
	}
	events := make(chan string, 4)
	defer func() {
		_ = conn.Close()
		for range events {
		}
	}()
	pong := conn.PingHandler()
	conn.SetPingHandler(func(payload string) error {
		events <- "ping"
		return pong(payload)
	})
	go func() {
		defer close(events)
		for {
			_, frame, errRead := conn.ReadMessage()
			if errRead != nil {
				return
			}
			events <- gjson.GetBytes(frame, "type").Str
		}
	}()
	expect := func(want string) {
		t.Helper()
		select {
		case got := <-events:
			if got != want {
				t.Fatalf("received %q, want %q", got, want)
			}
		case <-time.After(4 * time.Second):
			t.Fatalf("missing %s", want)
		}
	}
	expect("ping")
	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"idle-test","generate":false}`)); errWrite != nil {
		t.Fatal(errWrite)
	}
	expect("response.created")
	expect("response.completed")
	expect("ping")
}

type idlePingOutput struct {
	recordedResponsesWebsocketOutput
	pings   int
	pingErr error
}

func (out *idlePingOutput) WriteControl(kind int, data []byte, deadline time.Time) error {
	if kind != websocket.PingMessage || len(data) != 0 || !deadline.IsZero() {
		return errors.New("expected an empty Ping without a deadline")
	}
	out.pings++
	return out.pingErr
}

func TestResponsesWebsocketIdlePingIntervalAndFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(nil)
		cfg := &config.SDKConfig{Streaming: config.StreamingConfig{KeepAliveSeconds: 1}}
		input := make(chan responsesWebsocketRequestMessage, 1)
		socket := &responsesSocket{input: input, live: handlers.NewBaseAPIHandlers(cfg, nil)}
		out := &idlePingOutput{}
		writer := newResponsesWebsocketWriter(out)
		waitForRequest := func() {
			t.Helper()
			time.AfterFunc(2500*time.Millisecond, func() {
				input <- responsesWebsocketRequestMessage{kind: websocket.TextMessage}
			})
			if msg := socket.next(ctx, writer, cancel); msg.kind != websocket.TextMessage {
				t.Fatalf("idle wait lost request: %v", context.Cause(ctx))
			}
		}
		waitForRequest()
		if out.pings != 2 || len(out.frames) != 0 {
			t.Fatalf("got %d Pings and %d data frames", out.pings, len(out.frames))
		}
		socket.live.UpdateClients(&config.SDKConfig{})
		waitForRequest()
		if out.pings != 2 {
			t.Fatal("disabled keepalive inherited a timer from the previous wait")
		}
		socket.live.UpdateClients(cfg)
		out.pingErr = errors.New("ping failed")
		socket.next(ctx, writer, cancel)
		if out.pings != 3 || !errors.Is(context.Cause(ctx), out.pingErr) {
			t.Fatalf("got %d Pings and cause %v", out.pings, context.Cause(ctx))
		}
	})
}

func TestResponsesWebsocketIdleBlockedPing(t *testing.T) {
	for _, reason := range []string{"cancel", "terminal"} {
		t.Run(reason, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancelCause(context.Background())
				defer cancel(nil)
				out := &blockedResponsesWebsocketOutput{started: make(chan struct{}), closed: make(chan struct{})}
				writer := newResponsesWebsocketWriter(out)
				stop := context.AfterFunc(ctx, func() { _ = writer.abort() })
				defer stop()
				base := handlers.NewBaseAPIHandlers(&config.SDKConfig{Streaming: config.StreamingConfig{KeepAliveSeconds: 1}}, nil)
				socket := &responsesSocket{live: base}
				done := make(chan struct{})
				go func() {
					defer close(done)
					socket.next(ctx, writer, cancel)
				}()
				<-out.started
				if reason == "cancel" {
					cancel(context.Canceled)
				} else {
					writer.closeForUpstreamDisconnect(&websocket.CloseError{Code: websocket.CloseMessageTooBig})
				}
				<-done
				if ctx.Err() == nil || out.closeFrames.Load() != 0 {
					t.Fatal("blocked Ping survived shutdown or raced a close frame")
				}
				if reason == "cancel" && !errors.Is(context.Cause(ctx), context.Canceled) {
					t.Fatalf("Ping failure replaced cancellation: %v", context.Cause(ctx))
				}
			})
		})
	}
}

func TestResponsesWebsocketClosedDataWithCanceledRequest(t *testing.T) {
	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&config.SDKConfig{}, nil))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/responses", nil)
	data := make(chan []byte)
	close(data)
	errs := make(chan *interfaces.ErrorMessage)
	close(errs)
	// Both ctx.Done and the closed stream are ready on entry.
	for range 64 {
		out := &recordedResponsesWebsocketOutput{}
		var canceledWith error
		_, msg, err := h.forwardResponsesWebsocket(c, out, func(args ...any) {
			canceledWith, _ = args[0].(error)
		}, data, errs, nil, "idle-test", nil)
		if msg != nil || !errors.Is(err, context.Canceled) || !errors.Is(canceledWith, context.Canceled) || len(out.frames) != 0 {
			t.Fatalf("canceled stream returned %v, error %v, cancel %v, frames %q", msg, err, canceledWith, out.frames)
		}
	}
}

func TestResponsesWebsocketClosedDataOnOpenSocket(t *testing.T) {
	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&config.SDKConfig{}, nil))
	for _, terminal := range []string{"", "response.completed", "response.done", "response.incomplete", "response.cancelled", "response.canceled"} {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodGet, "/v1/responses", nil)
		data := make(chan []byte, 1)
		if terminal != "" {
			data <- []byte(`{"type":"` + terminal + `","response":{"id":"r","output":[]}}`)
		}
		close(data)
		out := &recordedResponsesWebsocketOutput{}
		_, msg, err := h.forwardResponsesWebsocket(c, out, func(...any) {}, data, nil, nil, "idle-test", nil)
		if err != nil || len(out.frames) != 1 {
			t.Fatalf("terminal %q: error %v, frames %q", terminal, err, out.frames)
		}
		if terminal == "" {
			if msg == nil || msg.StatusCode != http.StatusRequestTimeout || gjson.GetBytes(out.frames[0], "status").Int() != http.StatusRequestTimeout {
				t.Fatalf("missing terminal did not produce 408: %q", out.frames)
			}
		} else if msg != nil || gjson.GetBytes(out.frames[0], "type").Str != terminal {
			t.Fatalf("terminal %q replaced by %q", terminal, out.frames)
		}
	}
}

func TestResponsesWebsocketClosedDataAfterDisconnectTerminal(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodGet, "/v1/responses", nil)
	out := &recordedResponsesWebsocketOutput{}
	writer := newResponsesWebsocketWriter(out)
	// The disconnect observer can finish before the reader reports cancellation.
	if err := writer.closeWithPayload([]byte(`{"type":"error","status":403}`)); err != nil {
		t.Fatal(err)
	}
	data := make(chan []byte)
	close(data)
	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&config.SDKConfig{}, nil))
	_, msg, err := h.forwardResponsesWebsocket(c, writer, func(...any) {}, data, nil, nil, "idle-test", nil)
	if msg != nil || !errors.Is(err, websocket.ErrCloseSent) || len(out.frames) != 1 {
		t.Fatalf("terminal disconnect returned %v, error %v, frames %q", msg, err, out.frames)
	}
}
