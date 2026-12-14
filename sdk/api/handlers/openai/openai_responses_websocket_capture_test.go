package openai

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func startResponsesCapture(t *testing.T, filters requestcapture.Filters) *requestcapture.Session {
	t.Helper()
	store := &requestcapture.Store{}
	t.Cleanup(store.Close)
	session, err := store.Start(strings.Repeat("01", 32), requestcapture.Options{
		Mode: "continuous", Filters: filters,
		Parts: []string{"client.request.body", "client.response.body", "client.response.headers"},
	}, config.RequestCapturePolicy{})
	if err != nil {
		t.Fatal(err)
	}
	return session
}

func TestResponsesWebsocketCaptureTurns(t *testing.T) {
	s := startResponsesCapture(t, requestcapture.Filters{ClientModels: []string{"fixture"}, Credentials: []string{"selected"}})
	seed := requestcapture.Seed{Protocol: "WS", Path: "/v1/responses", RequestID: "shared"}
	writer := newResponsesWebsocketWriter(&recordedResponsesWebsocketOutput{})
	var states responsesWebsocketConversations
	defer states.close()
	for i, raw := range []string{
		`{"type":"response.create","model":"fixture","input":[]}`,
		`{"type":"response.append","input":[]}`,
	} {
		seed.Turn++
		msg := responsesWebsocketRequestMessage{kind: websocket.TextMessage, payload: []byte(raw)}
		state, scoped := states.selectRequest(nil, msg.payload, &seed.Model)
		state.lastRequest = scoped
		writer.beginTurn()
		writer.beginCapture(s, seed, msg, nil, http.Header{})
		if writer.capture.record == nil {
			t.Fatalf("missing capture for turn %d", seed.Turn)
		}
		ctx := requestcapture.WithRecord(t.Context(), writer.capture.record)
		_, dispatch := requestcapture.WithAttempt(ctx, "selected", "codex", "routed")
		dispatch.End(nil)
		data := make(chan []byte, 1)
		data <- []byte(`{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}}}`)
		close(data)
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodGet, "/v1/responses", nil)
		_, msgErr, err := (*OpenAIResponsesAPIHandler)(nil).forwardResponsesWebsocket(c, writer, func(...any) {}, data, make(chan *interfaces.ErrorMessage), nil, "session", newWebsocketToolPairState())
		if err != nil || msgErr != nil {
			t.Fatalf("forward error: %v, %v", err, msgErr)
		}
		writer.finishCapture("")
		if writer.capture.record != nil {
			t.Fatal("finished record retained by writer")
		}
		list, err := s.List(requestcapture.Query{RequestID: seed.RequestID})
		if err != nil || list.Total != i+1 || list.Items[0].Turn != seed.Turn || list.Items[0].State != "incomplete" || list.Items[0].Status != 101 {
			t.Fatalf("turn %d: %+v, %v", i+1, list, err)
		}
		d, err := s.Detail(list.Items[0].ID)
		if err != nil || len(d.Parts) != 3 {
			t.Fatalf("missing selected response: %+v, %v", d.Parts, err)
		}
		if d.Parts[0].Observed != int64(len(raw)) || d.Parts[2].Observed != int64(len(writer.conn.(*recordedResponsesWebsocketOutput).frames[i])) {
			t.Fatalf("captured a replay or another turn: %+v", d.Parts)
		}
	}
}

func TestResponsesWebsocketCaptureWriteOutcome(t *testing.T) {
	for _, tc := range []struct {
		name, want       string
		fail, disconnect bool
	}{
		{"disconnect", "failed", false, true},
		{"short", "cancelled", true, false},
		{"disconnect-short", "cancelled", true, true},
		{"success", "completed", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := startResponsesCapture(t, requestcapture.Filters{})
			output := &recordedResponsesWebsocketOutput{}
			if tc.fail {
				output.writeErr = errors.New("fixture write error")
			}
			writer := newResponsesWebsocketWriter(output)
			writer.beginCapture(s, requestcapture.Seed{Protocol: "WS", Turn: 1}, responsesWebsocketRequestMessage{kind: websocket.TextMessage, payload: []byte("{}")}, nil, http.Header{})
			body := []byte(`{"type":"error","message":"public"}`)
			if tc.disconnect {
				_ = writer.closeWithPayload(body)
			} else {
				_ = writer.WriteMessage(websocket.TextMessage, body)
			}
			writer.finishCapture("")
			d, err := s.Detail("1")
			if err != nil || d.Record.State != tc.want || len(d.Parts) != 3 {
				t.Fatalf("bad outcome: %+v, %v", d, err)
			}
			response := d.Parts[2]
			if tc.fail {
				if response.Observed != 0 || response.Reason != "short_write" {
					t.Fatalf("counted failed output: %+v", response)
				}
			} else if response.Observed != int64(len(body)) || !bytes.Equal(output.frames[0], body) {
				t.Fatalf("successful output mismatch: %+v", response)
			}
		})
	}
}

type responsesCapturePipe struct {
	*httptest.ResponseRecorder
	conn net.Conn
}

func (p responsesCapturePipe) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return p.conn, bufio.NewReadWriter(bufio.NewReader(p.conn), bufio.NewWriter(p.conn)), nil
}

func openResponsesCapturePipe(t *testing.T, h *OpenAIResponsesAPIHandler) (func(string, ...string), func()) {
	t.Helper()
	a, b := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = b.Close() }()
		req, err := http.ReadRequest(bufio.NewReader(b))
		if err != nil {
			t.Error(err)
			return
		}
		c, _ := gin.CreateTestContext(responsesCapturePipe{httptest.NewRecorder(), b})
		c.Request = req.WithContext(t.Context())
		logging.SetGinRequestID(c, "one-socket")
		h.ResponsesWebsocket(c)
	}()
	closePipe := func() {
		_ = a.Close()
		<-done
	}
	t.Cleanup(closePipe)
	dialer := websocket.Dialer{NetDial: func(string, string) (net.Conn, error) { return a, nil }}
	conn, response, err := dialer.DialContext(t.Context(), "ws://fixture.invalid/v1/responses", nil)
	if response != nil && response.Body != nil {
		_ = response.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	exchange := func(raw string, types ...string) {
		t.Helper()
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(raw)); errWrite != nil {
			t.Fatal(errWrite)
		}
		for _, typ := range types {
			_, data, errRead := conn.ReadMessage()
			if errRead != nil || websocketPayloadEventType(data) != typ {
				t.Fatalf("expected %s, got %s: %v", typ, data, errRead)
			}
		}
	}
	return exchange, closePipe
}

func TestResponsesWebsocketCaptureSwitchOnExistingSocket(t *testing.T) {
	store := &requestcapture.Store{}
	t.Cleanup(store.Close)
	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&config.SDKConfig{}, nil))
	h.CaptureStore = store
	exchange, closePipe := openResponsesCapturePipe(t, h)
	exchange(`{"type":"response.interrupt"}`, "error")
	s, err := store.Start(strings.Repeat("01", 32), requestcapture.Options{Mode: "continuous", Parts: []string{"client.request.body", "client.response.body"}}, config.RequestCapturePolicy{})
	if err != nil {
		t.Fatal(err)
	}
	exchange(`{"type":"response.create","generate":false,"model":"fixture"}`, "response.created", "response.completed")
	exchange(`{"type":"unsupported","model":"fixture"}`, "error")
	closePipe()
	list, err := s.List(requestcapture.Query{RequestID: "one-socket"})
	if err != nil || list.Total != 2 || list.Items[0].Turn != 3 || list.Items[0].State != "failed" || list.Items[1].Turn != 2 || list.Items[1].State != "completed" || list.Items[1].Sends != 0 {
		t.Fatalf("capture did not follow local turns: %+v, %v", list, err)
	}
}

type websocketReleaseExecutor struct {
	websocketCaptureExecutor
	session *requestcapture.Session
	first   *coreexecutor.RequestBodyReleaseController
	late    bool
}

func (e *websocketReleaseExecutor) ExecuteStream(ctx context.Context, auth *coreauth.Auth, req coreexecutor.Request, opts coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	ctrl := coreexecutor.RequestBodyReleaseControllerFromOptions(opts)
	// A pending send makes release observable without racing a redaction worker.
	send := requestcapture.OpenSend(ctx, "WS", nil, nil)
	if e.streamCalls == 0 {
		e.first = ctrl
	} else {
		if e.late {
			// The first turn finishes before its release callback fires.
			e.first.Release()
		}
		d, err := e.session.Detail("2")
		if err != nil || len(d.Parts) != 1 || d.Parts[0].Truncated {
			return nil, errors.New("previous turn revoked the second capture")
		}
	}
	if ctrl == nil || ctrl != coreexecutor.RequestBodyReleaseControllerFromContext(ctx) || ctrl.OriginalSize() != int64(len(opts.OriginalRequest)) || ctrl.Released() {
		return nil, errors.New("wrong turn release controller")
	}
	if !e.late || e.streamCalls != 0 {
		if !helps.ReleaseRequestBodyAfterStreamEstablished(ctx, opts) || ctrl.Replayable() != ctrl.LogOnly() {
			return nil, errors.New("stream release did not apply to this turn")
		}
	}
	send.Finish(nil)
	return e.websocketCaptureExecutor.ExecuteStream(ctx, auth, req, opts)
}

func TestResponsesWebsocketCaptureReleasePerTurn(t *testing.T) {
	for _, tc := range []struct {
		name          string
		logOnly, late bool
	}{
		{"real", false, false},
		{"log-only", true, false},
		{"late", false, true},
		{"late-log-only", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			executor := &websocketReleaseExecutor{late: tc.late}
			manager := coreauth.NewManager(nil, nil, nil)
			manager.RegisterExecutor(executor)
			auth := &coreauth.Auth{ID: "turn-release-auth", Provider: executor.Identifier(), Status: coreauth.StatusActive, Attributes: map[string]string{"websockets": "true"}}
			if _, err := manager.Register(t.Context(), auth); err != nil {
				t.Fatal(err)
			}
			registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "turn-release-model"}})
			t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })
			cfg := &config.SDKConfig{RequestBodyRelease: config.RequestBodyReleaseConfig{Enable: true, LogOnly: tc.logOnly, MinBodyBytes: 1}}
			h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(cfg, manager))
			h.CaptureStore = &requestcapture.Store{}
			t.Cleanup(h.CaptureStore.Close)
			session, err := h.CaptureStore.Start(strings.Repeat("02", 32), requestcapture.Options{
				Mode: "continuous", Parts: []string{"upstream.request.body"},
			}, config.RequestCapturePolicy{})
			if err != nil {
				t.Fatal(err)
			}
			executor.session = session
			exchange, closePipe := openResponsesCapturePipe(t, h)
			exchange(`{"type":"response.create","model":"turn-release-model","input":[]}`, "response.completed")
			exchange(`{"type":"response.append","input":[{"role":"user","content":"next turn"}]}`, "response.completed")
			closePipe()
			list, err := session.List(requestcapture.Query{RequestID: "one-socket"})
			if err != nil || list.Total != 2 || executor.streamCalls != 2 {
				t.Fatalf("missing turns: %+v, %v", list, err)
			}
			if executor.first.LogOnly() != tc.logOnly {
				t.Fatal("wrong release mode")
			}
			for _, turn := range list.Items {
				d, err := session.Detail(turn.ID)
				if err != nil || turn.State != "completed" || turn.Sends != 1 || len(d.Parts) != 1 {
					t.Fatalf("unexpected turn: %+v, %v", d, err)
				}
				if (!tc.late || turn.Turn == 2) && d.Parts[0].Reason != "released" {
					t.Fatalf("turn %d did not bind its own controller: %+v", turn.Turn, d.Parts)
				}
			}
		})
	}
}

func TestResponsesWebsocketCapturePressureKeepsOutcome(t *testing.T) {
	store := &requestcapture.Store{}
	defer store.Close()
	s, err := store.Start(strings.Repeat("04", 32), requestcapture.Options{
		Parts:  []string{"client.request.body", "client.response.body"},
		Limits: requestcapture.Limits{MemoryMiB: 1},
	}, config.RequestCapturePolicy{})
	if err != nil {
		t.Fatal(err)
	}
	output := &recordedResponsesWebsocketOutput{}
	writer := newResponsesWebsocketWriter(output)
	writer.beginCapture(s, requestcapture.Seed{Protocol: "WS", Turn: 2, Model: "fixture"}, responsesWebsocketRequestMessage{
		kind: websocket.TextMessage, payload: []byte(`{"type":"response.create","model":"fixture"}`),
	}, nil, nil)
	frame := []byte(`{"type":"response.output_text.delta","delta":"` + strings.Repeat("x", 1024*1024) + `"}`)
	terminal := []byte(`{"type":"response.failed"}`)
	if err = writer.WriteMessage(websocket.TextMessage, frame); err != nil {
		t.Fatal(err)
	}
	if err = writer.writeMessage(websocket.TextMessage, terminal, true); err != nil {
		t.Fatal(err)
	}
	writer.captureTerminal("response.failed", "failed")
	writer.finishCapture("")
	if len(output.frames) != 2 || !bytes.Equal(output.frames[0], frame) || !bytes.Equal(output.frames[1], terminal) {
		t.Fatal("capture budget interfered with delivery")
	}
	d, err := s.Detail("1")
	if err != nil || !d.Record.Truncated || d.Record.Reason != "memory_limit" || d.Record.State != "failed" || d.Record.Turn != 2 || len(d.Parts) != 2 {
		t.Fatalf("missing outcome or budget gap: %+v, %v", d, err)
	}
	if d.Parts[1].Observed != int64(len(frame)+len(terminal)) || d.Parts[1].Retained != 0 {
		t.Fatalf("missing byte counts after pressure: %+v", d.Parts)
	}
}
