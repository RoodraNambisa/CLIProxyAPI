package openai

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"github.com/tidwall/gjson"
)

// Hold the first response's stream open after the terminal reaches its
// downstream. A peer can receive that terminal before cleanup gets scheduled.
func TestResponsesSharedToolDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		state := acquireResponsesWebsocketToolPairState(t.Name())
		defer releaseResponsesWebsocketToolPairState(t.Name())
		h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil))
		prepare := func(ctx context.Context, payload string) (string, *responsesWebsocketToolCacheTurn) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/responses", nil)
			input := responsesWebsocketTurnInput{request: []byte(payload)}
			tools := input.prepareTools(c, h, &responsesSocket{}, state)
			return string(input.request), tools
		}
		_, first := prepare(t.Context(), `{"model":"m","input":[]}`)
		first.shared = true
		data := make(chan []byte, 1)
		data <- []byte(`{"type":"response.completed","response":{"id":"r","status":"completed","output":[{"type":"function_call","name":"lookup","call_id":"match","arguments":"{}"}]}}`)
		sink := &recordedResponsesWebsocketOutput{}
		go func() {
			defer first.endDelivery()
			_, failure, err := h.forwardResponsesWebsocket(nil, sink, func(...any) {}, data, nil, nil, "s", state, first)
			if err != nil || failure != nil {
				t.Error("unexpected failure")
				return
			}
			first.commit()
		}()
		synctest.Wait()
		if len(sink.frames) != 1 {
			t.Fatal("no terminal sent")
		}
		if _, ok := state.getCall("match"); ok {
			t.Fatal("unsettled tool became visible")
		}
		const output = `{"model":"m","input":[{"type":"function_call_output","call_id":"match","output":"ok"}]}`
		wait := make(chan string, 1)
		go func() { body, _ := prepare(t.Context(), output); wait <- body }()
		synctest.Wait()
		if len(wait) != 0 {
			t.Error("sibling dropped a result while terminal delivery was still settling")
		}
		// Neither another tool nor a self-contained pair depends on this delivery.
		prepare(t.Context(), `{"model":"m","input":[{"type":"function_call_output","call_id":"other","output":"ok"}]}`)
		prepare(t.Context(), `{"model":"m","input":[{"type":"function_call","call_id":"match","name":"different","arguments":"{}"},{"type":"function_call_output","call_id":"match","output":"ok"}]}`)
		prepare(t.Context(), `{"model":"m","previous_response_id":"r","input":[{"type":"function_call_output","call_id":"match","output":"ok"}]}`)
		if state.hasCall(t.Context(), "match", []byte(`{"previous_response_id":"r"}`)) {
			t.Fatal("native input saw uncommitted data")
		}
		cancelled, cancel := context.WithCancel(t.Context())
		cancel()
		prepare(cancelled, output)
		close(data)
		synctest.Wait()
		if !state.hasCall(t.Context(), " match ", nil) || len(state.deliveries) != 0 {
			t.Fatal("unsettled delivery")
		}
		result := <-wait
		if gjson.Get(result, "input.#").Int() != 2 || gjson.Get(result, "input.0.name").Str != "lookup" || gjson.Get(result, "input.1.output").Str != "ok" {
			t.Fatal("missed the tool call that completed on the first socket")
		}
	})
}

type pendingTerminalSink struct {
	recordedResponsesWebsocketOutput
	finish chan struct{}
}

func (sink *pendingTerminalSink) WriteMessage(_ int, _ []byte) error {
	<-sink.finish
	return io.ErrShortWrite
}

func TestResponsesSharedToolDeliveryFailureAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		state := newWebsocketToolPairState()
		turn := newResponsesWebsocketToolCacheTurn(state)
		turn.shared = true
		data := make(chan []byte, 1)
		data <- []byte(`{"type":"response.completed","response":{"id":"a","output":[{"type":"function_call","call_id":"pending","name":"tool","arguments":"{}"}]}}`)
		close(data)
		sink := &pendingTerminalSink{finish: make(chan struct{})}
		go func() {
			defer turn.endDelivery()
			_, _, err := (&OpenAIResponsesAPIHandler{}).forwardResponsesWebsocket(nil, sink, func(...any) {}, data, nil, nil, "test", state, turn)
			if !errors.Is(err, io.ErrShortWrite) {
				t.Error("expected terminal write failure")
			}
		}()
		synctest.Wait()
		if len(state.deliveries) != 1 {
			t.Fatal("writer missing")
		}
		waiter := func(ctx context.Context) <-chan bool {
			ch := make(chan bool, 1)
			go func() { ch <- state.hasCall(ctx, "pending", nil) }()
			return ch
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		gone, wait := waiter(ctx), waiter(t.Context())
		synctest.Wait()
		if len(gone)+len(wait) != 0 {
			t.Error("undelivered tool settled prematurely")
		}
		cancel()
		synctest.Wait()
		if len(gone) != 1 || <-gone || len(wait) != 0 {
			t.Error("cancel did not release just the cancelled request")
		}
		state.recordCall("other", []byte(`{"call_id":"other"}`))
		close(sink.finish)
		synctest.Wait()
		if <-wait || len(state.deliveries) != 0 || state.hasCall(t.Context(), "pending", nil) || !state.hasCall(t.Context(), "other", nil) {
			t.Fatal("failed terminal polluted the shared cache or stranded its reader")
		}
	})
}

func TestResponsesSharedToolDeliverySteeringSuccessor(t *testing.T) {
	state := newWebsocketToolPairState()
	tools := newResponsesWebsocketToolCacheTurn(state)
	tools.shared = true
	defer tools.endDelivery()
	tools.socket = &responsesSocket{steering: true, turn: &core.WebsocketTurn{Steering: true}}
	f := responsesWebsocketForwarder{writer: newResponsesWebsocketWriter(&recordedResponsesWebsocketOutput{}), tools: tools}
	frames := new(responsesWebsocketFrames)
	send := func(raw string) {
		t.Helper()
		if failure, err := f.forwardFrame(nil, frames, []byte(raw)); failure != nil || err != nil {
			t.Fatalf("frame failure %v %v", failure, err)
		}
	}
	send(`{"type":"response.created","response":{"id":"a"}}`)
	send(`{"type":"response.completed","response":{"id":"a","output":[{"type":"function_call","call_id":"id","name":"tool","arguments":"{}"}]}}`)
	if len(state.deliveries) != 1 {
		t.Fatal("expected a pending terminal")
	}
	send(`{"type":"response.steer.accepted","steer":{"previous_response_id":"a"}}`)
	send(`{"type":"response.created","response":{"id":"b","previous_response_id":"a"}}`)
	if len(state.deliveries) != 0 || state.hasCall(t.Context(), "id", nil) {
		t.Fatal("previous terminal remained pending or exposed a partial turn")
	}
	send(`{"type":"response.incomplete","response":{"id":"b","status":"incomplete","incomplete_details":{"reason":"interrupted"}}}`)
	if len(state.deliveries) != 0 || state.hasCall(t.Context(), "id", nil) {
		t.Fatal("interruption published a partial turn")
	}
}

func BenchmarkResponsesSharedToolHandoff(b *testing.B) {
	state := newWebsocketToolPairState()
	turn := newResponsesWebsocketToolCacheTurn(state)
	turn.shared = true
	turn.pending.recordCall("pending", []byte(`{"type":"function_call","call_id":"pending","name":"run","arguments":"{}"}`))
	// Warm the per-scope index. The common case has no dependent reader.
	turn.beginDelivery()
	turn.endDelivery()
	b.ReportAllocs()
	for b.Loop() {
		turn.beginDelivery()
		turn.endDelivery()
	}
}
