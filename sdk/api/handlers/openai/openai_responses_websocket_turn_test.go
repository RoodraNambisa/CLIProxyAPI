package openai

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/session"
	"github.com/tidwall/gjson"
)

func TestResponsesWebsocketSteeringSuccessorOwnsOutput(t *testing.T) {
	const first = `{"type":"response.created","response":{"id":"r1"}}` + "\n" +
		`{"type":"response.output_item.done","item":{"type":"message","id":"old"}}` + "\n" +
		`{"type":"response.incomplete","response":{"id":"r1","status":"incomplete"}}` + "\n" +
		`{"type":"response.steer.accepted","steer":{"previous_response_id":"r1"}}` + "\n"
	const second = `{"type":"response.created","response":{"id":"r2"}}` + "\n" +
		`{"type":"response.output_item.done","output_index":0,"item":{"type":"function_call","call_id":"call-2","name":"run","arguments":"{}"}}` + "\n" +
		`{"type":"response.done","response":{"id":"r2","status":"completed","output":[]}}`
	raw := []byte(first + second)
	data := make(chan []byte, 1)
	data <- raw
	close(data)
	sink := &recordedResponsesWebsocketOutput{}
	writer := newResponsesWebsocketWriter(sink)
	state := newWebsocketToolPairState()
	tools := newResponsesWebsocketToolCacheTurn(state)
	tools.socket = &responsesSocket{steering: true, turn: &core.WebsocketTurn{Steering: true}}
	calls := 0
	cancel := func(args ...any) {
		calls++
		if len(args) != 1 || args[0] != nil {
			t.Fatalf("unexpected cancellation %v", args)
		}
	}
	output, failure, err := (&OpenAIResponsesAPIHandler{}).forwardResponsesWebsocket(nil, writer, cancel, data, nil, nil, "turn", state, tools)
	if err != nil || failure != nil || calls != 1 || !tools.succeeded || !writer.terminalWritten || tools.socket.activeID != "" {
		t.Fatalf("forwarding failed, failure=%v err=%v cancellations=%d completed=%t", failure, err, calls, tools.succeeded)
	}
	if len(sink.frames) != 7 || gjson.GetBytes(sink.frames[6], "response.output.0.call_id").Str != "call-2" {
		t.Fatalf("unexpected successor frames %q", sink.frames)
	}
	// Neither replay history nor pending cache entries may alias the transport buffer.
	clear(raw)
	if tools.responseID != "r2" || gjson.GetBytes(output, "0.call_id").Str != "call-2" || len(gjson.ParseBytes(output).Array()) != 1 {
		t.Fatalf("successor inherited output or retained a borrowed buffer: %s", output)
	}
	if _, ok := state.getCall("call-2"); ok {
		t.Fatal("forwarding committed an externally owned tool turn")
	}
	tools.commit()
	call, ok := state.getCall("call-2")
	if !ok || gjson.GetBytes(call, "name").Str != "run" {
		t.Fatal("completed tool missing after commit")
	}
}

func TestResponsesWebsocketOutputSnapshotSurvivesFrameReuse(t *testing.T) {
	items := make(map[int64][]byte)
	var fallback [][]byte
	for _, line := range []string{
		`{"type":"response.output_item.done","output_index":2,"item":{"type":"message","id":"indexed"}}`,
		`{"type":"response.output_item.done","item":{"type":"message","id":"fallback"}}`,
	} {
		raw := []byte(line)
		collectResponsesWebsocketOutputItem(raw, items, &fallback)
		clear(raw)
	}
	terminal := []byte(`{"type":"response.completed","response":{"output":[]}}`)
	got := responseCompletedOutputFromPayloadWithFallback(terminal, items, fallback)
	if gjson.GetBytes(got, "0.id").Str != "indexed" || gjson.GetBytes(got, "1.id").Str != "fallback" {
		t.Fatalf("collected output was not detached: %s", got)
	}
	for _, want := range []string{`[{"type":"message","id":"original"}]`, `[null]`, `[{}]`} {
		raw := []byte(`{"type":"response.done","response":{"output":` + want + `}}`)
		restored := restoreResponsesWebsocketCompletionOutput(raw, items, fallback)
		output := responseCompletedOutputFromPayloadWithFallback(restored, items, fallback)
		clear(raw)
		clear(restored)
		if string(output) != want {
			t.Fatalf("authoritative output = %s, want %s", output, want)
		}
	}
}

type responsesTerminalFailSink struct {
	recordedResponsesWebsocketOutput
}

func (w *responsesTerminalFailSink) WriteMessage(kind int, payload []byte) error {
	if gjson.GetBytes(payload, "type").Str == "response.completed" {
		return io.ErrShortWrite
	}
	return w.recordedResponsesWebsocketOutput.WriteMessage(kind, payload)
}

func TestResponsesWebsocketToolCommitWaitsForTerminalWrite(t *testing.T) {
	sink := &responsesTerminalFailSink{}
	writer := newResponsesWebsocketWriter(sink)
	state := newWebsocketToolPairState()
	data := make(chan []byte, 1)
	data <- []byte(`{"type":"response.output_item.done","item":{"type":"custom_tool_call","call_id":"late","name":"run","input":"hello"}}` + "\n" +
		`{"type":"response.completed","response":{"status":"completed","output":[]}}`)
	close(data)
	var canceled error
	var timeline strings.Builder
	cancel := func(args ...any) { canceled, _ = args[0].(error) }
	output, failure, err := (&OpenAIResponsesAPIHandler{}).forwardResponsesWebsocket(nil, writer, cancel, data, nil, &timeline, "tool", state)
	if failure != nil || !errors.Is(err, io.ErrShortWrite) || !errors.Is(canceled, io.ErrShortWrite) || writer.terminalWritten {
		t.Fatalf("failure=%v err=%v canceled=%v terminal=%t", failure, err, canceled, writer.terminalWritten)
	}
	if len(sink.frames) != 1 || !strings.Contains(timeline.String(), "response.completed") || !bytes.Contains(output, []byte("late")) {
		t.Fatal("expected the attempted completion in diagnostics only")
	}
	if _, ok := state.getCall("late"); ok {
		t.Fatal("undelivered tool became visible to a later request")
	}
}

func TestResponsesWebsocketReleasedPinReplaysWithOriginalInputEpoch(t *testing.T) {
	signal := new(session.BindingSignal)
	conversation := &responsesWebsocketConversation{
		pinnedAuthID: "first", responseAuthID: "first", affinity: signal,
		lastResponseID: "r1", lastRequest: []byte(`{"model":"m","input":[{"role":"user","content":"first"}]}`),
		lastResponseOutput: []byte(`[{"type":"message","role":"assistant","content":"old answer"}]`),
	}
	var epoch atomic.Uint64
	conn := responsesWebsocketConnection{id: "turn-test", socket: &responsesSocket{}, epoch: &epoch}
	raw := []byte(`{"type":"response.create","model":"m","previous_response_id":"r1","input":[{"role":"user","content":"second"}]}`)
	signal.Revoke()
	route := conn.planRoute(nil, conversation, raw, "", false)
	if route.pinnedAuthID != "" || route.allowIncremental || conversation.affinity != nil || conversation.responseAuthID != "first" {
		t.Fatal("release must clear the routing hint and preserve the owner of replayable history")
	}
	body, history, failure := conn.socket.normalize(raw, conversation, route.allowIncremental)
	if failure != nil || gjson.GetBytes(body, "previous_response_id").Exists() || len(gjson.GetBytes(body, "input").Array()) != 3 {
		t.Fatalf("expected a complete replay without a foreign parent, failure=%v body=%s", failure, body)
	}
	input := responsesWebsocketTurnInput{request: body, history: history, epoch: epoch.Load()}
	// A disconnect after admission must still invalidate the queued frame.
	epoch.Add(1)
	ctx, turn := conn.bindTurn(t.Context(), conversation, route, input)
	if turn.PreviousAuthID != "first" || turn.Transfer != "replay" || turn.PreferredAuthID != "" || turn.Affinity.Load() != nil || core.RequiredUpstreamWebsocket(ctx) {
		t.Fatal("released route was pinned again during dispatch")
	}
	if !helps.CodexWebsocketInputFromContext(ctx).Stale() {
		t.Fatal("dispatch substituted the new epoch for the epoch observed by the reader")
	}
}
