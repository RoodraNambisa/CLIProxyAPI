package executor

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net"
	"slices"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
	"google.golang.org/protobuf/encoding/protowire"
)

func devinFrameFixture(data ...[]byte) []byte {
	var wire bytes.Buffer
	for _, frame := range data {
		wire.Write(helps.WrapConnectEnvelope(frame))
	}
	wire.Write(helps.WrapConnectEnvelopeWithFlag(helps.ConnectFlagEndStream, []byte("{}")))
	return wire.Bytes()
}

func devinToolFixture(id, name, args, invalid string) []byte {
	var call []byte
	for i, value := range []string{id, name, args, invalid} {
		if value != "" {
			call = appendDevinFieldBytes(call, i+1, []byte(value))
		}
	}
	return appendDevinFieldBytes(nil, 6, call)
}

func devinStreamFixture(ctx context.Context, body io.Reader, original []byte) ([]gjson.Result, error) {
	out := make(chan core.StreamChunk, 64)
	e := &DevinExecutor{}
	e.streamDevinFrames(ctx, body, core.Request{Model: "requested"}, core.Options{SourceFormat: translator.FormatInteractions, OriginalRequest: original},
		"upstream", translator.FormatInteractions, nil, out)
	close(out)
	var events []gjson.Result
	var lastErr error
	for chunk := range out {
		if chunk.Err != nil {
			lastErr = chunk.Err
			continue
		}
		data := bytes.TrimSpace(bytes.TrimPrefix(chunk.Payload, []byte("data: ")))
		if !bytes.Equal(data, []byte("[DONE]")) {
			events = append(events, gjson.ParseBytes(data))
		}
	}
	return events, lastErr
}

func TestDevinFrameUsageAndStopReason(t *testing.T) {
	metric := func(key string, tokens float32) []byte {
		number := protowire.AppendTag(nil, 2, protowire.Fixed32Type)
		number = protowire.AppendFixed32(number, math.Float32bits(tokens))
		return appendDevinFieldBytes(appendDevinFieldBytes(nil, 5, []byte(key)), 4, number)
	}
	group := appendDevinFieldBytes(nil, 1, []byte("Token Usage"))
	group = appendDevinFieldBytes(group, 2, metric("input_tokens", 77))
	group = appendDevinFieldBytes(group, 2, metric("output_tokens", 15))
	group = appendDevinFieldBytes(group, 2, metric("cached_input_tokens", 3))

	header := func(key, value string) []byte {
		return appendDevinFieldBytes(appendDevinFieldBytes(nil, 1, []byte(key)), 2, []byte(value))
	}
	usage := appendVarintField(nil, 2, 8)
	usage = appendVarintField(usage, 6, 201)
	usage = appendDevinFieldBytes(usage, 8, header("x-request-id", "first"))
	usage = appendDevinFieldBytes(usage, 8, header("x-extra", "retained"))
	usage = appendDevinFieldBytes(usage, 9, []byte("original-model"))
	first := appendDevinFieldBytes(nil, 7, usage)
	first = appendDevinFieldBytes(first, 28, group)
	first = appendDevinFieldBytes(first, 43, []byte("ignored"))
	first = appendVarintField(first, 5, 11)

	update := appendVarintField(nil, 3, 9)
	update = appendVarintField(update, 4, 2)
	update = appendVarintField(update, 6, 202)
	update = appendDevinFieldBytes(update, 8, header("x-request-id", "second"))
	update = appendDevinFieldBytes(update, 9, []byte("actual-model"))
	second := appendDevinFieldBytes(nil, 7, update)
	second = appendDevinFieldBytes(second, 47, nil)
	second = appendDevinFieldBytes(second, 43, nil)
	second = appendVarintField(second, 5, 1)
	wire := devinFrameFixture(first, second, appendDevinFieldBytes(nil, 7, nil))

	body, summary, err := consumeDevinFramesToInteractions(bytes.NewReader(wire), "requested", "upstream")
	if err != nil || summary == nil || summary.Usage == nil {
		t.Fatalf("expected a completed response with usage: %v", err)
	}
	if summary.FramesCount != 4 || summary.Status != "completed" || !slices.Equal(summary.UnknownFields, []int{43, 47}) {
		t.Fatalf("wrong frame accounting or unknown field order: %+v", summary)
	}
	u := summary.Usage
	if u.RequestID != "second" || u.ModelName != "actual-model" || u.Headers["x-request-id"] != "second" ||
		u.Headers["x-extra"] != "retained" || u.StatusCode != 201 {
		t.Fatalf("partial usage metadata was not merged: %+v", u)
	}
	events, err := devinStreamFixture(t.Context(), bytes.NewReader(wire), nil)
	if err != nil || len(events) != 2 || events[1].Get("event_type").String() != "interaction.completed" {
		t.Fatalf("usage-only stream: events=%v error=%v", events, err)
	}
	for _, doc := range []gjson.Result{gjson.ParseBytes(body), events[1].Get("interaction")} {
		if doc.Get("model").String() != "requested" || doc.Get("status").String() != "incomplete" || doc.Get("finish_reason").String() != "length" {
			t.Fatalf("wrong model or stop reason: %s", doc.Raw)
		}
		for field, want := range map[string]int64{"total_input_tokens": 13, "total_cached_tokens": 3, "cache_write_tokens": 2, "total_output_tokens": 9, "total_tokens": 22} {
			if got := doc.Get("usage." + field).Int(); got != want {
				t.Fatalf("%s = %d, want %d", field, got, want)
			}
		}
	}

	// A dimension group may precede all explicit usage snapshots.
	later := appendVarintField(nil, 2, 13)
	later = appendVarintField(later, 5, 5)
	later = appendDevinFieldBytes(later, 8, header("x-request-id", "later"))
	wire = devinFrameFixture(appendDevinFieldBytes(nil, 28, nil), appendDevinFieldBytes(nil, 28, group),
		appendDevinFieldBytes(nil, 7, later), appendDevinFieldBytes(nil, 28, group))
	_, summary, err = consumeDevinFramesToInteractions(bytes.NewReader(wire), "requested", "upstream")
	if err != nil || summary == nil || summary.Usage == nil || summary.Usage.PromptTokens != 13 ||
		summary.Usage.CachedTokens != 5 || summary.Usage.CompletionTokens != 15 || summary.Usage.RequestID != "later" {
		t.Fatalf("late explicit usage must override fallback values: %+v, %v", summary, err)
	}
}

func TestDevinFrameTerminationDifferences(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		cause                      error
		syncMessage, streamMessage string
	}{
		{"eof", io.EOF, "devin upstream stream terminated prematurely before EOS trailer", "devin stream terminated prematurely before EOS trailer"},
		{"closed", net.ErrClosed, "devin upstream stream read error: " + net.ErrClosed.Error(), "devin stream terminated prematurely before EOS trailer"},
		{"cancelled reader", context.Canceled, context.Canceled.Error(), "devin upstream stream read error: " + context.Canceled.Error()},
		{"timeout reader", context.DeadlineExceeded, context.DeadlineExceeded.Error(), "devin upstream stream read error: " + context.DeadlineExceeded.Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, summary, err := consumeDevinFramesToInteractions(iotest.ErrReader(tc.cause), "requested", "upstream")
			if err == nil || err.Error() != tc.syncMessage || summary == nil || summary.FramesCount != 0 {
				t.Fatalf("sync failure: %v, summary=%+v", err, summary)
			}
			if (tc.cause == context.Canceled || tc.cause == context.DeadlineExceeded) && err != tc.cause {
				t.Error("synchronous consumption must propagate the caller's error")
			}
			events, err := devinStreamFixture(t.Context(), iotest.ErrReader(tc.cause), nil)
			var transient devinTransientStreamError
			if len(events) != 0 || !errors.As(err, &transient) || err.Error() != tc.streamMessage {
				t.Fatalf("stream bootstrap failure: %v, events=%v", err, events)
			}
		})
	}
}

func TestDevinFrameUsageOnlyTruncationAndCancellation(t *testing.T) {
	data := helps.WrapConnectEnvelope(appendDevinFieldBytes(nil, 7, appendVarintField(nil, 3, 4)))
	_, log, syncErr := consumeDevinFramesToInteractions(bytes.NewReader(data), "requested", "upstream")
	events, streamErr := devinStreamFixture(t.Context(), bytes.NewReader(data), nil)
	var truncated devinTruncatedStreamError
	if !errors.As(syncErr, &truncated) || !errors.As(streamErr, &truncated) || len(events) != 0 ||
		log == nil || log.Usage == nil || log.Usage.CompletionTokens != 4 || log.Status != "premature_eof_before_eos" {
		t.Fatalf("reported output must prevent replay: sync=%v stream=%v", syncErr, streamErr)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	events, err := devinStreamFixture(ctx, bytes.NewReader(data), nil)
	if len(events) != 0 || err != nil {
		t.Fatalf("cancelled stream synthesized a result: %v / %v", events, err)
	}
}

func TestDevinFrameLatePatchAndTrailer(t *testing.T) {
	original := []byte(`{"tools":[{"type":"custom","name":"apply_patch"}]}`)
	const patch = "*** Begin Patch\n*** Add File: demo\n+<&>\n*** End Patch"
	wire := devinFrameFixture(devinToolFixture("call", "", "", patch[:9]), devinToolFixture("call", "apply_patch", "", patch[9:]))
	body, summary, err := consumeDevinFramesToInteractions(bytes.NewReader(wire), "requested", "upstream", original)
	if err != nil || summary == nil || gjson.GetBytes(body, "steps.0.arguments.input").String() != patch {
		t.Fatalf("complete patch was not recovered: %v", err)
	}
	for _, success := range []bool{true, false} {
		data := wire
		if !success {
			cleanEnd := helps.WrapConnectEnvelopeWithFlag(helps.ConnectFlagEndStream, []byte("{}"))
			badEnd := helps.WrapConnectEnvelopeWithFlag(helps.ConnectFlagEndStream, []byte(`{"error":{"code":"unavailable","message":"retry later"}}`))
			data = append(bytes.TrimSuffix(wire, cleanEnd), badEnd...)
			_, log, errFailure := consumeDevinFramesToInteractions(bytes.NewReader(data), "requested", "upstream", original)
			if errFailure == nil || log == nil || !strings.HasPrefix(log.Status, "trailer_error(503)") || len(log.ToolCalls) != 1 || log.ToolCalls[0].Arguments != patch {
				t.Fatalf("failed trailer must retain raw diagnostic arguments: %v", errFailure)
			}
		}
		events, errStream := devinStreamFixture(t.Context(), bytes.NewReader(data), original)
		if (errStream == nil) != success {
			t.Fatalf("success=%t, stream error=%v", success, errStream)
		}
		var args gjson.Result
		for _, event := range events {
			if event.Get("delta.type").String() == "arguments_delta" {
				args = event.Get("delta")
			}
		}
		if success {
			if args.Get("invalid_json_str").Bool() || gjson.Get(args.Get("arguments").String(), "input").String() != patch {
				t.Fatalf("wrong recovered delta: %s", args.Raw)
			}
		} else if !args.Get("invalid_json_str").Bool() || args.Get("arguments").String() != patch {
			t.Fatalf("failed stream should forward the invalid fragment: %s", args.Raw)
		}
	}
}

func TestDevinFrameSplitUTF8(t *testing.T) {
	const text = "start 🧭 café end"
	for _, field := range []int{3, 9} {
		for split := 1; split < len(text); split++ {
			wire := devinFrameFixture(
				appendDevinFieldBytes(nil, field, []byte(text[:split])),
				appendDevinFieldBytes(nil, field, []byte(text[split:])),
				appendDevinFieldBytes(nil, field, []byte("!")))
			body, _, err := consumeDevinFramesToInteractions(bytes.NewReader(wire), "requested", "upstream")
			if err != nil || gjson.GetBytes(body, "steps.0.content.0.text").String() != text+"!" {
				t.Fatalf("sync text field=%d split=%d error=%v", field, split, err)
			}
			events, errStream := devinStreamFixture(t.Context(), bytes.NewReader(wire), nil)
			var got strings.Builder
			for _, event := range events {
				got.WriteString(event.Get("delta.text").String())
			}
			if errStream != nil || got.String() != text+"!" {
				t.Fatalf("stream field=%d split=%d text=%q error=%v", field, split, got.String(), errStream)
			}
		}
	}
}

func TestDevinFrameToolIdentityAndNameUpdates(t *testing.T) {
	const rawID = "call with spaces"
	wire := devinFrameFixture(
		devinToolFixture(rawID, "first", "{", ""),
		devinToolFixture("second", "other", "{}", ""),
		devinToolFixture(rawID, "updated", `"value":1`, ""),
		devinToolFixture("", "", "}", ""))
	body, summary, err := consumeDevinFramesToInteractions(bytes.NewReader(wire), "requested", "upstream")
	if err != nil || summary == nil || len(summary.ToolCalls) != 2 || summary.ToolCalls[0].ID != rawID ||
		summary.ToolCalls[0].Name != "updated" || summary.ToolCalls[0].Arguments != `{"value":1}` {
		t.Fatalf("unexpected synchronous tool calls: %+v / %v", summary, err)
	}
	encoded := helps.EncodeDevinToolCallID(rawID)
	if gjson.GetBytes(body, "steps.0.id").String() != encoded || gjson.GetBytes(body, "steps.0.name").String() != "updated" {
		t.Fatalf("unexpected rendered call: %s", body)
	}
	events, errStream := devinStreamFixture(t.Context(), bytes.NewReader(wire), nil)
	if errStream != nil {
		t.Fatal(errStream)
	}
	var names, stops []string
	var args strings.Builder
	for _, event := range events {
		switch event.Get("event_type").String() {
		case "step.start":
			names = append(names, event.Get("step.name").String())
			if event.Get("index").Int() == 0 && event.Get("step.id").String() != encoded {
				t.Fatalf("unexpected streaming ID: %s", event.Raw)
			}
		case "step.delta":
			if event.Get("index").Int() == 0 {
				args.WriteString(event.Get("delta.arguments").String())
			}
		case "step.stop":
			stops = append(stops, event.Get("index").String())
		}
	}
	if !slices.Equal(names, []string{"first", "other"}) || !slices.Equal(stops, []string{"0", "1"}) || args.String() != summary.ToolCalls[0].Arguments {
		t.Fatalf("stream names=%v stops=%v args=%s", names, stops, args.String())
	}
}

func TestDevinFrameEmptyCompletionAndFilter(t *testing.T) {
	for _, reason := range []uint64{0, 1, 3, 11} {
		frame := appendDevinFieldBytes(nil, 21, []byte("sealed"))
		frame = appendVarintField(frame, 5, reason)
		wire := devinFrameFixture(frame)
		body, summary, err := consumeDevinFramesToInteractions(bytes.NewReader(wire), "requested", "upstream")
		events, errStream := devinStreamFixture(t.Context(), bytes.NewReader(wire), nil)
		if reason == 11 {
			if err != nil || errStream != nil || len(events) != 2 || gjson.GetBytes(body, "finish_reason").String() != "content_filter" ||
				events[1].Get("interaction.finish_reason").String() != "content_filter" {
				t.Fatalf("filtered completion was lost: %v / %v", err, errStream)
			}
			continue
		}
		var transient devinTransientStreamError
		if !errors.As(err, &transient) || !errors.As(errStream, &transient) || len(events) != 0 || len(body) != 0 ||
			summary == nil || summary.Status != "empty_completion" || summary.SignatureType != "" || summary.FramesCount != 2 {
			t.Fatalf("unexpected empty completion reason=%d: %+v, %v / %v", reason, summary, err, errStream)
		}
	}
}

func TestDevinFrameInvalidPatchIsRedacted(t *testing.T) {
	original := []byte(`{"tools":[{"type":"custom","name":"apply_patch"}]}`)
	wire := devinFrameFixture(devinToolFixture("a", "other", "{}", ""), devinToolFixture("b", "apply_patch", "", "private-fixture"))
	body, summary, err := consumeDevinFramesToInteractions(bytes.NewReader(wire), "requested", "upstream", original)
	if err == nil || len(body) != 0 || summary == nil || summary.Status != "legacy_invalid_json_str" ||
		!strings.Contains(err.Error(), helps.DevinPatchErrorMessage) || strings.Contains(err.Error(), "private-fixture") {
		t.Fatalf("unexpected invalid patch diagnostic: %v", err)
	}
	// Interactions preserves the marker for downstream stream translation.
	events, errStream := devinStreamFixture(t.Context(), bytes.NewReader(wire), original)
	if errStream != nil {
		t.Fatal(errStream)
	}
	for _, event := range events {
		if event.Get("delta.invalid_json_str").Bool() && event.Get("delta.arguments").String() == "private-fixture" {
			return
		}
	}
	t.Fatal("missing invalid JSON marker")
}

func TestDevinFrameResponsesLateSignatureAndFailureSummary(t *testing.T) {
	data := appendDevinFieldBytes(nil, 9, []byte("thought"))
	data = appendDevinFieldBytes(data, 10, []byte("sealed.v1."))
	var wire bytes.Buffer
	for _, frame := range [][]byte{
		data,
		appendDevinFieldBytes(nil, 3, []byte("answer")),
		appendDevinFieldBytes(nil, 10, []byte("rest")),
		appendDevinFieldBytes(nil, 21, []byte("sealed")),
		appendDevinFieldBytes(nil, 7, appendVarintField(nil, 3, 7)),
	} {
		wire.Write(helps.WrapConnectEnvelope(frame))
	}
	cfg := &config.Config{}
	cfg.RequestLog = true
	ctx := &gin.Context{}
	ctx.Set("gin", ctx)
	out := make(chan core.StreamChunk, 64)
	e := &DevinExecutor{cfg: cfg}
	e.streamDevinFrames(ctx, &wire, core.Request{Model: "requested"}, core.Options{SourceFormat: translator.FormatOpenAIResponse},
		"upstream", translator.FormatOpenAIResponse, nil, out)
	close(out)
	var terminal error
	for chunk := range out {
		terminal = chunk.Err
	}
	var truncated devinTruncatedStreamError
	if !errors.As(terminal, &truncated) {
		t.Fatalf("expected truncation after output, got %v", terminal)
	}
	raw, _ := ctx.Get("API_RESPONSE")
	logBytes, _ := raw.([]byte)
	text := string(logBytes)
	const marker = "=== DEVIN UPSTREAM RESPONSE SUMMARY ==="
	if strings.Count(text, marker) != 1 || strings.Contains(text, "interaction.completed") || strings.Contains(text, "[DONE]") {
		t.Fatal("unexpected completion or repeated stream summary")
	}
	_, tail, _ := strings.Cut(text, marker)
	summary := gjson.Parse(strings.TrimSpace(tail))
	if summary.Get("status").String() != "premature_eof_before_eos" || summary.Get("frames_count").Int() != 5 ||
		summary.Get("usage.completion_tokens").Int() != 7 || summary.Get("signature").String() != "sealed.v1.rest" ||
		summary.Get("signature_type").String() != "sealed" || summary.Get("content").String() != "answer" {
		t.Fatalf("partial summary lost frame metadata: %s", summary.Raw)
	}
	signature := strings.Index(text, `"signature":"sealed.v1.rest","signature_type":"sealed"`)
	stop := strings.Index(text, `"event_type":"step.stop","index":0`)
	if signature < 0 || stop < signature {
		t.Fatal("reasoning closed before its late signature type was emitted")
	}
}
