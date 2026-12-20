package responses

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

func TestResponsesToolPairingBoundaries(t *testing.T) {
	raw := []byte(`{"input":[
		{"type":"function_call_output","call_id":"a","output":"early"},
		{"type":"function_call","call_id":"a","name":"first","arguments":"{}"},
		{"type":"custom_tool_call","call_id":"b","name":"script","input":"echo"},
		{"type":"function_call_output","call_id":"a","output":"discarded"},
		{"type":"function_call_output","call_id":"other","output":"one"},
		{"type":"custom_tool_call_output","call_id":"b","output":"second"},
		{"type":"function_call_output","call_id":"other","output":"two"},
		{"type":"function_call_output","call_id":"a","output":"last"},
		{"role":"user","content":"boundary"},
		{"type":"function_call","call_id":"a","name":"later"},
		{"type":"function_call_output","call_id":"a","output":"after"}
	]}`)
	source := bytes.Clone(raw)
	got := ConvertOpenAIResponsesRequestToGemini("gemini-2.5-flash", raw, false)
	var order []string
	for _, content := range gjson.GetBytes(got, "contents").Array() {
		part := content.Get("parts.0")
		switch {
		case part.Get("functionCall").Exists():
			order = append(order, "call "+part.Get("functionCall.name").String())
		case part.Get("functionResponse").Exists():
			order = append(order, part.Get("functionResponse.name").String()+" "+part.Get("functionResponse.response.result").String())
		default:
			order = append(order, part.Get("text").String())
		}
	}
	want := []string{"first early", "call first", "first last", "call script", "script second", "unknown one", "unknown two", "boundary", "call later", "first after"}
	if !slices.Equal(order, want) || !bytes.Equal(raw, source) {
		t.Fatalf("tool pairing order or source changed: %v", order)
	}
}

func TestResponsesMessagePartsAndGenerationDefaults(t *testing.T) {
	raw := []byte(`{"instructions":"initial","input":[
		{"role":"SYSTEM","content":[{"text":"extra"},{"type":"other"}]},
		{"role":"system","content":"tail"},
		{"role":"user","content":[{"text":"one"},{"type":"output_text","text":"two"},
		{"type":"input_audio","format":"pcm16","data":"AA=="},{"type":"input_image","url":"data:,AQ=="},
		{"type":"input_audio","format":"custom","data":"Ag=="}]},
		{"role":"assistant","content":"prefill"}
	],"max_output_tokens":0,"temperature":0,"top_p":0,"stop_sequences":[],"reasoning":{"effort":" AUTO "}}`)
	result := ConvertOpenAIResponsesRequestToGemini("gemini-2.5-flash", raw, true)
	for path, want := range map[string]string{
		"systemInstruction.parts": `[{"text":"initial"},{"text":"extra"},{"text":""},{"text":"tail"}]`,
		"contents.#":              "3", "contents.0.role": `"user"`, "contents.1.role": `"model"`, "contents.2.role": `"user"`,
		"contents.2.parts.0.inline_data.mime_type": `"audio/pcm"`,
		"contents.2.parts.1.inline_data.mime_type": `"application/octet-stream"`,
		"contents.2.parts.2.inline_data.mime_type": `"audio/custom"`,
		"generationConfig":                         `{"maxOutputTokens":0,"temperature":0,"topP":0,"stopSequences":null,"thinkingConfig":{"thinkingBudget":-1}}`,
	} {
		if got := gjson.GetBytes(result, path).Raw; got != want {
			t.Errorf("%s = %q, want %q", path, got, want)
		}
	}
}

type responsesSSEContext struct{ context.Context }

func (c responsesSSEContext) Value(key any) any {
	if key == "alt" {
		return "sse"
	}
	return c.Context.Value(key)
}

func TestResponsesTerminalUsageAndMessageOrdering(t *testing.T) {
	ctx := responsesSSEContext{t.Context()}
	request := []byte(`{"request":{"model":"requested","temperature":0,"store":false,"metadata":{"tag":"fixture"}}}`)
	first := []byte(`data: {"response":{"responseId":"example","createTime":"2024-01-01T00:00:00Z","candidates":[{"content":{"parts":[{"thought":true,"text":"why","thought_signature":"sig"},{"text":"before"},{"function_call":{"name":"lookup","args":{}}},{"thought":true,"text":"ignored"},{"text":"after"}]},"finishReason":"STOP"}]}}`)
	var state any
	events := ConvertGeminiResponseToOpenAIResponses(ctx, "model", request, nil, first, &state)
	for _, event := range events {
		if kind, _ := parseSSEEvent(t, event); kind == "response.completed" {
			t.Fatal("finish preceded the executor usage tail")
		}
	}
	usage := []byte(`{"usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":2,"thoughtsTokenCount":1}}`)
	events = append(events, ConvertGeminiResponseToOpenAIResponses(ctx, "model", request, nil, usage, &state)...)
	var closedText string
	var terminal gjson.Result
	for i, event := range events {
		kind, data := parseSSEEvent(t, event)
		if data.Get("sequence_number").Int() != int64(i+1) {
			t.Fatalf("non-contiguous sequence at event %d", i)
		}
		switch kind {
		case "response.output_text.done":
			closedText = data.Get("text").String()
		case "response.completed":
			terminal = data.Get("response")
		}
	}
	if closedText != "before" || terminal.Get("output.1.content.0.text").String() != "beforeafter" ||
		terminal.Get("output.0.encrypted_content").String() != "sig" || terminal.Get("output.0.summary.0.text").String() != "why" ||
		terminal.Get("output.2.name").String() != "lookup" || terminal.Get("usage.total_tokens").Int() != 7 ||
		terminal.Get("model").String() != "requested" || terminal.Get("store").Raw != "false" || terminal.Get("temperature").Raw != "0" {
		t.Fatalf("closed text %q, terminal %s", closedText, terminal.Raw)
	}
	if tail := ConvertGeminiResponseToOpenAIResponses(ctx, "model", request, nil, []byte("[DONE]"), &state); tail == nil || len(tail) != 0 {
		t.Fatalf("post-terminal return = %#v", tail)
	}
}

func TestResponsesIncompleteVertexPrecedesUsageWait(t *testing.T) {
	ctx := responsesSSEContext{t.Context()}
	var state any
	frame := []byte(`{"candidates":[{"content":{"parts":[{"functionCall":{"name":"lookup","partialArgs":[{"jsonPath":"$.x","numberValue":1}],"willContinue":true}}]},"finishReason":"STOP"}]}`)
	events := ConvertGeminiResponseToOpenAIResponses(ctx, "model", nil, nil, frame, &state)
	if events != nil {
		t.Fatal("incomplete Vertex call must discard current events")
	}
	if err := state.(*geminiToResponsesState).VertexStreamError(); err == nil || err.Error() != "incomplete Vertex function call" {
		t.Fatalf("unexpected Vertex stream error: %v", err)
	}
	if tail := ConvertGeminiResponseToOpenAIResponses(ctx, "model", nil, nil, []byte("[DONE]"), &state); tail == nil || len(tail) != 0 {
		t.Fatal("an aborted Vertex call resumed after completion")
	}
}

const responsesEchoRequest = `{"instructions":"answer","max_output_tokens":16,"max_tool_calls":2,"parallel_tool_calls":false,
    "previous_response_id":"resp_prev","prompt_cache_key":"fixture","reasoning":{"effort":"low"},
    "safety_identifier":"fixture","service_tier":"default","store":false,"temperature":0,"text":{"format":{"type":"text"}},
    "tool_choice":"none","tools":[],"top_logprobs":1,"top_p":0.5,"truncation":"auto","user":"local","metadata":{"tag":1}}`

func TestResponsesRequestEchoAndModelFallback(t *testing.T) {
	original, translated := []byte("invalid"), []byte(responsesEchoRequest)
	frame := []byte(`{"response":{"responseId":"resp_test","modelVersion":"provider","candidates":[{"finishReason":"STOP"}]}}`)
	var state any
	events := ConvertGeminiResponseToOpenAIResponses(t.Context(), "other", original, translated, frame, &state)
	if len(events) != 3 {
		t.Fatalf("expected created, in_progress and completed, got %d events", len(events))
	}
	kind, payload := parseSSEEvent(t, events[2])
	stream := payload.Get("response")
	syncResponse := gjson.ParseBytes(ConvertGeminiResponseToOpenAIResponsesNonStream(t.Context(), "other", original, translated, frame, nil))
	if kind != "response.completed" || stream.Get("model").Exists() || syncResponse.Get("model").String() != "provider" {
		t.Fatalf("model fallback changed: %s / %s", stream.Raw, syncResponse.Raw)
	}
	for _, resp := range []gjson.Result{stream, syncResponse} {
		if resp.Get("output").Exists() || resp.Get("id").String() != "resp_test" {
			t.Fatalf("unexpected empty response shape: %s", resp.Raw)
		}
		gjson.ParseBytes(translated).ForEach(func(key, value gjson.Result) bool {
			if got := resp.Get(key.String()).Raw; got != value.Raw {
				t.Errorf("echo %q = %s, want %s", key.String(), got, value.Raw)
			}
			return true
		})
	}
}

func TestResponsesTerminalFlushesPendingCallsInIndexOrder(t *testing.T) {
	var args strings.Builder
	args.WriteString(`{"input":"echo"}`)
	var state any = &geminiToResponsesState{
		Started: true, ResponseID: "resp_test", NextIndex: 4,
		FuncArgsBuf: map[int]*strings.Builder{3: &args, 0: nil, 2: nil},
		FuncNames:   map[int]string{3: "script", 0: "lookup", 2: "previous"},
		FuncCallIDs: map[int]string{3: "c", 0: "a", 2: "b"},
		FuncDone:    map[int]bool{2: true},
	}
	req := []byte(`{"tools":[{"type":"custom","name":"script"}]}`)
	events := ConvertGeminiResponseToOpenAIResponses(t.Context(), "model", req, nil, []byte("data: [DONE]"), &state)
	if len(events) != 5 {
		t.Fatalf("expected two pending calls and one terminal event, got %d events", len(events))
	}
	for i, want := range []struct {
		kind  string
		index int64
	}{
		{"response.function_call_arguments.done", 0}, {"response.output_item.done", 0},
		{"response.custom_tool_call_input.done", 3}, {"response.output_item.done", 3},
	} {
		kind, data := parseSSEEvent(t, events[i])
		if kind != want.kind || data.Get("output_index").Int() != want.index {
			t.Errorf("event %d = %s", i, data.Raw)
		}
	}
	kind, terminal := parseSSEEvent(t, events[4])
	output := terminal.Get("response.output")
	if kind != "response.completed" || output.Get("#").Int() != 3 || output.Get("0.arguments").String() != "{}" ||
		output.Get("1.call_id").String() != "b" || output.Get("2.input").String() != "echo" {
		t.Fatalf("unexpected completed tool sequence: %s", terminal.Raw)
	}
}

func BenchmarkGeminiResponsesStream(b *testing.B) {
	for _, tc := range []struct {
		name, part string
		request    string
		count      int
	}{
		{"text", `{"text":"hello"}`, "", 1},
		{"request_echo", `{"text":"hello"}`, responsesEchoRequest, 1},
		{"many_text_chunks", `{"text":"hello"}`, "", 128},
		{"reasoning", `{"thought":true,"text":"note"},{"text":"answer"}`, "", 1},
		{"tool", `{"functionCall":{"name":"lookup","args":{"n":17}}}`, "", 1},
		{"mixed", `{"text":"hello"},{"functionCall":{"name":"lookup","args":{"n":17}}}`, "", 8},
		{"large_text", fmt.Sprintf(`{"text":"%s"}`, strings.Repeat("x", 32<<10)), "", 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			ctx := b.Context()
			request := []byte(tc.request)
			frame := []byte(`{"responseId":"fixture","createTime":"2024-01-01T00:00:00Z","candidates":[{"content":{"parts":[` + tc.part + `]}}]}`)
			terminal := []byte(`{"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":2}}`)
			b.ReportAllocs()
			for b.Loop() {
				var state any
				for range tc.count {
					ConvertGeminiResponseToOpenAIResponses(ctx, "gemini", request, nil, frame, &state)
				}
				ConvertGeminiResponseToOpenAIResponses(ctx, "gemini", request, nil, terminal, &state)
			}
		})
	}
}
