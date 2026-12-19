package interactions

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

func TestConvertInteractionsRequestToCodexWithToolMessagesDirect(t *testing.T) {
	out := ConvertInteractionsRequestToCodex("codex-test", []byte(`{"model":"codex-test","system_instruction":"be brief","input":[{"type":"user_input","content":[{"type":"text","text":"hi"}]},{"type":"thought","content":[{"type":"text","text":"thinking"}]},{"type":"function_call","name":"lookup","call_id":"call_1","arguments":{"q":"x"}},{"type":"function_result","name":"lookup","call_id":"call_1","result":{"ok":true}}],"tools":[{"type":"function","name":"lookup","parameters":{"type":"object","properties":{"q":{"type":"string"}}}}]}`), false)
	if got := gjson.GetBytes(out, "instructions").String(); got != "be brief" {
		t.Fatalf("instructions = %q, want be brief. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "input.0.content.0.text").String(); got != "hi" {
		t.Fatalf("input.0.content.0.text = %q, want hi. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "input.1.type").String(); got != "reasoning" {
		t.Fatalf("input.1.type = %q, want reasoning. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "input.2.type").String(); got != "function_call" {
		t.Fatalf("input.2.type = %q, want function_call. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "input.2.call_id").String(); got != "call_1" {
		t.Fatalf("function_call call_id = %q, want call_1. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "input.3.type").String(); got != "function_call_output" {
		t.Fatalf("input.3.type = %q, want function_call_output. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "tools.0.name").String(); got != "lookup" {
		t.Fatalf("tools.0.name = %q, want lookup. Output: %s", got, string(out))
	}
	if gjson.GetBytes(out, "contents").Exists() || gjson.GetBytes(out, "systemInstruction").Exists() {
		t.Fatalf("Codex request must not use foreign request shape. Output: %s", string(out))
	}
}

func TestConvertInteractionsRequestToCodexPreservesNonImageMediaContent(t *testing.T) {
	out := ConvertInteractionsRequestToCodex("codex-test", []byte(`{"model":"codex-test","input":[{"type":"model_output","content":[{"type":"audio","mime_type":"audio/wav","data":"UklGRg=="},{"type":"video","mime_type":"video/mp4","data":"AAAAIGZ0eXA="},{"type":"document","mime_type":"application/pdf","data":"JVBERi0="}]}]}`), false)

	if got := gjson.GetBytes(out, "input.0.role").String(); got != "assistant" {
		t.Fatalf("input.0.role = %q, want assistant. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "input.0.content.0.type").String(); got != "input_audio" {
		t.Fatalf("audio content type = %q, want input_audio. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "input.1.content.0.type").String(); got != "input_file" {
		t.Fatalf("video content type = %q, want input_file. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "input.2.content.0.type").String(); got != "input_file" {
		t.Fatalf("document content type = %q, want input_file. Output: %s", got, string(out))
	}
}

func TestConvertInteractionsRequestToCodexPreservesTopLevelThinkingLevel(t *testing.T) {
	out := ConvertInteractionsRequestToCodex("codex-test", []byte(`{"model":"codex-test","generation_config":{"thinking_level":"high"},"input":"hi"}`), true)
	if got := gjson.GetBytes(out, "reasoning.effort").String(); got != "high" {
		t.Fatalf("reasoning.effort = %q, want high. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "stream").Bool(); !got {
		t.Fatalf("stream = %v, want true. Output: %s", got, string(out))
	}
}

func TestConvertInteractionsRequestToCodexUsesBodyStream(t *testing.T) {
	out := ConvertInteractionsRequestToCodex("codex-test", []byte(`{"model":"codex-test","stream":true,"input":"hi"}`), false)
	if got := gjson.GetBytes(out, "stream").Bool(); !got {
		t.Fatalf("stream = %v, want true. Output: %s", got, string(out))
	}
}

func TestConvertInteractionsRequestToCodexFunctionDeclarations(t *testing.T) {
	out := ConvertInteractionsRequestToCodex("codex-test", []byte(`{"model":"codex-test","input":"hi","tools":[{"function_declarations":[{"name":"lookup","description":"Lookup data","parameters":{"type":"object","$schema":"http://json-schema.org/draft-07/schema#","properties":{"q":{"type":"string"}}}}]}]}`), false)
	if got := gjson.GetBytes(out, "tools.0.type").String(); got != "function" {
		t.Fatalf("tools.0.type = %q, want function. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "tools.0.name").String(); got != "lookup" {
		t.Fatalf("tools.0.name = %q, want lookup. Output: %s", got, string(out))
	}
	if gjson.GetBytes(out, "tools.0.parameters.$schema").Exists() {
		t.Fatalf("tool parameters should not keep $schema. Output: %s", string(out))
	}
}

func TestConvertCodexResponseToInteractionsNonStream(t *testing.T) {
	raw := []byte(`{"type":"response.completed","response":{"id":"resp_1","created_at":1700000000,"usage":{"input_tokens":3,"output_tokens":2},"output":[{"type":"message","content":[{"type":"output_text","text":"ok"}]},{"type":"reasoning","content":"thinking"},{"type":"function_call","call_id":"call_1","name":"lookup","arguments":"{\"q\":\"x\"}"}]}}`)
	out := ConvertCodexResponseToInteractionsNonStream(context.Background(), "codex-test", nil, nil, raw, nil)
	if got := gjson.GetBytes(out, "steps.0.content.0.text").String(); got != "ok" {
		t.Fatalf("steps.0.content.0.text = %q, want ok. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "steps.1.type").String(); got != "thought" {
		t.Fatalf("steps.1.type = %q, want thought. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "steps.2.type").String(); got != "function_call" {
		t.Fatalf("steps.2.type = %q, want function_call. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "usage.total_tokens").Int(); got != 5 {
		t.Fatalf("usage.total_tokens = %d, want 5. Output: %s", got, string(out))
	}
}

func TestConvertCodexResponseToInteractionsStream(t *testing.T) {
	var param any
	events := ConvertCodexResponseToInteractions(context.Background(), "codex-test", nil, nil, []byte(`data: {"type":"response.output_text.delta","delta":"ok"}`), &param)
	payload := findCodexInteractionsEventPayload(events, "step.delta")
	if len(payload) == 0 {
		t.Fatalf("step.delta event not found: %q", events)
	}
	if got := gjson.GetBytes(payload, "delta.text").String(); got != "ok" {
		t.Fatalf("delta.text = %q, want ok. Payload: %s", got, string(payload))
	}
}

func TestConvertCodexResponseToInteractionsStreamFunctionCallStartHasCallID(t *testing.T) {
	var param any
	events := ConvertCodexResponseToInteractions(context.Background(), "codex-test", nil, nil, []byte(`data: {"type":"response.output_item.done","item":{"type":"function_call","call_id":"call_1","name":"lookup","arguments":"{\"q\":\"x\"}"}}`), &param)
	payload := findCodexInteractionsEventPayload(events, "step.start")
	if got := gjson.GetBytes(payload, "step.call_id").String(); got != "call_1" {
		t.Fatalf("step.call_id = %q, want call_1. Payload: %s", got, string(payload))
	}
}

func TestConvertCodexResponseToInteractionsStreamCompletesAfterSteps(t *testing.T) {
	var param any
	var events [][]byte
	for _, chunk := range [][]byte{
		[]byte(`data: {"type":"response.created","response":{"id":"resp_1","model":"codex-test"}}`),
		[]byte(`data: {"type":"response.output_text.delta","delta":"我将调用工具。"}`),
		[]byte(`data: {"type":"response.output_item.done","item":{"type":"function_call","call_id":"call_1","name":"lookup","arguments":"{\"q\":\"weather\"}"},"output_index":1}`),
		[]byte(`data: {"type":"response.completed","response":{"id":"resp_1","output":[],"usage":{"input_tokens":1,"output_tokens":2,"total_tokens":3}}}`),
	} {
		events = append(events, ConvertCodexResponseToInteractions(context.Background(), "codex-test", nil, nil, chunk, &param)...)
	}

	got := strings.Join(codexInteractionsEventNames(events), ",")
	want := "interaction.created,interaction.status_update,step.start,step.delta,step.stop,step.start,step.delta,step.stop,interaction.completed,done"
	if got != want {
		t.Fatalf("events = %s, want %s", got, want)
	}
	completed := findCodexInteractionsEventPayload(events, "interaction.completed")
	if gotTokens := gjson.GetBytes(completed, "interaction.usage.total_tokens").Int(); gotTokens != 3 {
		t.Fatalf("total_tokens = %d, want 3. Payload: %s", gotTokens, string(completed))
	}
}

func findCodexInteractionsEventPayload(events [][]byte, eventType string) []byte {
	prefix := []byte("data:")
	for _, event := range events {
		eventName := codexInteractionsFrameEventName(event)
		for _, line := range bytes.Split(event, []byte("\n")) {
			line = bytes.TrimSpace(line)
			if !bytes.HasPrefix(line, prefix) {
				continue
			}
			payload := bytes.TrimSpace(line[len(prefix):])
			if codexInteractionsEventName(eventName, payload) == eventType {
				return payload
			}
		}
	}
	return nil
}

func codexInteractionsEventNames(events [][]byte) []string {
	names := make([]string, 0, len(events))
	for _, event := range events {
		eventName := codexInteractionsFrameEventName(event)
		for _, line := range bytes.Split(event, []byte("\n")) {
			line = bytes.TrimSpace(line)
			if !bytes.HasPrefix(line, []byte("data:")) {
				continue
			}
			payload := bytes.TrimSpace(line[len("data:"):])
			if name := codexInteractionsEventName(eventName, payload); name != "" {
				names = append(names, name)
			}
		}
	}
	return names
}

func codexInteractionsEventName(eventName string, payload []byte) string {
	if eventType := gjson.GetBytes(payload, "event_type").String(); eventType != "" {
		return eventType
	}
	if eventType := gjson.GetBytes(payload, "type").String(); eventType != "" {
		return eventType
	}
	return eventName
}

func codexInteractionsFrameEventName(event []byte) string {
	for _, line := range bytes.Split(event, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if bytes.HasPrefix(line, []byte("event:")) {
			return strings.TrimSpace(string(line[len("event:"):]))
		}
	}
	return ""
}

func TestConvertInteractionsRequestToCodex_OfficialToolChoice(t *testing.T) {
	cases := []struct {
		name       string
		payload    string
		wantChoice string
	}{
		{
			name:       "any maps to required",
			payload:    `{"input":"hi","generation_config":{"tool_choice":"any"}}`,
			wantChoice: `"required"`,
		},
		{
			name:       "validated degrades to auto",
			payload:    `{"input":"hi","generation_config":{"tool_choice":"validated"}}`,
			wantChoice: `"auto"`,
		},
		{
			name:       "single any maps to Responses function choice",
			payload:    `{"input":"hi","generation_config":{"tool_choice":{"allowed_tools":{"mode":"any","tools":["lookup"]}}}}`,
			wantChoice: `{"type":"function","name":"lookup"}`,
		},
		{
			name:       "single auto maps to allowed_tools auto",
			payload:    `{"input":"hi","generation_config":{"tool_choice":{"allowed_tools":{"mode":"auto","tools":["lookup"]}}}}`,
			wantChoice: `{"type":"allowed_tools","mode":"auto","tools":[{"type":"function","name":"lookup"}]}`,
		},
		{
			name:       "top-level multi any maps to allowed_tools required",
			payload:    `{"input":"hi","tools":[{"type":"function","name":"a"},{"type":"function","name":"b"}],"tool_choice":{"allowed_tools":{"mode":"any","tools":["a","b"]}}}`,
			wantChoice: `{"type":"allowed_tools","mode":"required","tools":[{"type":"function","name":"a"},{"type":"function","name":"b"}]}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out := ConvertInteractionsRequestToCodex("codex-test", []byte(tc.payload), false)
			if got := gjson.GetBytes(out, "tool_choice").Raw; got != tc.wantChoice {
				t.Fatalf("tool_choice = %s, want %s. Output: %s", got, tc.wantChoice, string(out))
			}
		})
	}

	t.Run("long mcp tool name is shortened consistently in tools and tool_choice", func(t *testing.T) {
		longName := "mcp__very_long_server_namespace_prefix_exceeding_sixty_four_bytes__run_action"
		wantName := shortenCodexToolNameIfNeeded(longName)
		payload := []byte(`{"input":"hi","tools":[{"type":"function","name":"` + longName + `","parameters":{"type":"object"}}],"generation_config":{"tool_choice":{"allowed_tools":{"mode":"any","tools":["` + longName + `"]}}}}`)
		out := ConvertInteractionsRequestToCodex("codex-test", payload, false)
		if got := gjson.GetBytes(out, "tool_choice.name").String(); got != wantName {
			t.Fatalf("tool_choice.name = %q, want %q. Output: %s", got, wantName, string(out))
		}
	})

	t.Run("native hosted tool types are preserved instead of wrapped as functions", func(t *testing.T) {
		// Direct hosted-tool choice
		payloadDirect := []byte(`{"input":"hi","tools":[{"type":"web_search"}],"tool_choice":{"type":"web_search"}}`)
		outDirect := ConvertInteractionsRequestToCodex("codex-test", payloadDirect, false)
		if got := gjson.GetBytes(outDirect, "tool_choice").Raw; got != `{"type":"web_search"}` {
			t.Fatalf("direct hosted tool_choice = %s, want web_search selector. Output: %s", got, string(outDirect))
		}

		// allowed_tools with hosted tool (required single -> direct hosted choice)
		payloadAllowedSingle := []byte(`{"input":"hi","tools":[{"type":"web_search"}],"tool_choice":{"type":"allowed_tools","mode":"required","tools":[{"type":"web_search"}]}}`)
		outAllowedSingle := ConvertInteractionsRequestToCodex("codex-test", payloadAllowedSingle, false)
		if got := gjson.GetBytes(outAllowedSingle, "tool_choice").Raw; got != `{"type":"web_search"}` {
			t.Fatalf("allowed single hosted tool_choice = %s, want web_search selector. Output: %s", got, string(outAllowedSingle))
		}

		// allowed_tools mixing hosted tool + declared function preserves BOTH tools and tool_choice
		payloadMixed := []byte(`{"input":"hi","tools":[{"type":"web_search","search_context_size":"low"},{"type":"function","name":"lookup","parameters":{"type":"object"}}],"generation_config":{"tool_choice":{"allowed_tools":{"mode":"auto","tools":["web_search","lookup"]}}}}`)
		outMixed := ConvertInteractionsRequestToCodex("codex-test", payloadMixed, false)
		toolsArr := gjson.GetBytes(outMixed, "tools").Array()
		if len(toolsArr) != 2 || toolsArr[0].Get("type").String() != "web_search" || toolsArr[0].Get("search_context_size").String() != "low" || toolsArr[1].Get("type").String() != "function" || toolsArr[1].Get("name").String() != "lookup" {
			t.Fatalf("mixed hosted+function tools = %s, want [web_search, lookup]", gjson.GetBytes(outMixed, "tools").Raw)
		}
		wantMixed := `{"type":"allowed_tools","mode":"auto","tools":[{"type":"web_search"},{"type":"function","name":"lookup"}]}`
		if got := gjson.GetBytes(outMixed, "tool_choice").Raw; got != wantMixed {
			t.Fatalf("mixed hosted+function tool_choice = %s, want %s. Output: %s", got, wantMixed, string(outMixed))
		}

		// Google-only Interactions built-in (google_search) mixed with function must not leak into Codex tools or tool_choice
		payloadGoogleMixed := []byte(`{"input":"hi","tools":[{"type":"google_search"},{"type":"function","name":"lookup","parameters":{"type":"object"}}]}`)
		outGoogleMixed := ConvertInteractionsRequestToCodex("codex-test", payloadGoogleMixed, false)
		googleTools := gjson.GetBytes(outGoogleMixed, "tools").Array()
		if len(googleTools) != 1 || googleTools[0].Get("type").String() != "function" || googleTools[0].Get("name").String() != "lookup" {
			t.Fatalf("google_search leaked into Codex tools = %s, want only [lookup]", gjson.GetBytes(outGoogleMixed, "tools").Raw)
		}

		// Whitelist referencing only Google-only built-in fails closed to none in Codex
		payloadGoogleOnlyChoice := []byte(`{"input":"hi","tools":[{"type":"google_search"},{"type":"function","name":"lookup","parameters":{"type":"object"}}],"generation_config":{"tool_choice":{"allowed_tools":{"mode":"auto","tools":["google_search"]}}}}`)
		outGoogleOnlyChoice := ConvertInteractionsRequestToCodex("codex-test", payloadGoogleOnlyChoice, false)
		if got := gjson.GetBytes(outGoogleOnlyChoice, "tool_choice").Raw; got != `"none"` {
			t.Fatalf("google_search-only whitelist tool_choice = %s, want none. Output: %s", got, string(outGoogleOnlyChoice))
		}

		// Pure Google-only built-in declaration without tool_choice must not fall back to raw tools
		payloadGoogleOnlyNoChoice := []byte(`{"input":"Search today's news","tools":[{"type":"google_search"}]}`)
		outGoogleOnlyNoChoice := ConvertInteractionsRequestToCodex("codex-test", payloadGoogleOnlyNoChoice, false)
		if gjson.GetBytes(outGoogleOnlyNoChoice, "tools").Exists() {
			t.Fatalf("pure google_search declaration must not leak into Codex tools: %s", string(outGoogleOnlyNoChoice))
		}

		// Pure Google-only built-in declaration with allowed_tools must omit tools and fail closed to none
		payloadGoogleOnlyWithChoice := []byte(`{"input":"Search today's news","tools":[{"type":"google_search"}],"generation_config":{"tool_choice":{"allowed_tools":{"mode":"any","tools":["google_search"]}}}}`)
		outGoogleOnlyWithChoice := ConvertInteractionsRequestToCodex("codex-test", payloadGoogleOnlyWithChoice, false)
		if gjson.GetBytes(outGoogleOnlyWithChoice, "tools").Exists() {
			t.Fatalf("pure google_search declaration with whitelist must not leak into Codex tools: %s", string(outGoogleOnlyWithChoice))
		}
		if got := gjson.GetBytes(outGoogleOnlyWithChoice, "tool_choice").Raw; got != `"none"` {
			t.Fatalf("pure google_search whitelist tool_choice = %s, want none. Output: %s", got, string(outGoogleOnlyWithChoice))
		}

		// Google FileSearch (file_search_store_names) must NOT be passed through to Codex, while OpenAI FileSearch (vector_store_ids) IS preserved.
		payloadGoogleFS := []byte(`{"input":"find doc","tools":[{"type":"file_search","file_search_store_names":["fileSearchStores/s1"]},{"type":"function","name":"lookup","parameters":{"type":"object"}}],"generation_config":{"tool_choice":{"allowed_tools":{"mode":"any","tools":["file_search"]}}}}`)
		outGoogleFS := ConvertInteractionsRequestToCodex("codex-test", payloadGoogleFS, false)
		fsTools := gjson.GetBytes(outGoogleFS, "tools").Array()
		if len(fsTools) != 1 || fsTools[0].Get("name").String() != "lookup" {
			t.Fatalf("Google file_search leaked into Codex tools = %s, want only [lookup]", gjson.GetBytes(outGoogleFS, "tools").Raw)
		}
		if got := gjson.GetBytes(outGoogleFS, "tool_choice").Raw; got != `"none"` {
			t.Fatalf("Google file_search whitelist tool_choice = %s, want none. Output: %s", got, string(outGoogleFS))
		}

		payloadOpenAIFS := []byte(`{"input":"find doc","tools":[{"type":"file_search","vector_store_ids":["vs_123"]}],"tool_choice":{"type":"file_search"}}`)
		outOpenAIFS := ConvertInteractionsRequestToCodex("codex-test", payloadOpenAIFS, false)
		if gjson.GetBytes(outOpenAIFS, "tools.0.type").String() != "file_search" || gjson.GetBytes(outOpenAIFS, "tools.0.vector_store_ids.0").String() != "vs_123" {
			t.Fatalf("OpenAI file_search was not preserved: %s", string(outOpenAIFS))
		}
		if got := gjson.GetBytes(outOpenAIFS, "tool_choice").Raw; got != `{"type":"file_search"}` {
			t.Fatalf("OpenAI file_search tool_choice = %s, want file_search selector", got)
		}
	})
}
