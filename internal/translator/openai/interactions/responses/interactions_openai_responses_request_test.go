package responses

import (
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

func TestConvertOpenAIResponsesRequestToInteractions(t *testing.T) {
	raw := []byte(`{
		"model":"gpt-test",
		"instructions":"be brief",
		"input":[
			{"type":"message","role":"user","content":[{"type":"input_text","text":"hi"},{"type":"input_image","image_url":"data:image/png;base64,aGVsbG8="}]},
			{"type":"function_call","name":"lookup","call_id":"call_1","arguments":"{\"q\":\"x\"}"},
			{"type":"function_call_output","call_id":"call_1","output":{"ok":true}}
		],
		"tools":[{"type":"function","name":"lookup","parameters":{"type":"object"}}],
		"tool_choice":"auto",
		"reasoning":{"effort":"high","summary":"auto"},
		"response_format":{"type":"json_object"},
		"stream":true
	}`)
	out := ConvertOpenAIResponsesRequestToInteractions("gpt-test", raw, true)
	if got := gjson.GetBytes(out, "input.0.type").String(); got != "user_input" {
		t.Fatalf("input.0.type = %q, want user_input. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "input.0.content.0.type").String(); got != "text" {
		t.Fatalf("content.0.type = %q, want text. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "input.0.content.0.text").String(); got != "hi" {
		t.Fatalf("input text = %q, want hi. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "input.0.content.1.mime_type").String(); got != "image/png" {
		t.Fatalf("image mime_type = %q, want image/png. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "input.1.call_id").String(); got != "call_1" {
		t.Fatalf("function call_id = %q, want call_1. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "input.2.type").String(); got != "function_result" {
		t.Fatalf("function result type = %q, want function_result. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "input.2.name").String(); got != "lookup" {
		t.Fatalf("function result name = %q, want lookup. Output: %s", got, string(out))
	}
	sys := gjson.GetBytes(out, "system_instruction")
	if sys.Type != gjson.String {
		t.Fatalf("system_instruction type = %v, want string. Output: %s", sys.Type, string(out))
	}
	if got := sys.String(); got != "be brief" {
		t.Fatalf("system_instruction = %q, want be brief. Output: %s", got, string(out))
	}
	if gjson.GetBytes(out, "system_instruction.parts").Exists() {
		t.Fatalf("system_instruction.parts should not be forwarded. Output: %s", string(out))
	}
	if got := gjson.GetBytes(out, "generation_config.thinking_level").String(); got != "high" {
		t.Fatalf("thinking_level = %q, want high. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "tools.0.name").String(); got != "lookup" {
		t.Fatalf("tool name = %q, want lookup. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "generation_config.tool_choice").String(); got != "auto" {
		t.Fatalf("tool_choice = %q, want auto. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "response_format.type").String(); got != "json_object" {
		t.Fatalf("response_format.type = %q, want json_object. Output: %s", got, string(out))
	}
}

func TestConvertOpenAIResponsesRequestToInteractionsPreservesRequestStream(t *testing.T) {
	out := ConvertOpenAIResponsesRequestToInteractions("gpt-test", []byte(`{"model":"gpt-test","input":"hi","stream":true}`), false)
	if got := gjson.GetBytes(out, "stream").Bool(); !got {
		t.Fatalf("stream = %v, want true. Output: %s", got, string(out))
	}

	out = ConvertOpenAIResponsesRequestToInteractions("gpt-test", []byte(`{"model":"gpt-test","input":"hi","stream":false}`), true)
	if got := gjson.GetBytes(out, "stream").Bool(); got {
		t.Fatalf("stream = %v, want false. Output: %s", got, string(out))
	}
}

func TestConvertOpenAIResponsesRequestToInteractionsPreservesPreviousResponseID(t *testing.T) {
	out := ConvertOpenAIResponsesRequestToInteractions("gpt-test", []byte(`{"model":"gpt-test","input":"hi","previous_response_id":"resp_123"}`), false)
	if got := gjson.GetBytes(out, "previous_interaction_id").String(); got != "resp_123" {
		t.Fatalf("previous_interaction_id = %q, want resp_123. Output: %s", got, string(out))
	}
}

func TestConvertInteractionsRequestToOpenAIResponsesWithToolMessages(t *testing.T) {
	raw := []byte(`{"model":"gpt-test","input":[{"type":"user_input","content":[{"type":"text","text":"hi"}]},{"type":"function_call","name":"lookup","call_id":"call_1","arguments":{"q":"x"}},{"type":"function_result","name":"lookup","call_id":"call_1","result":{"ok":true}}]}`)
	out := ConvertInteractionsRequestToOpenAIResponses("gpt-test", raw, false)

	foundFunctionCall := false
	foundFunctionOutput := false
	gjson.GetBytes(out, "input").ForEach(func(_, item gjson.Result) bool {
		if item.Get("type").String() == "function_call" {
			foundFunctionCall = true
			if item.Get("name").String() != "lookup" {
				t.Fatalf("name = %q, want lookup", item.Get("name").String())
			}
		}
		if item.Get("type").String() == "function_call_output" {
			foundFunctionOutput = true
		}
		return true
	})
	if !foundFunctionCall {
		t.Fatal("function_call input not found")
	}
	if !foundFunctionOutput {
		t.Fatal("function_call_output input not found")
	}
}

func TestConvertInteractionsRequestToOpenAIResponsesPreservesStringSystemAndThinkingConfig(t *testing.T) {
	raw := []byte(`{"model":"gpt-test","system_instruction":"You are a helpful assistant.","input":[{"type":"user_input","content":[{"type":"text","text":"hi"}]}],"tools":[{"name":"lookup","type":"function","parameters":{"type":"object"}}],"generation_config":{"tool_choice":"auto","thinking_level":"high","thinking_summaries":"auto"},"stream":true}`)
	out := ConvertInteractionsRequestToOpenAIResponses("gpt-test", raw, true)
	if got := gjson.GetBytes(out, "instructions").String(); got != "You are a helpful assistant." {
		t.Fatalf("instructions = %q, want system instruction. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "tool_choice").String(); got != "auto" {
		t.Fatalf("tool_choice = %q, want auto. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "reasoning.effort").String(); got != "high" {
		t.Fatalf("reasoning.effort = %q, want high. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "reasoning.summary").String(); got != "auto" {
		t.Fatalf("reasoning.summary = %q, want auto. Output: %s", got, string(out))
	}
}

func TestConvertInteractionsRequestToOpenAIResponsesPreservesInteractionStream(t *testing.T) {
	out := ConvertInteractionsRequestToOpenAIResponses("gpt-test", []byte(`{"model":"gpt-test","input":"hi","stream":true}`), false)
	if got := gjson.GetBytes(out, "stream").Bool(); !got {
		t.Fatalf("stream = %v, want true. Output: %s", got, string(out))
	}
}

func TestConvertInteractionsRequestToOpenAIResponsesPreservesPreviousInteractionID(t *testing.T) {
	out := ConvertInteractionsRequestToOpenAIResponses("gpt-test", []byte(`{"model":"gpt-test","input":"hi","previous_interaction_id":"interaction_123"}`), false)
	if got := gjson.GetBytes(out, "previous_response_id").String(); got != "interaction_123" {
		t.Fatalf("previous_response_id = %q, want interaction_123. Output: %s", got, string(out))
	}
}

func TestConvertInteractionsRequestToOpenAIResponsesPreservesToolCallID(t *testing.T) {
	out := ConvertInteractionsRequestToOpenAIResponses("gpt-test", []byte(`{"model":"gpt-test","input":[{"type":"function_call","name":"lookup","call_id":"call_gateway","arguments":{"q":"x"}},{"type":"function_result","name":"lookup","call_id":"call_gateway","result":{"ok":true}}]}`), false)

	foundFunctionCall := false
	foundFunctionOutput := false
	gjson.GetBytes(out, "input").ForEach(func(_, item gjson.Result) bool {
		switch item.Get("type").String() {
		case "function_call":
			foundFunctionCall = true
			if got := item.Get("call_id").String(); got != "call_gateway" {
				t.Fatalf("function_call call_id = %q, want call_gateway. Output: %s", got, string(out))
			}
		case "function_call_output":
			foundFunctionOutput = true
			if got := item.Get("call_id").String(); got != "call_gateway" {
				t.Fatalf("function_call_output call_id = %q, want call_gateway. Output: %s", got, string(out))
			}
		}
		return true
	})
	if !foundFunctionCall {
		t.Fatal("function_call input not found")
	}
	if !foundFunctionOutput {
		t.Fatal("function_call_output input not found")
	}
}

func TestConvertInteractionsRequestToOpenAIResponsesConvertsSimpleTools(t *testing.T) {
	out := ConvertInteractionsRequestToOpenAIResponses("gpt-test", []byte(`{"model":"gpt-test","tools":[{"name":"lookup","description":"Find data","parameters":{"type":"object","properties":{"q":{"type":"string"}}}}],"input":"hi"}`), false)
	if got := gjson.GetBytes(out, "tools.0.type").String(); got != "function" {
		t.Fatalf("tools.0.type = %q, want function. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "tools.0.name").String(); got != "lookup" {
		t.Fatalf("tools.0.name = %q, want lookup. Output: %s", got, string(out))
	}
	if gjson.GetBytes(out, "tools.0.function").Exists() {
		t.Fatalf("tools.0.function should not be forwarded. Output: %s", string(out))
	}
	if got := gjson.GetBytes(out, "tools.0.parameters.properties.q.type").String(); got != "string" {
		t.Fatalf("tools.0.parameters.properties.q.type = %q, want string. Output: %s", got, string(out))
	}
}

func TestConvertInteractionsRequestToOpenAIResponsesConvertsFunctionDeclarationsTools(t *testing.T) {
	out := ConvertInteractionsRequestToOpenAIResponses("gpt-test", []byte(`{"model":"gpt-test","tools":[{"function_declarations":[{"name":"lookup","description":"Find data","parameters":{"type":"object","properties":{"q":{"type":"string"}}}}]}],"input":"hi"}`), false)
	if got := gjson.GetBytes(out, "tools.0.type").String(); got != "function" {
		t.Fatalf("tools.0.type = %q, want function. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "tools.0.name").String(); got != "lookup" {
		t.Fatalf("tools.0.name = %q, want lookup. Output: %s", got, string(out))
	}
	if gjson.GetBytes(out, "tools.0.function_declarations").Exists() {
		t.Fatalf("tools.0.function_declarations should not be forwarded. Output: %s", string(out))
	}
}

func TestConvertInteractionsRequestToOpenAIResponsesWithImageContent(t *testing.T) {
	raw := []byte(`{"model":"gpt-test","input":[{"type":"user_input","content":[{"type":"text","text":"describe"},{"type":"image","mime_type":"image/png","data":"aGVsbG8="}]}]}`)
	out := ConvertInteractionsRequestToOpenAIResponses("gpt-test", raw, false)
	if got := gjson.GetBytes(out, "input.0.content.1.type").String(); got != "input_image" {
		t.Fatalf("content.1.type = %q, want input_image", got)
	}
	if got := gjson.GetBytes(out, "input.0.content.1.image_url").String(); got != "data:image/png;base64,aGVsbG8=" {
		t.Fatalf("image_url = %q, want data URL", got)
	}
}

func TestConvertInteractionsRequestToOpenAIResponsesPreservesNonImageMediaContent(t *testing.T) {
	out := ConvertInteractionsRequestToOpenAIResponses("gpt-test", []byte(`{"model":"gpt-test","input":[{"type":"model_output","content":[{"type":"audio","mime_type":"audio/wav","data":"UklGRg=="},{"type":"video","mime_type":"video/mp4","data":"AAAAIGZ0eXA="},{"type":"document","mime_type":"application/pdf","data":"JVBERi0="}]}]}`), false)

	if got := gjson.GetBytes(out, "input.0.content.0.type").String(); got != "output_text" {
		t.Fatalf("audio fallback type = %q, want output_text. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "input.0.content.1.type").String(); got != "output_file" {
		t.Fatalf("video type = %q, want output_file. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "input.0.content.2.type").String(); got != "output_file" {
		t.Fatalf("document type = %q, want output_file. Output: %s", got, string(out))
	}
	if gjson.GetBytes(out, "input.0.content.#(type==\"output_image\")").Exists() {
		t.Fatalf("non-image media must not be converted to output_image. Output: %s", string(out))
	}
}

func TestConvertInteractionsRequestToOpenAIResponsesWithAssistantTextContent(t *testing.T) {
	raw := []byte(`{"model":"gpt-test","input":[{"type":"model_output","content":[{"type":"text","text":"hello"}]}]}`)
	out := ConvertInteractionsRequestToOpenAIResponses("gpt-test", raw, false)
	if got := gjson.GetBytes(out, "input.0.content.0.type").String(); got != "output_text" {
		t.Fatalf("content.0.type = %q, want output_text", got)
	}
	if got := gjson.GetBytes(out, "input.0.content.0.text").String(); got != "hello" {
		t.Fatalf("content.0.text = %q, want hello", got)
	}
}

func TestConvertInteractionsRequestToOpenAIResponsesWithUserObjectContent(t *testing.T) {
	raw := []byte(`{"model":"gpt-test","input":[{"type":"user_input","content":[{"type":"text","text":"hi"}]}]}`)
	out := ConvertInteractionsRequestToOpenAIResponses("gpt-test", raw, false)
	if got := gjson.GetBytes(out, "input.0.content.0.type").String(); got != "input_text" {
		t.Fatalf("content.0.type = %q, want input_text", got)
	}
	if got := gjson.GetBytes(out, "input.0.content.0.text").String(); got != "hi" {
		t.Fatalf("content.0.text = %q, want hi", got)
	}
}

func TestConvertInteractionsRequestToOpenAIResponsesWithStringFunctionArguments(t *testing.T) {
	raw := []byte(`{"model":"gpt-test","input":[{"type":"function_call","name":"lookup","call_id":"call_1","arguments":{"q":"x"}},{"type":"function_result","name":"lookup","call_id":"call_1","result":{"ok":true}}]}`)
	out := ConvertInteractionsRequestToOpenAIResponses("gpt-test", raw, false)

	found := false
	gjson.GetBytes(out, "input").ForEach(func(_, item gjson.Result) bool {
		if item.Get("type").String() == "function_call" {
			found = true
			if item.Get("arguments").Type != gjson.String {
				t.Fatalf("arguments should be string, got %v", item.Get("arguments").Type)
			}
			if got := item.Get("arguments").String(); got != `{"q":"x"}` {
				t.Fatalf("arguments = %q, want {\"q\":\"x\"}", got)
			}
		}
		return true
	})
	if !found {
		t.Fatal("function_call input not found")
	}
}

func TestConvertInteractionsRequestToOpenAIResponsesPreservesExpressibleFields(t *testing.T) {
	out := ConvertInteractionsRequestToOpenAIResponses("gpt-test", []byte(`{"model":"gpt-test","tool_choice":{"type":"function","function":{"name":"lookup"}},"response_modalities":["text","image"],"service_tier":"priority","store":true,"background":true,"webhook_config":{"url":"https://example.com"},"input":"hi"}`), false)
	if got := gjson.GetBytes(out, "tool_choice.type").String(); got != "function" {
		t.Fatalf("tool_choice.type = %q, want function. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "tool_choice.name").String(); got != "lookup" {
		t.Fatalf("tool_choice.name = %q, want lookup. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "modalities.0").String(); got != "text" {
		t.Fatalf("modalities.0 = %q, want text. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "modalities.1").String(); got != "image" {
		t.Fatalf("modalities.1 = %q, want image. Output: %s", got, string(out))
	}
	if got := gjson.GetBytes(out, "service_tier").String(); got != "priority" {
		t.Fatalf("service_tier = %q, want priority. Output: %s", got, string(out))
	}
	for _, path := range []string{"store", "background", "webhook_config"} {
		if gjson.GetBytes(out, path).Exists() {
			t.Fatalf("%s should not be forwarded. Output: %s", path, string(out))
		}
	}
}

func TestConvertOpenAIResponsesRequestToInteractions_StopSequences(t *testing.T) {
	tests := []struct {
		name    string
		model   string
		payload string
		want    []string
	}{
		{
			name:    "single string stop normalized to array",
			model:   "gemini-4-neon",
			payload: `{"model":"gemini-4-neon","input":"hi","stop":"END"}`,
			want:    []string{"END"},
		},
		{
			name:    "whitespace and newline stop sequences preserved verbatim",
			model:   "gemini-4-neon",
			payload: `{"model":"gemini-4-neon","input":"hi","stop":["\n\n"," ","END"]}`,
			want:    []string{"\n\n", " ", "END"},
		},
		{
			name:    "mixed array filters non-strings and empty strings",
			model:   "gemini-4-neon",
			payload: `{"model":"gemini-4-neon","input":"hi","stop":["",123,"STOP",null,"DONE"]}`,
			want:    []string{"STOP", "DONE"},
		},
		{
			name:    "stop_sequences array accepted when stop absent",
			model:   "gemini-4-neon",
			payload: `{"model":"gemini-4-neon","input":"hi","stop_sequences":["HALT","\n"]}`,
			want:    []string{"HALT", "\n"},
		},
		{
			name:    "stop_sequences single string normalized to array",
			model:   "gemini-4-neon",
			payload: `{"model":"gemini-4-neon","input":"hi","stop_sequences":"HALT"}`,
			want:    []string{"HALT"},
		},
		{
			name:    "stop takes precedence over stop_sequences without merging",
			model:   "gemini-4-neon",
			payload: `{"model":"gemini-4-neon","input":"hi","stop":["PRIMARY"],"stop_sequences":["FALLBACK"]}`,
			want:    []string{"PRIMARY"},
		},
		{
			name:    "null or empty stop falls back to stop_sequences",
			model:   "gemini-4-neon",
			payload: `{"model":"gemini-4-neon","input":"hi","stop":null,"stop_sequences":["FALLBACK"]}`,
			want:    []string{"FALLBACK"},
		},
		{
			name:    "empty stop array falls back to stop_sequences",
			model:   "gemini-4-neon",
			payload: `{"model":"gemini-4-neon","input":"hi","stop":[""],"stop_sequences":["FALLBACK"]}`,
			want:    []string{"FALLBACK"},
		},
		{
			name:    "invalid stop and absent stop_sequences omits generation_config.stop_sequences",
			model:   "gemini-4-neon",
			payload: `{"model":"gemini-4-neon","input":"hi","stop":123}`,
			want:    nil,
		},
		{
			name:    "antigravity strips stop_sequences",
			model:   "antigravity-preview-05-2026",
			payload: `{"model":"antigravity-preview-05-2026","input":"hi","stop_sequences":["END"]}`,
			want:    nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out := ConvertOpenAIResponsesRequestToInteractions(tt.model, []byte(tt.payload), false)
			gotNode := gjson.GetBytes(out, "generation_config.stop_sequences")
			if len(tt.want) == 0 {
				if gotNode.Exists() {
					t.Fatalf("generation_config.stop_sequences = %s, want omitted. Output: %s", gotNode.Raw, string(out))
				}
				return
			}
			if !gotNode.IsArray() {
				t.Fatalf("generation_config.stop_sequences = %s (type=%s), want JSON array. Output: %s", gotNode.Raw, gotNode.Type, string(out))
			}
			arr := gotNode.Array()
			if len(arr) != len(tt.want) {
				t.Fatalf("stop_sequences len = %d, want %d. Output: %s", len(arr), len(tt.want), string(out))
			}
			for i, want := range tt.want {
				if arr[i].String() != want {
					t.Fatalf("stop_sequences[%d] = %q, want %q", i, arr[i].String(), want)
				}
			}
		})
	}
}

func TestConvertOpenAIResponsesRequestToInteractions_MultimodalToolOutput(t *testing.T) {
	t.Run("function_call_output converts multimodal parts to official Interactions content blocks", func(t *testing.T) {
		payload := []byte(`{
			"model": "gemini-4-neon",
			"input": [
				{"type": "function_call", "call_id": "call_1", "name": "view_image", "arguments": "{}"},
				{
					"type": "function_call_output",
					"call_id": "call_1",
					"output": [
						{"type": "input_text", "text": "screenshot"},
						{"type": "input_image", "image_url": "data:image/png;base64,iVBORw0KGgo="},
						{"type": "input_image", "image_url": "https://example.com/a.png"},
						{"type": "input_file", "filename": "doc.pdf", "file_data": "data:application/pdf;base64,JVBERi0="},
						{"type": "input_file", "file_url": "https://example.com/doc.pdf"},
						{"type": "input_audio", "input_audio": {"data": "UklGRg==", "format": "wav"}},
						{"type": "input_file", "file_id": "file_only_id"},
						{"type": "image", "mime_type": "image/webp", "data": "UklGRg=="},
						"plain note",
						{"meta": 42}
					]
				}
			]
		}`)
		out := ConvertOpenAIResponsesRequestToInteractions("gemini-4-neon", payload, false)
		items := gjson.GetBytes(out, "input.1.result").Array()
		if len(items) != 10 {
			t.Fatalf("result len = %d, want 10. Output: %s", len(items), string(out))
		}
		if items[0].Get("type").String() != "text" || items[0].Get("text").String() != "screenshot" {
			t.Fatalf("items[0] = %s, want text block", items[0].Raw)
		}
		if items[1].Get("type").String() != "image" || items[1].Get("mime_type").String() != "image/png" || items[1].Get("data").String() != "iVBORw0KGgo=" {
			t.Fatalf("items[1] = %s, want inline image block", items[1].Raw)
		}
		if items[2].Get("type").String() != "image" || items[2].Get("uri").String() != "https://example.com/a.png" || items[2].Get("image_url").Exists() {
			t.Fatalf("items[2] = %s, want image block with official uri field", items[2].Raw)
		}
		if items[3].Get("type").String() != "document" || items[3].Get("mime_type").String() != "application/pdf" || items[3].Get("data").String() != "JVBERi0=" {
			t.Fatalf("items[3] = %s, want inline document block", items[3].Raw)
		}
		if items[4].Get("type").String() != "document" || items[4].Get("uri").String() != "https://example.com/doc.pdf" || items[4].Get("file_url").Exists() {
			t.Fatalf("items[4] = %s, want document block with official uri field", items[4].Raw)
		}
		if items[5].Get("type").String() != "audio" || items[5].Get("mime_type").String() != "audio/wav" || items[5].Get("data").String() != "UklGRg==" {
			t.Fatalf("items[5] = %s, want inline audio block", items[5].Raw)
		}
		if items[6].Get("type").String() != "text" || !strings.Contains(items[6].Get("text").String(), "file_only_id") {
			t.Fatalf("items[6] = %s, want informative text fallback for unconvertible file_id", items[6].Raw)
		}
		if items[7].Get("type").String() != "image" || items[7].Get("mime_type").String() != "image/webp" || items[7].Get("data").String() != "UklGRg==" {
			t.Fatalf("items[7] = %s, want existing Interactions image block preserved", items[7].Raw)
		}
		if items[8].Get("type").String() != "text" || items[8].Get("text").String() != "plain note" {
			t.Fatalf("items[8] = %s, want string converted to text block", items[8].Raw)
		}
		if items[9].Get("type").String() != "text" || items[9].Get("text").String() != `{"meta": 42}` {
			t.Fatalf("items[9] = %s, want mixed object serialized as text block", items[9].Raw)
		}
	})

	t.Run("custom_tool_call_output also converts multimodal parts", func(t *testing.T) {
		payload := []byte(`{
			"model": "gemini-4-neon",
			"input": [
				{"type": "custom_tool_call", "call_id": "call_c1", "name": "capture", "input": "screen"},
				{"type": "custom_tool_call_output", "call_id": "call_c1", "output": [{"type": "input_image", "image_url": "data:image/jpeg;base64,/9j/"}]}
			]
		}`)
		out := ConvertOpenAIResponsesRequestToInteractions("gemini-4-neon", payload, false)
		part := gjson.GetBytes(out, "input.1.result.0")
		if part.Get("type").String() != "image" || part.Get("mime_type").String() != "image/jpeg" || part.Get("data").String() != "/9j/" {
			t.Fatalf("custom_tool_call_output result.0 = %s, want inline jpeg image", part.Raw)
		}
	})

	t.Run("ordinary data arrays strings and objects stay unchanged", func(t *testing.T) {
		payload := []byte(`{
			"model": "gemini-4-neon",
			"input": [
				{"type": "function_call", "call_id": "c1", "name": "list", "arguments": "{}"},
				{"type": "function_call_output", "call_id": "c1", "output": [{"id": 1, "text": "keep-raw"}]},
				{"type": "function_call", "call_id": "c2", "name": "nums", "arguments": "{}"},
				{"type": "function_call_output", "call_id": "c2", "output": [1, 2, 3]},
				{"type": "function_call", "call_id": "c3", "name": "plain", "arguments": "{}"},
				{"type": "function_call_output", "call_id": "c3", "output": "ok"}
			]
		}`)
		out := ConvertOpenAIResponsesRequestToInteractions("gemini-4-neon", payload, false)
		if got := gjson.GetBytes(out, "input.1.result.0.id").Int(); got != 1 {
			t.Fatalf("ordinary object array was mutated: %s", gjson.GetBytes(out, "input.1.result").Raw)
		}
		if got := gjson.GetBytes(out, "input.3.result").Raw; got != "[1, 2, 3]" {
			t.Fatalf("primitive array = %s, want [1, 2, 3]", got)
		}
		if got := gjson.GetBytes(out, "input.5.result").String(); got != "ok" {
			t.Fatalf("plain string = %q, want ok", got)
		}
	})

	t.Run("official Responses audio_url pcm format and non-base64 fallbacks", func(t *testing.T) {
		payload := []byte(`{
			"model": "gemini-4-neon",
			"input": [
				{"type": "function_call", "call_id": "call_2", "name": "inspect", "arguments": "{}"},
				{
					"type": "function_call_output",
					"call_id": "call_2",
					"output": [
						{"type": "input_audio", "audio_url": "data:audio/wav;base64,UklGRg=="},
						{"type": "input_audio", "audio_url": "data:audio/pcm;base64,AAAA", "format": {"type": "audio/pcm", "sample_rate": 16000}},
						{"type": "input_audio", "file_id": "file_aud_1"},
						{"type": "input_audio", "audio_url": "data:audio/wav;base64,"},
						{"type": "input_image", "image_url": "data:image/png;base64,"},
						{"type": "document", "data": {"title": "Spec"}}
					]
				}
			]
		}`)
		out := ConvertOpenAIResponsesRequestToInteractions("gemini-4-neon", payload, false)
		items := gjson.GetBytes(out, "input.1.result").Array()
		if len(items) != 6 {
			t.Fatalf("result len = %d, want 6. Output: %s", len(items), string(out))
		}
		if items[0].Get("type").String() != "audio" || items[0].Get("mime_type").String() != "audio/wav" || items[0].Get("data").String() != "UklGRg==" {
			t.Fatalf("items[0] = %s, want official audio_url wav block", items[0].Raw)
		}
		if items[1].Get("type").String() != "audio" || items[1].Get("mime_type").String() != "audio/l16" || items[1].Get("channels").Int() != 1 || items[1].Get("sample_rate").Int() != 16000 || items[1].Get("data").String() != "AAAA" {
			t.Fatalf("items[1] = %s, want audio/l16 raw PCM block with sample_rate=16000 channels=1", items[1].Raw)
		}
		if items[2].Get("type").String() != "text" || items[2].Get("text").String() != "[input_audio: file_id=file_aud_1]" {
			t.Fatalf("items[2] = %s, want compact file_id placeholder", items[2].Raw)
		}
		if items[3].Get("type").String() != "text" || items[3].Get("text").String() != "[unconvertible input_audio]" {
			t.Fatalf("items[3] = %s, want compact unconvertible placeholder without raw base64", items[3].Raw)
		}
		if items[4].Get("type").String() != "text" || items[4].Get("text").String() != "[unconvertible input_image]" {
			t.Fatalf("items[4] = %s, want compact unconvertible image placeholder", items[4].Raw)
		}
		if items[5].Get("type").String() != "text" {
			t.Fatalf("items[5] = %s, want text fallback for non-string document data object", items[5].Raw)
		}
	})
}

func TestConvertOpenAIResponsesRequestToInteractions_DanglingAndValidRefs_Issue9166(t *testing.T) {
	validSchema := `{"type":"object","properties":{"item":{"$ref":"#/$defs/Item"}},"$defs":{"Item":{"type":"object","properties":{"id":{"type":"string"}}}}}`
	payload := []byte(`{
		"model": "gemini-3.8-flash",
		"input": "hi",
		"tools": [
			{
				"type": "function",
				"name": "mcp__codex_app__automation_update",
				"description": "Manage automations",
				"parameters": {
					"type": "object",
					"properties": {},
					"oneOf": [
						{ "$ref": "#/$defs/__schema0" },
						{ "$ref": "#/$defs/__schema3" }
					],
					"$defs": {}
				}
			},
			{
				"type": "function",
				"name": "valid_ref_tool",
				"description": "Uses valid local refs",
				"parameters": ` + validSchema + `
			}
		]
	}`)

	out := ConvertOpenAIResponsesRequestToInteractions("gemini-3.8-flash", payload, false)

	brokenParams := gjson.GetBytes(out, "tools.0.parameters")
	if brokenParams.Get("type").String() != "object" || !brokenParams.Get("properties").IsObject() {
		t.Fatalf("broken tool parameters lost base object: %s", brokenParams.Raw)
	}
	if brokenParams.Get("oneOf").Exists() || brokenParams.Get("$defs").Exists() {
		t.Fatalf("dangling oneOf/$defs leaked to Interactions: %s", brokenParams.Raw)
	}

	validParams := gjson.GetBytes(out, "tools.1.parameters")
	if validParams.Raw != validSchema {
		t.Fatalf("valid local $ref/$defs mutated:\ngot:  %s\nwant: %s", validParams.Raw, validSchema)
	}
}

func TestOpenAIResponsesInteractionsToolChoiceOfficialSpec(t *testing.T) {
	t.Run("Responses required custom and allowed_tools emit official Interactions ToolChoiceConfig", func(t *testing.T) {
		reqReq := []byte(`{"model":"gemini-4-neon","input":"hi","tool_choice":"required"}`)
		outReq := ConvertOpenAIResponsesRequestToInteractions("gemini-4-neon", reqReq, false)
		if got := gjson.GetBytes(outReq, "generation_config.tool_choice").String(); got != "any" {
			t.Fatalf("required -> %q, want any. Output: %s", got, string(outReq))
		}

		reqCustom := []byte(`{"model":"gemini-4-neon","input":"hi","tool_choice":{"type":"custom","name":"exec","namespace":"functions"}}`)
		outCustom := ConvertOpenAIResponsesRequestToInteractions("gemini-4-neon", reqCustom, false)
		if got := gjson.GetBytes(outCustom, "generation_config.tool_choice").Raw; got != `{"allowed_tools":{"mode":"any","tools":["functions__exec"]}}` {
			t.Fatalf("custom tool_choice = %s, want official allowed_tools", got)
		}

		reqAllowed := []byte(`{"model":"devin/swe-2","input":"hi","tool_choice":{"type":"allowed_tools","mode":"required","tools":[{"type":"function","name":"automation_update","namespace":"mcp__codex_app"},{"type":"function","name":"search"}]}}`)
		outAllowed := ConvertOpenAIResponsesRequestToInteractions("devin/swe-2", reqAllowed, false)
		if got := gjson.GetBytes(outAllowed, "generation_config.tool_choice").Raw; got != `{"allowed_tools":{"mode":"any","tools":["search"]}}` {
			t.Fatalf("devin filtered allowed_tools = %s, want only search", got)
		}

		// Collision: top-level ops__read beats namespace child ops.read; whitelist referencing ops.read must fail closed to "none".
		reqCollision := []byte(`{
			"model": "gemini-4-neon",
			"input": "hi",
			"tools": [
				{"type": "function", "name": "ops__read", "parameters": {"type": "object"}},
				{"type": "namespace", "name": "ops", "tools": [{"type": "function", "name": "read", "parameters": {"type": "object"}}]}
			],
			"tool_choice": {
				"type": "allowed_tools",
				"mode": "auto",
				"tools": [{"type": "function", "namespace": "ops", "name": "read"}]
			}
		}`)
		outCollision := ConvertOpenAIResponsesRequestToInteractions("gemini-4-neon", reqCollision, false)
		if got := gjson.GetBytes(outCollision, "generation_config.tool_choice").Raw; got != `"none"` {
			t.Fatalf("losing namespace child whitelist = %s, want none (fail closed). Output: %s", got, string(outCollision))
		}

		// Reverse collision: top-level namespace ops.read beats additional_tools direct ops__read; top-level ref must fail closed to "none".
		reqReverseCollision := []byte(`{
			"model": "gemini-4-neon",
			"tools": [
				{"type": "namespace", "name": "ops", "tools": [{"type": "function", "name": "read", "parameters": {"type": "object"}}]}
			],
			"input": [
				{"type": "additional_tools", "tools": [{"type": "function", "name": "ops__read", "parameters": {"type": "object"}}]},
				{"type": "message", "role": "user", "content": "hi"}
			],
			"tool_choice": {
				"type": "allowed_tools",
				"mode": "required",
				"tools": [{"type": "function", "name": "ops__read"}]
			}
		}`)
		outReverseCollision := ConvertOpenAIResponsesRequestToInteractions("gemini-4-neon", reqReverseCollision, false)
		if got := gjson.GetBytes(outReverseCollision, "generation_config.tool_choice").Raw; got != `"none"` {
			t.Fatalf("reverse collision top-level ref = %s, want none (fail closed). Output: %s", got, string(outReverseCollision))
		}

		// Type mismatch: custom tool wins, whitelist referencing function must fail closed to "none".
		reqKindMismatch := []byte(`{
			"model": "gemini-4-neon",
			"input": "hi",
			"tools": [{"type": "custom", "name": "exec"}],
			"tool_choice": {
				"type": "allowed_tools",
				"mode": "required",
				"tools": [{"type": "function", "name": "exec"}]
			}
		}`)
		outKindMismatch := ConvertOpenAIResponsesRequestToInteractions("gemini-4-neon", reqKindMismatch, false)
		if got := gjson.GetBytes(outKindMismatch, "generation_config.tool_choice").Raw; got != `"none"` {
			t.Fatalf("tool kind mismatch whitelist = %s, want none (fail closed). Output: %s", got, string(outKindMismatch))
		}

		// Hosted tool only (not emitted into Interactions tools): must fail closed to "none" rather than emitting undeclared tool.
		reqHostedOnly := []byte(`{
			"model": "gemini-4-neon",
			"input": "hi",
			"tools": [{"type": "web_search"}],
			"tool_choice": {"type": "web_search"}
		}`)
		outHostedOnly := ConvertOpenAIResponsesRequestToInteractions("gemini-4-neon", reqHostedOnly, false)
		if got := gjson.GetBytes(outHostedOnly, "generation_config.tool_choice").Raw; got != `"none"` {
			t.Fatalf("undeclared hosted tool choice = %s, want none. Output: %s", got, string(outHostedOnly))
		}

		// Mixed hosted + declared function in allowed_tools: keep only declared function.
		reqMixedHosted := []byte(`{
			"model": "gemini-4-neon",
			"input": "hi",
			"tools": [{"type": "web_search"}, {"type": "function", "name": "lookup", "parameters": {"type": "object"}}],
			"tool_choice": {"type": "allowed_tools", "mode": "auto", "tools": [{"type": "web_search"}, {"type": "function", "name": "lookup"}]}
		}`)
		outMixedHosted := ConvertOpenAIResponsesRequestToInteractions("gemini-4-neon", reqMixedHosted, false)
		if got := gjson.GetBytes(outMixedHosted, "generation_config.tool_choice").Raw; got != `{"allowed_tools":{"mode":"auto","tools":["lookup"]}}` {
			t.Fatalf("mixed hosted+function allowed_tools = %s, want only lookup. Output: %s", got, string(outMixedHosted))
		}
	})

	t.Run("Interactions ToolChoiceConfig translates accurately to OpenAI Responses", func(t *testing.T) {
		cases := []struct {
			name       string
			model      string
			toolChoice string
			wantRaw    string
		}{
			{name: "any", model: "gpt-test", toolChoice: `"any"`, wantRaw: `"required"`},
			{name: "validated", model: "gpt-test", toolChoice: `"validated"`, wantRaw: `"auto"`},
			{name: "single any flat", model: "gpt-test", toolChoice: `{"allowed_tools":{"mode":"any","tools":["lookup"]}}`, wantRaw: `{"type":"function","name":"lookup"}`},
			{name: "single auto stays allowed_tools", model: "gpt-test", toolChoice: `{"allowed_tools":{"mode":"auto","tools":["lookup"]}}`, wantRaw: `{"type":"allowed_tools","mode":"auto","tools":[{"type":"function","name":"lookup"}]}`},
			{name: "multi any", model: "gpt-test", toolChoice: `{"allowed_tools":{"mode":"any","tools":["a","b"]}}`, wantRaw: `{"type":"allowed_tools","mode":"required","tools":[{"type":"function","name":"a"},{"type":"function","name":"b"}]}`},
			{name: "antigravity un-renames tool name", model: "antigravity-preview", toolChoice: `{"allowed_tools":{"mode":"any","tools":["external_read_file"]}}`, wantRaw: `{"type":"function","name":"read_file"}`},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				raw := []byte(`{"model":"` + tc.model + `","input":"hi","generation_config":{"tool_choice":` + tc.toolChoice + `}}`)
				out := ConvertInteractionsRequestToOpenAIResponses(tc.model, raw, false)
				if got := gjson.GetBytes(out, "tool_choice").Raw; got != tc.wantRaw {
					t.Fatalf("tool_choice = %s, want %s. Output: %s", got, tc.wantRaw, string(out))
				}
			})
		}

		t.Run("dropped Google built-in tool in Interactions->Responses fails closed to none", func(t *testing.T) {
			raw := []byte(`{"model":"gpt-test","input":"hi","tools":[{"type":"google_search"},{"type":"function","name":"lookup","parameters":{"type":"object"}}],"generation_config":{"tool_choice":{"allowed_tools":{"mode":"any","tools":["google_search"]}}}}`)
			out := ConvertInteractionsRequestToOpenAIResponses("gpt-test", raw, false)
			if got := gjson.GetBytes(out, "tool_choice").Raw; got != `"none"` {
				t.Fatalf("dropped google_search tool_choice = %s, want none. Output: %s", got, string(out))
			}
		})
	})
}

func TestInteractionsAntigravityToolAliasesRoundTrip(t *testing.T) {
	const model = "antigravity-preview"
	for _, name := range []string{"read_file", "external_read_file", "write_file", "execute_code", "lookup"} {
		req := []byte(`{"tools":[{"type":"function","name":"` + name + `"}],"tool_choice":{"type":"function","name":"` + name + `"},"input":[{"type":"function_call","name":"` + name + `","call_id":"c1"},{"type":"function_call_output","call_id":"c1","output":"ok"}]}`)
		body := ConvertOpenAIResponsesRequestToInteractions(model, req, false)
		wire := name
		if name != "lookup" {
			wire = "external_" + name
		}
		for _, path := range []string{"tools.0.name", "input.0.name", "input.1.name", "generation_config.tool_choice.allowed_tools.tools.0"} {
			if gjson.GetBytes(body, path).String() != wire {
				t.Fatalf("%s not mapped in %s", path, body)
			}
		}
		back := ConvertInteractionsRequestToOpenAIResponses(model, body, false)
		if gjson.GetBytes(back, "tool_choice.name").String() != name || gjson.GetBytes(back, "tools.0.name").String() != name {
			t.Fatalf("lost tool name: %s", back)
		}
		response := ConvertInteractionsResponseToOpenAIResponsesNonStream(t.Context(), model, req, body, []byte(`{"steps":[{"type":"function_call","name":"`+wire+`","call_id":"c1"}]}`), nil)
		if gjson.GetBytes(response, "output.0.name").String() != name {
			t.Fatalf("lost response name: %s", response)
		}
	}
}

func TestConvertOpenAIResponsesRequestToInteractions_NonDevinModelsPreserveToolsAndDescriptions(t *testing.T) {
	const rawExecDesc = "Runs a command in a bash shell, returning output or a session ID for ongoing interaction."
	const rawStdinDesc = "Writes characters to an existing unified exec session and returns recent output."
	payload := []byte(`{
		"tools": [
			{
				"type": "namespace",
				"name": "mcp__codex_app",
				"tools": [
					{
						"type": "function",
						"name": "automation_update",
						"description": "Recurring automations",
						"parameters": {"type": "object"}
					}
				]
			},
			{
				"type": "function",
				"name": "exec_command",
				"description": "` + rawExecDesc + `"
			},
			{
				"type": "function",
				"name": "write_stdin",
				"description": "` + rawStdinDesc + `"
			}
		],
		"tool_choice": {
			"type": "function",
			"name": "automation_update",
			"namespace": "mcp__codex_app"
		},
		"input": "hello"
	}`)

	for _, model := range []string{"gemini-4-neon", "agy/gemini-4-neon", "gemini-3.5-flash"} {
		t.Run(model, func(t *testing.T) {
			out := ConvertOpenAIResponsesRequestToInteractions(model, payload, false)
			descs := make(map[string]string)
			gjson.GetBytes(out, "tools").ForEach(func(_, tool gjson.Result) bool {
				descs[tool.Get("name").String()] = tool.Get("description").String()
				return true
			})
			if _, ok := descs["mcp__codex_app__automation_update"]; !ok {
				t.Fatalf("model %q: expected mcp__codex_app__automation_update to be preserved. Output: %s", model, string(out))
			}
			if descs["exec_command"] != rawExecDesc {
				t.Fatalf("model %q: exec_command description = %q, want %q", model, descs["exec_command"], rawExecDesc)
			}
			if descs["write_stdin"] != rawStdinDesc {
				t.Fatalf("model %q: write_stdin description = %q, want %q", model, descs["write_stdin"], rawStdinDesc)
			}
			if got := gjson.GetBytes(out, "generation_config.tool_choice.allowed_tools.mode").String(); got != "any" {
				t.Fatalf("model %q: generation_config.tool_choice.allowed_tools.mode = %q, want any. Output: %s", model, got, string(out))
			}
			if got := gjson.GetBytes(out, "generation_config.tool_choice.allowed_tools.tools.0").String(); got != "mcp__codex_app__automation_update" {
				t.Fatalf("model %q: generation_config.tool_choice.allowed_tools.tools.0 = %q, want mcp__codex_app__automation_update. Output: %s", model, got, string(out))
			}
		})
	}

}

func TestInteractionsNestedImageAndAudioToolResultRoundTrip(t *testing.T) {
	req := []byte(`{"input":[{"type":"function_call_output","call_id":"c","output":[{"type":"input_image","image_url":{"url":"data:image/jpeg;base64,/9j/"}},{"type":"input_audio","audio_url":"data:audio/pcm;base64,AAAA","format":{"sample_rate":16000}},{"type":"input_image","image_url":{"url":123}},{"type":"input_audio","input_audio":{"data":{"invalid":true}}}]}]}`)
	body := ConvertOpenAIResponsesRequestToInteractions("fixture", req, false)
	result := gjson.GetBytes(body, "input.0.result")
	if result.Get("0.data").String() != "/9j/" || result.Get("1.channels").Int() != 1 || result.Get("2.text").String() != "[unconvertible input_image]" || result.Get("3.text").String() != "[unconvertible input_audio]" {
		t.Fatalf("media validation failed: %s", body)
	}
	back := ConvertInteractionsRequestToOpenAIResponses("fixture", body, false)
	output := gjson.GetBytes(back, "input.0.output")
	if output.Get("0.image_url").String() != "data:image/jpeg;base64,/9j/" || output.Get("1.format.sample_rate").Int() != 16000 || output.Get("1.format.type").String() != "audio/pcm" || output.Get("2.type").String() != "input_text" {
		t.Fatalf("media result became plain text: %s", back)
	}
}
