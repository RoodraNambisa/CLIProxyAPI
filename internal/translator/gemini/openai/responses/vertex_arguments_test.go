package responses

import (
	"fmt"
	"testing"
)

func TestVertexInterleavedCalls(t *testing.T) {
	var param any
	var completed []string
	calls := []string{
		`{"id":"a","name":"find","partialArgs":[{"jsonPath":"$.x","numberValue":1}],"willContinue":true}`,
		`{"id":"b","name":"find","partial_args":[{"json_path":"$.x","number_value":2}],"will_continue":true}`,
		`{"id":"b","partialArgs":[{"jsonPath":"$.value","boolValue":true}]}`,
		`{"id":"a","partialArgs":[{"jsonPath":"$.value","boolValue":false}]}`,
	}
	var count int
	for i, call := range calls {
		metadata := []string{`,"thoughtSignature":"first"`, "", `,"thought_signature":"second"`, ""}[i]
		frame := fmt.Sprintf(`{"candidates":[{"content":{"parts":[{"toolResponse":{"name":"server"},"thoughtSignature":"server-only"},{"functionCall":%s%s}]}}]}`, call, metadata)
		events := ConvertGeminiResponseToOpenAIResponses(t.Context(), "gemini", nil, nil, []byte(frame), &param)
		for _, event := range events {
			name, data := parseSSEEvent(t, event)
			if name == "response.output_item.added" {
				count++
			}
			if name == "response.function_call_arguments.done" {
				completed = append(completed, data.Get("arguments").String())
			}
		}
	}
	if count != 2 || len(completed) != 2 || completed[0] != `{"x":2,"value":true}` || completed[1] != `{"x":1,"value":false}` {
		t.Fatalf("calls %d arguments %v", count, completed)
	}
	events := ConvertGeminiResponseToOpenAIResponses(t.Context(), "gemini", nil, nil, []byte("[DONE]"), &param)
	if len(events) != 1 {
		t.Fatalf("duplicate finalization: %d", len(events))
	}
	_, result := parseSSEEvent(t, events[0])
	if result.Get("response.output.0.extra_content.google.thought_signature").Str != "first" || result.Get("response.output.1.extra_content.google.thought_signature").Str != "second" {
		t.Fatal("interleaved calls lost their metadata")
	}
	if result.Get("response.output.0.arguments").String() != completed[1] || result.Get("response.output.1.arguments").String() != completed[0] {
		t.Fatal("final order changed")
	}
}
