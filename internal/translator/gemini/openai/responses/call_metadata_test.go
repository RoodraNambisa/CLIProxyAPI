package responses

import (
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

func TestFunctionCallMetadataStaysWithOriginatingPart(t *testing.T) {
	const body = `{"candidates":[{"content":{"parts":[
		{"tool_call":{"name":"server"},"thought":true,"thoughtSignature":"server-signature"},
		{"thought":true,"thoughtSignature":"detached"},
		{"function_call":{"name":"lookup","args":{"n":1}},"thought_signature":"` + testResponsesGeminiThoughtSignature + `"},
		{"toolResponse":{"result":true},"thoughtSignature":"server-signature"},
		{"functionCall":{"name":"next","args":{}},"toolCall":null}
	]},"finishReason":"STOP"}]}`
	buffered := gjson.ParseBytes(ConvertGeminiResponseToOpenAIResponsesNonStream(t.Context(), "gemini", nil, nil, []byte(body), nil))
	var state any
	var streamed gjson.Result
	for _, event := range ConvertGeminiResponseToOpenAIResponses(t.Context(), "gemini", nil, nil, []byte(body), &state) {
		kind, data := parseSSEEvent(t, event)
		if strings.Contains(data.Raw, "server-signature") || strings.Contains(data.Raw, "detached") {
			t.Fatal("unexpected server tool data")
		}
		if kind == "response.completed" {
			streamed = data.Get("response")
		}
	}
	for _, response := range []gjson.Result{streamed, buffered} {
		out := response.Get("output")
		if out.Get("#").Int() != 2 || out.Get("0.extra_content.google.thought_signature").Str != testResponsesGeminiThoughtSignature || out.Get("1.extra_content").Exists() {
			t.Fatal("call metadata leaked or disappeared")
		}
		replay := ConvertOpenAIResponsesRequestToGemini("gemini", []byte(`{"input":`+out.Raw+`}`), false)
		if gjson.GetBytes(replay, "contents.0.parts.0.thoughtSignature").Str != testResponsesGeminiThoughtSignature || strings.Count(string(replay), testResponsesGeminiThoughtSignature) != 1 {
			t.Fatal("replayed metadata on a different part")
		}
	}
}
