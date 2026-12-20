package test

import (
	"bytes"
	"strings"
	"testing"

	claude "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/antigravity/claude"
	chat "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/codex/openai/chat-completions"
	"github.com/tidwall/gjson"
)

func TestGroundedStreamSurvivesReleasedRequest(t *testing.T) {
	original := []byte(`{"tools":[{"type":"web_search_20250305","name":"web_search"}]}`)
	request := []byte(`{"model":"fixture","request":{"tools":[{"googleSearch":{}}]}}`)
	one := []byte(`{"response":{"candidates":[{"content":{"parts":[{"text":"first "}]}}]}}`)
	two := []byte(`{"response":{"candidates":[{"content":{"parts":[{"text":"second"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1,"candidatesTokenCount":1,"totalTokenCount":2}}}`)
	var state any
	var out []byte
	for _, chunk := range [][]byte{one, two, []byte("[DONE]"), []byte("[DONE]")} {
		for _, block := range claude.ConvertAntigravityResponseToClaude(t.Context(), "fixture", original, request, chunk, &state) {
			out = append(out, block...)
		}
		clear(original)
		clear(request)
		original, request = nil, nil
	}
	for _, want := range []string{"first ", "second", "event: message_stop\n", "event: message_delta\n"} {
		if bytes.Count(out, []byte(want)) != 1 {
			t.Fatalf("expected %q once, got %s", want, out)
		}
	}
}

func TestCodexImageStreamDeduplicationScope(t *testing.T) {
	var state any
	for i, tc := range []struct{ payload, want string }{
		{`{"type":"response.created","response":{"id":"r1"}}`, ""},
		{`{"type":"response.image_generation_call.partial_image","item_id":"i","partial_image_b64":"QQ==","output_format":"jpeg"}`, "data:image/jpeg;base64,QQ=="},
		{`{"type":"response.output_item.done","item":{"type":"image_generation_call","id":"i","result":"QQ==","output_format":"jpeg"},"item_id":"other","partial_image_b64":"X"}`, ""},
		{`{"type":"response.output_item.done","item":{"type":"image_generation_call","id":"i","result":"Qg=="}}`, "data:image/png;base64,Qg=="},
		{`{"type":"response.created","response":{"id":"r2"}}`, ""},
		{`{"type":"response.output_item.done","item":{"type":"image_generation_call","id":"i","result":"Qg=="}}`, "data:image/png;base64,Qg=="},
	} {
		result := chat.ConvertCodexResponseToOpenAI(t.Context(), "fixture", nil, nil, []byte("data: "+tc.payload), &state)
		if tc.want == "" && len(result) == 0 {
			continue
		}
		if len(result) != 1 || !gjson.ValidBytes(result[0]) || gjson.GetBytes(result[0], "choices.0.delta.images.0.image_url.url").Str != tc.want {
			t.Fatalf("event %d generated %s", i, result)
		}
	}
}

func BenchmarkTranslateImageChunk(b *testing.B) {
	raw := []byte(`data: {"type":"response.image_generation_call.partial_image","item_id":"i","partial_image_b64":"` + strings.Repeat("x", 1<<20) + `"}`)
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	for b.Loop() {
		var state any
		if len(chat.ConvertCodexResponseToOpenAI(b.Context(), "fixture", nil, nil, raw, &state)) != 1 {
			b.Fatal("missing image")
		}
	}
}
