package claude

import (
	"bytes"
	"testing"

	"github.com/tidwall/gjson"
)

func TestGeminiClaudeFilteredUsageAndLateAuthority(t *testing.T) {
	for _, tail := range []bool{false, true} {
		var state any
		emit := func(chunk string) []byte {
			return bytes.Join(ConvertGeminiResponseToClaude(t.Context(), "fixture", nil, nil, []byte(chunk), &state), nil)
		}
		emit(`data: {"candidates":[{"content":{"parts":[{"text":"ok"}]}}],"cpaUsageMetadata":{"promptTokenCount":100,"candidatesTokenCount":1,"thoughtsTokenCount":56}}`)
		emit(`{"cpa_usage_metadata":{"prompt_token_count":100,"cached_content_token_count":64,"candidates_token_count":2,"thoughts_token_count":56}}`)
		if early := emit(`{"candidates":[{"finishReason":"MAX_TOKENS"}],"usageMetadata":null}`); bytes.Contains(early, []byte("message_delta")) {
			t.Fatal("provisional usage ended the stream early")
		}
		var final []byte
		input, output, cached := int64(36), int64(58), int64(64)
		if tail {
			input, output, cached = 7, 5, 3
			final = emit(`{"usage_metadata":{"prompt_token_count":10,"candidates_token_count":5,"cached_content_token_count":3}}`)
		}
		final = append(final, emit("[DONE]")...)
		if bytes.Count(final, []byte("event: message_delta")) != 1 || bytes.Count(final, []byte("event: message_stop")) != 1 || len(emit("[DONE]")) != 0 {
			t.Fatalf("terminal events: %s", final)
		}
		for _, line := range bytes.Split(final, []byte("\n")) {
			node := gjson.ParseBytes(bytes.TrimPrefix(line, []byte("data: ")))
			if node.Get("type").String() == "message_delta" && (node.Get("usage.input_tokens").Int() != input || node.Get("usage.output_tokens").Int() != output || node.Get("usage.cache_read_input_tokens").Int() != cached || node.Get("delta.stop_reason").String() != "max_tokens") {
				t.Fatalf("delta = %s", line)
			}
		}
	}
}
