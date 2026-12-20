package test

import (
	"bytes"
	"context"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/claude/gemini"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/claude/openai/responses"
	"github.com/tidwall/gjson"
)

const claudeEventStart = `event: message_start
data: {"type":"message_start","message":{"id":"msg_1","model":"claude","usage":{"input_tokens":3,"cache_read_input_tokens":9,"cache_creation_input_tokens":2}}}

data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}
`
const claudeEventText = `data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"ok"}}
`
const claudeEventStop = `data: {"type":"content_block_stop","index":0}
data: {"type":"message_delta","delta":{"stop_reason":"max_tokens"},"usage":{"output_tokens":7,"thinking_tokens":2}}
data: {"type":"message_stop"}`

func TestClaudeAggregationPreservesUsageAndLimit(t *testing.T) {
	data := bytes.ReplaceAll([]byte(claudeEventStart+claudeEventText+claudeEventStop), []byte("\n"), []byte("\r\n"))
	check := func(t *testing.T, out []byte, expected map[string]string) {
		t.Helper()
		if !gjson.ValidBytes(out) {
			t.Fatalf("invalid JSON: %s", out)
		}
		for key, want := range expected {
			if got := gjson.GetBytes(out, key).String(); got != want {
				t.Errorf("%s = %q, want %q", key, got, want)
			}
		}
	}
	t.Run("Responses", func(t *testing.T) {
		out := responses.ConvertClaudeResponseToOpenAIResponsesNonStream(t.Context(), "claude", nil, nil, data, nil)
		check(t, out, map[string]string{"status": "incomplete", "output.0.content.0.text": "ok", "usage.input_tokens": "14", "usage.total_tokens": "21"})
	})
	expected := map[string]string{"candidates.0.finishReason": "MAX_TOKENS", "usageMetadata.promptTokenCount": "14", "usageMetadata.totalTokenCount": "21", "usageMetadata.candidatesTokenCount": "7", "usageMetadata.thoughtsTokenCount": "2", "usageMetadata.cachedContentTokenCount": "9"}
	t.Run("Gemini", func(t *testing.T) {
		out := gemini.ConvertClaudeResponseToGeminiNonStream(t.Context(), "claude", nil, nil, data, nil)
		check(t, out, expected)
		check(t, out, map[string]string{"candidates.0.content.parts.0.text": "ok"})
	})
	t.Run("GeminiStream", func(t *testing.T) {
		var state any
		var last []byte
		for line := range bytes.Lines(data) {
			for _, out := range gemini.ConvertClaudeResponseToGemini(t.Context(), "claude", nil, nil, line, &state) {
				last = out
			}
		}
		check(t, last, expected)
	})
}

func BenchmarkClaudeResponseAggregation(b *testing.B) {
	for _, convert := range []struct {
		name string
		fn   func(context.Context, string, []byte, []byte, []byte, *any) []byte
	}{{"Gemini", gemini.ConvertClaudeResponseToGeminiNonStream}, {"Responses", responses.ConvertClaudeResponseToOpenAIResponsesNonStream}} {
		for _, size := range []struct {
			name  string
			count int
		}{{"OneDelta", 1}, {"ManyDeltas", 1024}} {
			b.Run(convert.name+"/"+size.name, func(b *testing.B) {
				data := append([]byte(claudeEventStart), bytes.Repeat([]byte(claudeEventText), size.count)...)
				data = append(data, claudeEventStop...)
				ctx := b.Context()
				b.ReportAllocs()
				b.SetBytes(int64(len(data)))
				for b.Loop() {
					if len(convert.fn(ctx, "claude", nil, nil, data, nil)) == 0 {
						b.Fatal("empty result")
					}
				}
			})
		}
	}
}

func TestClaudeGeminiMergesOnlyAdjacentTextAndKeepsToolNumbers(t *testing.T) {
	data := []byte(claudeEventStart + claudeEventText + claudeEventText + `data: {"type":"content_block_delta","index":1,"delta":{"type":"thinking_delta","thinking":"abc"}}
data: {"type":"content_block_start","index":3,"content_block":{"type":"tool_use","name":"first","input":{}}}
data: {"type":"content_block_start","index":4,"content_block":{"type":"tool_use","name":"second","input":{"n":9007199254740993}}}
data: {"type":"content_block_delta","index":3,"delta":{"type":"input_json_delta","partial_json":"{\"n\":9"}}
data: {"type":"content_block_stop","index":4}
data: {"type":"content_block_delta","index":3,"delta":{"type":"input_json_delta","partial_json":"007199254740995}"}}
data: {"type":"content_block_stop","index":3}
data: {"type":"content_block_stop","index":3}
` + claudeEventText + claudeEventStop)
	body := gemini.ConvertClaudeResponseToGeminiNonStream(t.Context(), "claude", nil, nil, data, nil)
	parts := gjson.GetBytes(body, "candidates.0.content.parts").Array()
	if len(parts) != 5 || parts[0].Get("text").Str != "okok" || !parts[1].Get("thought").Bool() || parts[2].Get("functionCall.name").Str != "second" || parts[2].Get("functionCall.args.n").Raw != "9007199254740993" || parts[3].Get("functionCall.name").Str != "first" || parts[3].Get("functionCall.args.n").Raw != "9007199254740995" || parts[4].Get("text").Str != "ok" {
		t.Fatalf("unexpected parts: %s", body)
	}
	var state any
	var calls []string
	for line := range bytes.Lines(data) {
		for _, out := range gemini.ConvertClaudeResponseToGemini(t.Context(), "claude", nil, nil, line, &state) {
			if call := gjson.GetBytes(out, "candidates.0.content.parts.0.functionCall"); call.Exists() {
				if gjson.GetBytes(out, "candidates.0.finishReason").Exists() {
					t.Fatalf("premature finish: %s", out)
				}
				calls = append(calls, call.Raw)
			}
		}
	}
	if len(calls) != 2 || calls[0] != parts[2].Get("functionCall").Raw || calls[1] != parts[3].Get("functionCall").Raw {
		t.Fatalf("unexpected streamed calls: %v", calls)
	}
}

func TestClaudeResponsesSearchAndToolsMatchStreamingOrder(t *testing.T) {
	data := []byte(claudeEventStart + claudeEventText + `data: {"type":"content_block_stop","index":0}
data: {"type":"content_block_start","index":3,"content_block":{"type":"server_tool_use","name":"web_search","id":"s1","input":{"query":"docs"}}}
data: {"type":"content_block_stop","index":3}
data: {"type":"content_block_start","index":4,"content_block":{"type":"web_search_tool_result","tool_use_id":"s1","content":[{"type":"web_search_result","title":"docs"}]}}
data: {"type":"content_block_start","index":8,"content_block":{"type":"tool_use","name":"run","id":"c1"}}
data: {"type":"content_block_delta","index":8,"delta":{"type":"input_json_delta","partial_json":"{\"id\":9}"}}
data: {"type":"content_block_stop","index":8}
data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":5}}
data: {"type":"message_stop"}
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"late"}}
`)
	body := responses.ConvertClaudeResponseToOpenAIResponsesNonStream(t.Context(), "claude", nil, nil, data, nil)
	if !gjson.ValidBytes(body) || gjson.GetBytes(body, "output.#").Int() != 3 || gjson.GetBytes(body, "output.0.content.0.text").Str != "ok" || gjson.GetBytes(body, "output.1.results.0.title").Str != "docs" || gjson.GetBytes(body, "output.2.arguments").Str != `{"id":9}` {
		t.Fatalf("unexpected response: %s", body)
	}
	var state any
	var completed int
	for line := range bytes.Lines(data) {
		for _, event := range responses.ConvertClaudeResponseToOpenAIResponses(t.Context(), "claude", nil, nil, line, &state) {
			_, payload, ok := bytes.Cut(event, []byte("\ndata: "))
			if !ok || gjson.GetBytes(payload, "type").Str != "response.completed" {
				continue
			}
			completed++
			if got, want := gjson.GetBytes(payload, "response.output").Raw, gjson.GetBytes(body, "output").Raw; got != want {
				t.Fatalf("stream %s, aggregate %s", got, want)
			}
		}
	}
	if completed != 1 {
		t.Fatalf("got %d completions", completed)
	}
}
