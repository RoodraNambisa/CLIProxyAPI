package test

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	antigravity "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/antigravity/openai/chat-completions"
	claude "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/claude/openai/chat-completions"
	codex "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/codex/claude"
	gemini "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/gemini/claude"
	chat "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/openai/openai/responses"
	"github.com/tidwall/gjson"
)

var historyTranslations = []struct {
	name, src, dst string
	convert        func(string, []byte, bool) []byte
}{
	{"ChatToClaude", "messages", "messages", claude.ConvertOpenAIRequestToClaude},
	{"ChatToAntigravity", "messages", "request.contents", antigravity.ConvertOpenAIRequestToAntigravity},
	{"ClaudeToGemini", "messages", "contents", gemini.ConvertClaudeRequestToGemini},
	{"ClaudeToCodex", "messages", "input", codex.ConvertClaudeRequestToCodex},
	{"ResponsesToChat", "input", "messages", chat.ConvertOpenAIResponsesRequestToOpenAIChatCompletions},
}

func translationHistory(field string, pairs int) []byte {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, `{"%s":[`, field)
	for i := 0; i < pairs*2; i++ {
		if i > 0 {
			buf.WriteByte(',')
		}
		role := "user"
		if i%2 != 0 {
			role = "assistant"
		}
		fmt.Fprintf(&buf, `{"role":"%s","content":"turn_%04d_%s"}`, role, i, strings.Repeat("x", 128))
	}
	buf.WriteString("]}")
	return buf.Bytes()
}

func TestTranslatedHistoryOrderAndOwnership(t *testing.T) {
	for _, tc := range historyTranslations {
		t.Run(tc.name, func(t *testing.T) {
			raw := translationHistory(tc.src, 32)
			source := bytes.Clone(raw)
			out := tc.convert("fixture", raw, true)
			if !bytes.Equal(raw, source) {
				t.Fatal("input mutated")
			}
			clear(raw)
			if !gjson.ValidBytes(out) {
				t.Fatal("invalid output")
			}
			items := gjson.GetBytes(out, tc.dst).Array()
			if len(items) != 64 {
				t.Fatalf("got %d items, want 64", len(items))
			}
			for i, msg := range items {
				if !strings.Contains(msg.Raw, fmt.Sprintf("turn_%04d_", i)) {
					t.Fatalf("out of order at %d", i)
				}
			}
		})
	}
}

func BenchmarkTranslateHistory(b *testing.B) {
	for _, tc := range historyTranslations {
		for _, pairs := range []int{2, 128} {
			b.Run(fmt.Sprintf("%s/%d", tc.name, pairs), func(b *testing.B) {
				raw := translationHistory(tc.src, pairs)
				b.ReportAllocs()
				b.SetBytes(int64(len(raw)))
				for b.Loop() {
					if len(tc.convert("fixture", raw, true)) == 0 {
						b.Fatal("missing output")
					}
				}
			})
		}
	}
}

func claudeToolHistory(count int) []byte {
	var buf bytes.Buffer
	buf.WriteString(`{"tools":[`)
	prefix := strings.Repeat("shared_tool_", 7)
	for i := 0; i < count; i++ {
		if i > 0 {
			buf.WriteByte(',')
		}
		fmt.Fprintf(&buf, `{"name":"%s%d","input_schema":{"type":"object","properties":{}}}`, prefix, i)
	}
	buf.WriteString(`],"messages":[`)
	for i := 0; i < count; i++ {
		if i > 0 {
			buf.WriteByte(',')
		}
		fmt.Fprintf(&buf, `{"role":"assistant","content":[{"type":"tool_use","id":"call_%d","name":"%s%d","input":{"id":9007199254740993}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"call_%d","content":"ok"}]}`, i, prefix, i, i)
	}
	buf.WriteString("]}")
	return buf.Bytes()
}

func TestClaudeToolHistorySharesDeclarationNames(t *testing.T) {
	raw := claudeToolHistory(32)
	out := codex.ConvertClaudeRequestToCodex("fixture", raw, true)
	tools := gjson.GetBytes(out, "tools").Array()
	items := gjson.GetBytes(out, "input").Array()
	if len(tools) != 32 || len(items) != 64 {
		t.Fatalf("tools=%d, items=%d", len(tools), len(items))
	}
	seen := make(map[string]bool)
	for i, tool := range tools {
		name := tool.Get("name").Str
		id := fmt.Sprintf("call_%d", i)
		if name == "" || seen[name] || items[2*i].Get("name").Str != name || items[2*i].Get("call_id").Str != id || items[2*i+1].Get("call_id").Str != id || items[2*i].Get("arguments").Str != `{"id":9007199254740993}` {
			t.Fatalf("bad name or pairing at %d", i)
		}
		seen[name] = true
	}
}

func BenchmarkTranslateToolHistory(b *testing.B) {
	raw := claudeToolHistory(64)
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	for b.Loop() {
		if len(codex.ConvertClaudeRequestToCodex("fixture", raw, true)) == 0 {
			b.Fatal("empty")
		}
	}
}
