package helps

import (
	"testing"

	"github.com/tidwall/gjson"
)

func TestClaudeAdaptiveToolChoice(t *testing.T) {
	raw := []byte(`{"thinking":{"type":"enabled","budget_tokens":3000},"output_config":{"effort":"high"},"tool_choice":{"type":"tool","name":"check","disable_parallel_tool_use":true},"messages":[{"signature":"unchanged"}]}`)
	for _, id := range []string{"team/claude-opus-5-6", "claude-sonnet-5.6", "claude-opus-5-6-20260101", "claude-sonnet-5-6[1m]"} {
		got := gjson.ParseBytes(NormalizeClaudeModelOptions(id, raw))
		if got.Get("thinking.type").Str != "adaptive" || got.Get("thinking.budget_tokens").Exists() || got.Get("tool_choice.type").Str != "auto" || got.Get("tool_choice.name").Exists() || !got.Get("tool_choice.disable_parallel_tool_use").Bool() || got.Get("output_config.effort").Str != "high" || got.Get("messages.0.signature").Str != "unchanged" {
			t.Fatal(id, got)
		}
	}
	for _, id := range []string{"claude-opus-5-64", "other-claude-sonnet-5-6", "claude-opus-5-6-private", "claude-haiku-5-5"} {
		if &NormalizeClaudeModelOptions(id, raw)[0] != &raw[0] {
			t.Errorf("changed unrelated model %s", id)
		}
	}
	if got := NormalizeClaudeModelOptions("claude-sonnet-5-6", []byte(`{"thinking":{"type":"disabled"}}`)); gjson.GetBytes(got, "output_config.effort").Str != "low" {
		t.Fatal(string(got))
	}
}
