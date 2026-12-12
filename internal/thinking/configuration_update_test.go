package thinking_test

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	_ "github.com/router-for-me/CLIProxyAPI/v6/internal/thinking/provider/codex"
	"github.com/tidwall/gjson"
)

func TestCodexConfigurationUpdateTimeline(t *testing.T) {
	const history = `{"reasoning":{"effort":"medium"},"input":[ {"type":"message","content":"configuration_update"}, {"type":"configuration_update","reasoning":{"effort":"high"}}, {"type":"function_call","arguments":"{}"}, {"type":"configuration_update","reasoning":{"effort":"disabled"}}, {"type":"message","content":"last"}]}`
	for _, tt := range []struct {
		model, format string
		updates       bool
		effort        string
		size          int
	}{
		{"m", "codex", true, "medium", 5}, {"m", "codex", false, "disabled", 3}, {"m(high)", "codex", true, "high", 3}, {"m", "openai-response", false, "disabled", 3},
	} {
		info := &registry.ModelInfo{ID: "m", Thinking: &registry.ThinkingSupport{Levels: []string{"medium", "high"}, Modes: []string{"persistent"}}, SupportConfigurationUpdate: tt.updates}
		b, err := thinking.ApplyThinkingWithModelInfo([]byte(history), []byte(history), tt.model, "openai-response", tt.format, "codex", info)
		if err != nil || !gjson.ValidBytes(b) || gjson.GetBytes(b, "reasoning.effort").String() != tt.effort || gjson.GetBytes(b, "input.#").Int() != int64(tt.size) || gjson.GetBytes(b, "input.0.content").String() != "configuration_update" {
			t.Fatalf("%+v %s %v", tt, b, err)
		}
	}
}
func TestCodexConfigurationUpdateGuards(t *testing.T) {
	info := &registry.ModelInfo{ID: "m", Thinking: &registry.ThinkingSupport{Levels: []string{"high"}}, SupportConfigurationUpdate: true}
	bad := []byte(`{"input":[{"type":"configuration_update","reasoning":{"effort":"disabled"}}]}`)
	if _, err := thinking.ApplyThinkingWithModelInfo(bad, nil, "m", "openai-response", "codex", "codex", info); err == nil {
		t.Fatal("invalid update accepted")
	}
	renewal := []byte(`{"input":[{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}]}`)
	if out := thinking.StripOverriddenCodexEffort(renewal); string(out) != string(renewal) {
		t.Fatalf("deadline changed %s", out)
	}
}

func TestCodexCompactUpdatesIgnoreNestedTypes(t *testing.T) {
	for _, body := range []string{
		`{"input":[{"type":"function_call","arguments":{"type":"configuration_update"}}],"reasoning":{"effort":"custom"}}`,
		`{"input":[{"type":"message","content":"\u0063onfiguration_update"}],"reasoning":{"effort":"custom"}}`,
	} {
		out, err := thinking.ApplyThinking([]byte(body), "gpt-5.4", "openai-response", "openai-response", "codex")
		if err != nil || string(out) != body {
			t.Fatalf("unrelated compact input changed: %s, %v", out, err)
		}
	}
}
