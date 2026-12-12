package openai

import (
	"encoding/json"
	"github.com/tidwall/gjson"
	"testing"
)

func TestCodexWorkModesVersionAndScope(t *testing.T) {
	for _, tt := range []struct {
		name, version, provider string
		persistent, audio       bool
	}{
		{"gpt-6.3-astra", "0.177.1", "codex", true, true},
		{"gpt-6.3-astra", "0.176.9", "codex", false, false},
		{"gpt-6.3-astra", "0.177.1", "claude", false, false},
		{"gpt-6.3-astra", "0.177.1", "codex", true, true},
		{"unrelated-fallback", "0.177.1", "codex", false, false},
	} {
		response := codexClientModelsResponseForClient([]map[string]any{{"id": tt.name}}, tt.version, func(string) []string { return []string{tt.provider} }, false)
		raw, _ := json.Marshal(response)
		entry := gjson.GetBytes(raw, "models.0")
		modes := entry.Get("supported_reasoning_levels.#.effort")
		if modes.Get(`#(=="persistent")`).Exists() != tt.persistent || entry.Get(`input_modalities.#(=="audio")`).Exists() != tt.audio {
			t.Fatalf("%+v modes=%v modalities=%v", tt, modes, entry.Get("input_modalities"))
		}
		if tt.persistent {
			if !modes.Get(`#(=="ultra")`).Exists() || entry.Get("default_reasoning_level").String() != "medium" || entry.Get("context_window").Int() != 272000 || entry.Get("max_context_window").Int() != 872000 || entry.Get("model_messages.persistent_turn_budget.budget_seconds").Int() != 86400 || !entry.Get(`experimental_supported_tools.#(=="clock")`).Exists() {
				t.Fatalf("missing work metadata for %+v", tt)
			}
		} else if entry.Get("model_messages.persistent_turn_budget").Exists() {
			t.Errorf("unexpected budget for %+v", tt)
		}
	}
}
