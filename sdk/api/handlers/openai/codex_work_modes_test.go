package openai

import (
	"encoding/json"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/tidwall/gjson"
)

func TestCodexWorkModesVersionAndScope(t *testing.T) {
	for _, tt := range []struct {
		name, version, provider string
		persistent, audio       bool
	}{
		{"gpt-6.3-astra", "0.177.1", "codex", true, true},
		{"gpt-6.3-astra", "0.176.9", "codex", false, false},
		{"gpt-6.3-astra", "0.177.1", "claude", false, false},
		{"unrelated-fallback", "0.177.1", "codex", false, false},
	} {
		response := codexClientModelsResponseForClient([]map[string]any{{"id": tt.name}}, tt.version, func(string) []string { return []string{tt.provider} }, false)
		raw, _ := json.Marshal(response)
		entry := gjson.GetBytes(raw, "models.0")
		modes := entry.Get("supported_reasoning_levels.#.effort")
		if modes.Get(`#(=="persistent")`).Exists() != tt.persistent || entry.Get(`input_modalities.#(=="audio")`).Exists() != tt.audio {
			t.Fatalf("%+v modes=%v modalities=%v", tt, modes, entry.Get("input_modalities"))
		}
		if tt.provider != "codex" && entry.Get("supports_reasoning_effort_updates").Bool() {
			t.Fatalf("advertising Codex updates on %s", tt.provider)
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

func TestCodexCatalogUsesEffectiveModelCapabilities(t *testing.T) {
	for _, tc := range []struct {
		id, upstream, version, effort string
		updates, audio                bool
	}{
		{"gpt-6.3-astra", "gpt-6.3-astra", "0.177.1", "medium", true, true},
		{"team/astra", "gpt-6.3-astra", "0.177.1", "medium", true, true},
		{"team/astra", "gpt-6.3-astra", "0.176.0", "medium", true, false},
		{"gpt-6.2-astra", "gpt-6.2-astra", "0.177.1", "low", true, false},
		{"gpt-5.5", "gpt-5.5", "0.177.1", "medium", false, false},
	} {
		info := registry.LookupStaticModelInfo(tc.upstream)
		if info == nil {
			t.Fatalf("missing model %s", tc.upstream)
		}
		if tc.id != tc.upstream {
			info.UpstreamID, info.ID = tc.upstream, tc.id
		}
		resp := codexClientModelsResponseForClient([]map[string]any{{"id": tc.id}}, tc.version,
			func(string) []string { return []string{"codex"} }, false, func(string) *registry.ModelInfo { return info })
		raw, _ := json.Marshal(resp)
		entry := gjson.GetBytes(raw, "models.0")
		if entry.Get("slug").Str != tc.id || entry.Get("default_reasoning_level").Str != tc.effort || entry.Get("supports_reasoning_effort_updates").Bool() != tc.updates || entry.Get(`input_modalities.#(=="audio")`).Exists() != tc.audio {
			t.Errorf("%s %s: default=%s updates=%s inputs=%s", tc.id, tc.version, entry.Get("default_reasoning_level"), entry.Get("supports_reasoning_effort_updates"), entry.Get("input_modalities"))
		}
		if tc.audio && (!entry.Get(`experimental_supported_tools.#(=="clock")`).Exists() || entry.Get("context_window").Int() != 272000 || entry.Get("max_context_window").Int() != 872000 || entry.Get("model_messages.persistent_turn_budget.budget_seconds").Int() != 86400) {
			t.Errorf("incomplete Astra template for %s", tc.id)
		}
	}
}

func TestCodexCatalogUsesEligibleProviderMetadata(t *testing.T) {
	const id = "gpt-6.3-astra"
	r := registry.GetGlobalRegistry()
	stock, other := t.Name()+"/native", t.Name()+"/other"
	t.Cleanup(func() { r.UnregisterClient(stock); r.UnregisterClient(other) })
	r.RegisterClient(stock, "codex", []*registry.ModelInfo{registry.LookupStaticModelInfo(id)})
	check := func(want bool) {
		t.Helper()
		snapshot := r.GetOpenAIModelCatalog()
		http := codexClientModelsResponseForClient(snapshot.Models, "0.177.1",
			func(model string) []string { return snapshot.Providers[model] }, false,
			func(model string) *registry.ModelInfo { return snapshot.Metadata[model] })
		for name, catalog := range map[string]map[string]any{
			"HTTP": http, "SDK": CodexClientModelsResponseForClient(snapshot.Models, "0.177.1"),
			"legacy": CodexClientModelsResponse(snapshot.Models),
		} {
			raw, _ := json.Marshal(catalog)
			flag := gjson.GetBytes(raw, `models.#(slug=="gpt-6.3-astra").supports_reasoning_effort_updates`)
			if !flag.Exists() || flag.Bool() != want {
				t.Errorf("%s: updates=%v want %v", name, flag, want)
			}
		}
	}
	r.RegisterClient(other, "demo", []*registry.ModelInfo{{ID: id, Type: "openai-compatibility", UpstreamID: "private-model"}})
	check(false)
	r.SuspendClientModel(other, id, "manual")
	check(true)
	r.ResumeClientModel(other, id)
	check(false)
	r.RegisterClient(other, "codex", []*registry.ModelInfo{{ID: id}})
	r.RegisterClient(stock, "codex", []*registry.ModelInfo{registry.LookupStaticModelInfo(id)})
	check(false)
}
