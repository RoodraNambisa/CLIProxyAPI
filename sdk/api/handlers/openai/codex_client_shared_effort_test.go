package openai

import (
	"encoding/json"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/tidwall/gjson"
)

// Mirror the native client's resolve_reasoning_effort, including its last
// non-Ultra fallback (which can otherwise pick a trailing Persistent).
func resolvedCatalogUltra(entry gjson.Result) string {
	levels := entry.Get("supported_reasoning_levels.#.effort")
	if !levels.Get(`#(=="ultra")`).Exists() {
		return ""
	}
	override := entry.Get("multi_agent_reasoning_effort").Str
	fallback := "medium"
	for _, level := range levels.Array() {
		if level.Str == "ultra" {
			continue
		}
		if level.Str == override {
			return override
		}
		if fallback != "max" {
			fallback = level.Str
		}
	}
	return fallback
}

func TestCodexClientSharedUltraBoundaries(t *testing.T) {
	const slug = "shared-effort-boundary"
	r := registry.GetGlobalRegistry()
	a, b := t.Name()+"/first", t.Name()+"/second"
	t.Cleanup(func() { r.UnregisterClient(a); r.UnregisterClient(b) })
	register := func(client, provider, upstream string, support *registry.ThinkingSupport) {
		r.RegisterClient(client, provider, []*registry.ModelInfo{{ID: slug, UpstreamID: upstream, Thinking: support}})
	}
	check := func(state, version, want string, persistent bool) {
		t.Helper()
		raw, err := json.Marshal(CodexClientModelsResponseForClient([]map[string]any{{"id": slug}}, version))
		if err != nil {
			t.Fatal(err)
		}
		entry := gjson.GetBytes(raw, "models.0")
		if !entry.Exists() || resolvedCatalogUltra(entry) != want ||
			entry.Get(`supported_reasoning_levels.#(effort=="persistent")`).Exists() != persistent ||
			want == "" && entry.Get("multi_agent_reasoning_effort").Exists() {
			t.Errorf("%s: levels=%s override=%q", state, entry.Get("supported_reasoning_levels.#.effort"), entry.Get("multi_agent_reasoning_effort").Str)
		}
	}
	const modern = "0.177.1"
	const astra = "gpt-6.3-astra"
	both := []string{"ultra", "persistent"}
	register(a, "codex", "custom", &registry.ThinkingSupport{Levels: []string{"low", "LOW", "auto"}, Modes: both})
	register(b, "codex", astra, &registry.ThinkingSupport{Levels: []string{"high", "auto"}, Modes: both})
	check("duplicates and auto are not common candidates", modern, "", true)
	register(b, "codex", astra, &registry.ThinkingSupport{Levels: []string{"low", "high"}, Modes: []string{"ultra"}})
	check("different upstream names, Ultra only", modern, "low", false)
	check("pre-Persistent client", "0.176.0", "low", false)
	check("pre-Ultra client", "0.143.0", "", false)
	register(a, "codex", astra, &registry.ThinkingSupport{Max: 4096, DynamicAllowed: true, Modes: both})
	register(b, "codex", astra, &registry.ThinkingSupport{Max: 4096, Levels: []string{"medium"}, Modes: both})
	check("budget and hybrid", modern, "medium", true)
	register(a, "codex", astra, &registry.ThinkingSupport{Max: 4096, DynamicAllowed: true, Modes: both})
	check("budget template owner", modern, "medium", true)
	register(b, "codex", astra, &registry.ThinkingSupport{DynamicAllowed: true})
	check("dynamic alone", modern, "", false)
	register(b, "other", "custom", &registry.ThinkingSupport{Levels: []string{"high", "ultra"}, Modes: both})
	check("mixed providers with legacy Ultra", modern, "", false)
	register(b, "other", "custom", &registry.ThinkingSupport{Levels: []string{"high"}})
	register(a, "codex", astra, &registry.ThinkingSupport{Levels: []string{"low", "ultra"}, Modes: both})
	r.SuspendClientModel(a, slug, "manual")
	check("excluded native owner", modern, "", false)
}

func TestCodexClientSharedUltraCustomTemplate(t *testing.T) {
	const slug = "shared-template"
	r := registry.GetGlobalRegistry()
	a, b := t.Name()+"/first", t.Name()+"/second"
	t.Cleanup(func() { r.UnregisterClient(a); r.UnregisterClient(b) })
	for _, client := range []string{a, b} {
		support := &registry.ThinkingSupport{Modes: []string{"ultra", "persistent"}, Max: 4096}
		if client == a {
			support.Levels = []string{"low", "medium"}
		}
		r.RegisterClient(client, "codex", []*registry.ModelInfo{{ID: slug, Thinking: support}})
	}
	info := r.CodexClientModelInfo(slug)
	for _, tc := range []struct {
		name, override, want string
		efforts              []string
	}{
		{"valid custom override", "low", "low", []string{"low", "medium", "max", "ultra", "persistent"}},
		{"canonical override on wire", " low ", "low", []string{"low", "medium", "max", "ultra", "persistent"}},
		{"last common in template order", "max", "low", []string{"medium", "low", "max", "persistent"}},
		{"mode cannot be an override", "persistent", "medium", []string{"low", "medium", "persistent"}},
		{"no selectable common preset", "high", "", []string{"high", "ultra", "persistent"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			levels := make([]any, 0, len(tc.efforts))
			for _, effort := range tc.efforts {
				levels = append(levels, map[string]any{"effort": effort, "description": "custom"})
			}
			entry := map[string]any{
				"supported_reasoning_levels": levels, "default_reasoning_level": tc.efforts[0],
				"multi_agent_reasoning_effort": tc.override,
				"model_messages":               map[string]any{"persistent_instructions": "custom guidance"},
			}
			applyCodexClientWorkModes(entry, info, true, true)
			sanitizeCodexClientReasoningMetadata(entry)
			raw, err := json.Marshal(entry)
			if err != nil {
				t.Fatal(err)
			}
			model := gjson.ParseBytes(raw)
			if resolvedCatalogUltra(model) != tc.want || model.Get("default_reasoning_level").Str != tc.efforts[0] ||
				model.Get("supported_reasoning_levels.0.description").Str != "custom" ||
				!model.Get(`supported_reasoning_levels.#(effort=="persistent")`).Exists() ||
				model.Get("model_messages.persistent_instructions").Str != "custom guidance" {
				t.Error("unexpected Ultra fallback or changed unrelated custom metadata")
			}
		})
	}
}

func TestCodexClientUltraRetainsNativeFallback(t *testing.T) {
	// The stock template relies on the client's Max fallback.
	model := CodexClientModelsResponse([]map[string]any{{"id": "gpt-5.6-sol"}})["models"].([]map[string]any)[0]
	raw, err := json.Marshal(model)
	if err != nil {
		t.Fatal(err)
	}
	if model["multi_agent_reasoning_effort"] != nil || resolvedCatalogUltra(gjson.ParseBytes(raw)) != "max" {
		t.Fatal("unconstrained Ultra changed the native template's implicit fallback")
	}
}
