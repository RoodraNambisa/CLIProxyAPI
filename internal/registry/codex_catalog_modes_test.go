package registry

import (
	"slices"
	"testing"
)

func TestCodexCatalogModesAcrossScopes(t *testing.T) {
	r := newTestModelRegistry()
	const id = "shared"
	register := func(client, provider string, modes ...string) {
		model := &ModelInfo{ID: id, UpstreamID: "gpt-6.3-astra", Thinking: &ThinkingSupport{
			Levels: []string{"low", "medium"}, Modes: modes,
		}}
		r.RegisterClient(client, provider, []*ModelInfo{model, model})
	}
	check := func(label string, want ...string) {
		t.Helper()
		for scope, model := range map[string]*ModelInfo{
			"global":   r.GetOpenAIModelCatalog().Metadata[id],
			"provider": r.GetModelCatalogForProviders("openai", []string{"codex"}).Metadata[id],
			"clients":  r.GetModelCatalogForClients("openai", []string{"a", "b", "a"}, []string{"codex"}).Metadata[id],
			"SDK":      r.CodexClientModelInfo(id),
		} {
			if model == nil {
				t.Fatalf("%s/%s: missing shared model", label, scope)
			}
			if model.Thinking == nil || !slices.Equal(model.Thinking.Modes, want) {
				t.Errorf("%s/%s: want modes %v, got %+v", label, scope, want, model.Thinking)
			}
		}
	}
	register("a", "codex", "ultra")
	register("b", "codex", "ultra", "persistent")
	check("shared", "ultra")
	snapshot := r.GetModelCatalogForClient("openai", "b")
	register("a", "codex", "ultra")
	check("reversed", "ultra")
	r.SuspendClientModel("a", id, "manual")
	check("suspended", "ultra", "persistent")
	r.ResumeClientModel("a", id)
	check("resumed", "ultra")
	r.SetClientModelAvailability(func() ClientModelAvailability { return ClientModelAvailability{"a": {id: {}}} })
	check("gated", "ultra", "persistent")
	r.SetClientModelAvailability(nil)
	register("a", "codex", "persistent")
	register("b", "codex", "ultra", "persistent")
	check("persistent only", "persistent")
	register("b", "codex", "ultra")
	check("no common mode")
	if !slices.Equal(snapshot.Metadata[id].Thinking.Modes, []string{"ultra", "persistent"}) ||
		!slices.Equal(r.CodexCatalogForAttempt("a").Model(id, "gpt-6.3-astra").Thinking.Modes, []string{"persistent"}) {
		t.Fatal("shared catalog mutated a targeted snapshot or selected attempt")
	}
	register("b", "other", "ultra")
	if got := r.GetModelCatalogForProviders("openai", []string{"codex"}).Metadata[id].Thinking.Modes; !slices.Equal(got, []string{"persistent"}) {
		t.Fatalf("provider change affected the Codex-only catalog: %v", got)
	}
	r.UnregisterClient("b")
	check("unregistered", "persistent")
}
