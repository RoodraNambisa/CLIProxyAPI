package registry

import (
	"fmt"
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

func TestCodexCatalogRemainingRoute(t *testing.T) {
	r := newTestModelRegistry()
	const id = "shared"
	a := &ModelInfo{ID: id, UpstreamID: "gpt-6.3-astra", Thinking: &ThinkingSupport{
		Levels: []string{"medium", "low"}, Modes: []string{"ultra", "persistent"},
	}}
	b := &ModelInfo{ID: id, UpstreamID: "different", Thinking: &ThinkingSupport{
		Levels: []string{"high"}, Modes: []string{"ultra", "persistent"},
	}}
	r.RegisterClient("a", "codex", []*ModelInfo{a})
	r.RegisterClient("b", "codex", []*ModelInfo{b})
	before := r.GetModelCatalogForClient("openai", "b").Metadata[id]
	check := func(state string, want *ModelInfo) {
		t.Helper()
		for scope, m := range map[string]*ModelInfo{
			"global":       r.GetOpenAIModelCatalog().Metadata[id],
			"provider":     r.GetModelCatalogForProviders("openai", []string{"codex"}).Metadata[id],
			"clients":      r.GetModelCatalogForClients("openai", []string{"b", "a", "a"}, nil).Metadata[id],
			"SDK":          r.CodexClientModelInfo(id),
			"provider SDK": r.GetAvailableModelsByProvider("codex")[0],
		} {
			if m == nil || m.Thinking == nil || m.UpstreamID != want.UpstreamID ||
				!slices.Equal(m.Thinking.Levels, want.Thinking.Levels) || !slices.Equal(m.Thinking.Modes, want.Thinking.Modes) {
				t.Errorf("%s/%s: expected the remaining route's template, effort order and modes", state, scope)
			}
		}
	}
	r.SuspendClientModel("b", id, "manual")
	check("suspended owner", a)
	r.SetClientModelAvailability(func() ClientModelAvailability { return ClientModelAvailability{"b": {id: {}}} })
	check("both gated and suspended", a)
	r.ResumeClientModel("b", id)
	check("gated owner", a)
	r.SetClientModelAvailability(nil)
	r.SuspendClientModel("a", id, "manual")
	check("suspended non-owner", b)
	r.ResumeClientModel("a", id)
	r.UnregisterClient("b")
	check("removed owner", a)
	if !slices.Equal(before.Thinking.Levels, b.Thinking.Levels) || !slices.Equal(r.CodexCatalogForAttempt("a").Model(id, a.UpstreamID).Thinking.Levels, a.Thinking.Levels) {
		t.Fatal("catalog changed a previous snapshot or route declaration")
	}
}

func TestCodexCatalogSingleAvailabilitySnapshot(t *testing.T) {
	r := newTestModelRegistry()
	for _, client := range []string{"a", "b"} {
		r.RegisterClient(client, "codex", []*ModelInfo{{ID: "one"}, {ID: "two"}})
	}
	for scope, read := range map[string]func() ModelCatalogSnapshot{
		"global":   r.GetOpenAIModelCatalog,
		"provider": func() ModelCatalogSnapshot { return r.GetModelCatalogForProviders("openai", []string{"codex"}) },
	} {
		calls := 0
		r.SetClientModelAvailability(func() ClientModelAvailability {
			calls++
			if calls == 1 {
				return nil
			}
			return ClientModelAvailability{"a": {"one": {}, "two": {}}, "b": {"one": {}, "two": {}}}
		})
		catalog := read()
		if len(catalog.Models) != 2 || len(catalog.Providers["one"]) != 1 || len(catalog.Providers["two"]) != 1 {
			t.Errorf("%s: mixed availability snapshots in a single catalog", scope)
		}
	}
}

func TestCodexCatalogUltraEffortScopes(t *testing.T) {
	r := newTestModelRegistry()
	const id = "shared"
	register := func(client, provider string, levels ...string) {
		model := &ModelInfo{ID: id, Thinking: &ThinkingSupport{Levels: levels, Modes: []string{"ultra", "persistent"}}}
		r.RegisterClient(client, provider, []*ModelInfo{model, model})
	}
	register("outside", "codex", "high")
	register("a", "codex", "low", "medium")
	register("b", "codex", "medium", "high")
	assert := func(label string, m *ModelInfo, want ...string) {
		t.Helper()
		if m == nil || !m.SupportsCodexPersistent() {
			t.Fatalf("%s: lost the independent persistent declaration", label)
		}
		var got []string
		if slices.Contains(m.Thinking.Modes, "ultra") {
			for _, level := range m.Thinking.Levels {
				if m.AllowsCodexUltraEffort(level) {
					got = append(got, level)
				}
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s: got candidates %v, want %v", label, got, want)
		}
	}
	assert("global", r.CodexClientModelInfo(id))
	scoped := r.GetModelCatalogForClients("openai", []string{"b", "a", "a"}, []string{"codex"}).Metadata[id]
	assert("allowlist", scoped, "medium")
	assert("target", r.GetModelCatalogForClient("openai", "b").Metadata[id], "medium", "high")
	assert("attempt", r.CodexCatalogForAttempt("b").Model(id, id), "medium", "high")
	for _, reason := range []string{"quota", "model_not_found"} {
		r.SuspendClientModel("outside", id, reason)
		assert(reason, r.CodexClientModelInfo(id))
	}
	r.SuspendClientModel("outside", id, "manual")
	assert("suspended", r.GetOpenAIModelCatalog().Metadata[id], "medium")
	r.SetClientModelAvailability(func() ClientModelAvailability { return ClientModelAvailability{"outside": {id: {}}} })
	assert("suspension plus gate", r.CodexClientModelInfo(id), "medium")
	r.SetClientModelAvailability(nil)
	register("outside", "other", "high")
	assert("provider", r.GetModelCatalogForProviders("openai", []string{"codex"}).Metadata[id], "medium")
	r.RegisterClient("a", "codex", []*ModelInfo{{ID: "replacement"}})
	assert("removed model", r.GetModelCatalogForProviders("openai", []string{"codex"}).Metadata[id], "medium", "high")
	assert("pinned allowlist", scoped, "medium")
	// A client can republish a catalog record as a standalone declaration.
	standalone := newTestModelRegistry()
	standalone.RegisterClient("only", "codex", []*ModelInfo{scoped})
	assert("republished declaration", standalone.CodexClientModelInfo(id), "medium", "high")
	assert("original allowlist", scoped, "medium")
}

func BenchmarkCodexSharedCatalog(b *testing.B) {
	for _, routes := range []int{2, 128} {
		b.Run(fmt.Sprintf("1024_models_%d_routes", routes), func(b *testing.B) {
			r := newTestModelRegistry()
			models := make([]*ModelInfo, 1024)
			for i := range models {
				models[i] = &ModelInfo{ID: fmt.Sprintf("alias-%d", i), UpstreamID: "gpt-6.3-astra"}
			}
			for i := range routes {
				levels := []string{"low", "medium", "high"}
				if i%2 == 0 {
					levels = []string{"medium", "xhigh", "max"}
				}
				for _, m := range models {
					m.Thinking = &ThinkingSupport{Levels: levels, Modes: []string{"ultra", "persistent"}}
				}
				r.RegisterClient(fmt.Sprint(i), "codex", models)
			}
			b.ReportAllocs()
			for b.Loop() {
				if len(r.GetOpenAIModelCatalog().Metadata) != len(models) {
					b.Fatal("incomplete catalog")
				}
			}
		})
	}
}
