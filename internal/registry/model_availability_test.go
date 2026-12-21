package registry

import (
	"testing"
	"time"
)

func TestClientModelAvailabilityRechecksEmptySnapshot(t *testing.T) {
	r := newTestModelRegistry()
	var view ClientModelAvailability
	r.SetClientModelAvailability(func() ClientModelAvailability { return view })
	if !r.ClientModelAvailable("a", "m") {
		t.Fatal("ungated route was unavailable")
	}
	view = ClientModelAvailability{"a": {"m": {}}}
	if r.ClientModelAvailable("a", "m") || !r.ClientModelAvailable("b", "m") {
		t.Fatal("new gate was missed or applied to another client")
	}
	view = nil
	if !r.ClientModelAvailable("a", "m") {
		t.Fatal("stale gate was retained after removal")
	}
}

func TestTemporaryModelAvailabilityPreservesAcquisitionCatalog(t *testing.T) {
	r := newTestModelRegistry()
	r.RegisterClient("a", "codex", []*ModelInfo{{ID: "shared"}, {ID: "only-a"}})
	r.RegisterClient("b", "xai", []*ModelInfo{{ID: "shared"}})
	// Prime the ordinary cache before enabling gating.
	_ = r.GetAvailableModels("openai")
	view := ClientModelAvailability{"a": {"shared": {}, "only-a": {}}}
	r.SetClientModelAvailability(func() ClientModelAvailability { return view })
	if len(r.GetModelsForClient("a")) != 2 || !r.ClientSupportsModel("a", "only-a") {
		t.Fatal("hidden route was removed from the acquisition catalog")
	}
	if len(r.GetSelectableModelsForClient("a")) != 0 || r.ClientModelAvailable("a", "shared") {
		t.Fatal("hidden credential model remained selectable")
	}
	for _, models := range [][]map[string]any{r.GetAvailableModels("openai"), r.GetOpenAIModelCatalog().Models} {
		if len(models) != 1 || models[0]["id"] != "shared" {
			t.Fatalf("global catalog=%v", models)
		}
	}
	if len(r.GetModelCatalogForProviders("openai", []string{"codex"}).Models) != 0 || len(r.GetAvailableModelsByProvider("codex")) != 0 || len(r.GetModelCatalogForClients("openai", []string{"a"}, nil).Models) != 0 || len(r.GetModelCatalogForClient("openai", "a").Models) != 0 {
		t.Fatal("restricted catalog exposed a hidden model")
	}
	if providers := r.GetModelProviders("shared"); len(providers) != 1 || providers[0] != "xai" || r.GetModelCount("shared") != 1 {
		t.Fatal("hidden provider still supplied shared model")
	}
	r.SuspendClientModel("a", "only-a", "manual")
	view = ClientModelAvailability{"a": {"shared": time.Now().Add(time.Hour), "only-a": time.Now().Add(time.Hour)}}
	if !r.ClientModelAvailable("a", "shared") || len(r.GetModelProviders("shared")) != 2 {
		t.Fatal("new valid State did not restore route immediately")
	}
	if len(r.GetModelProviders("only-a")) != 0 {
		t.Fatal("State recovery cleared an unrelated suspension")
	}
	view = ClientModelAvailability{"a": {"shared": time.Now().Add(-time.Second)}}
	if r.ClientModelAvailable("a", "shared") || len(r.GetModelCatalogForClient("openai", "a").Models) != 1 {
		t.Fatal("expiry did not remove the model without a new snapshot")
	}
	view = nil
	if !r.ClientModelAvailable("a", "shared") || len(r.GetModelProviders("shared")) != 2 {
		t.Fatal("policy removal retained gating")
	}
}

func TestCodexUpdatesAcrossCatalogScopes(t *testing.T) {
	r := newTestModelRegistry()
	const id = "shared"
	register := func(client, provider string, enabled bool) {
		m := &ModelInfo{ID: id, UpstreamID: "upstream", SupportConfigurationUpdate: enabled}
		r.RegisterClient(client, provider, []*ModelInfo{m, m})
	}
	check := func(want bool, clients ...string) {
		t.Helper()
		for _, info := range r.GetAvailableModelsByProvider("codex") {
			if info.ID == id && info.SupportConfigurationUpdate != want {
				t.Errorf("provider SDK: updates=%v, want %v", info.SupportConfigurationUpdate, want)
			}
		}
		for name, catalog := range map[string]ModelCatalogSnapshot{
			"shared":   r.GetOpenAIModelCatalog(),
			"provider": r.GetModelCatalogForProviders("openai", []string{"codex"}),
			"clients":  r.GetModelCatalogForClients("openai", clients, []string{"codex"}),
		} {
			if m := catalog.Metadata[id]; m == nil || m.SupportConfigurationUpdate != want {
				t.Errorf("%s: updates want %v, model=%+v", name, want, m)
			}
		}
	}
	register("a", "codex", true)
	register("b", "codex", false)
	check(false, "a", "b")
	if !r.GetModelCatalogForClient("openai", "a").Metadata[id].SupportConfigurationUpdate ||
		!r.GetModelCatalogForClients("openai", []string{"a"}, nil).Metadata[id].SupportConfigurationUpdate {
		t.Fatal("restricted catalog lost selected client's update capability")
	}
	if model := r.CodexCatalogForAttempt("a").Model(id, "upstream"); model == nil || !model.SupportConfigurationUpdate {
		t.Fatal("missing selected client's model alias")
	}
	if r.CodexCatalogForAttempt("a").Model(id, "unrelated") != nil {
		t.Fatal("unrelated target matched a public alias")
	}
	register("a", "codex", true)
	check(false, "b", "a", "a")
	r.SetClientModelAvailability(func() ClientModelAvailability { return ClientModelAvailability{"b": {id: {}}} })
	check(true, "a", "b")
	r.SetClientModelAvailability(func() ClientModelAvailability { return ClientModelAvailability{"a": {id: {}}} })
	check(false, "a", "b")
	r.SetClientModelAvailability(nil)
	if model := r.CodexCatalogForAttempt("a").Model(id, "UPSTREAM"); model == nil || !model.SupportConfigurationUpdate {
		t.Fatal("case variation lost the alias target")
	}
	r.SuspendClientModel("b", id, "manual")
	check(true, "a", "b")
	r.ResumeClientModel("b", id)
	check(false, "a", "b")
	register("b", "codex", true)
	check(true, "a", "b")
	register("b", "codex", false)
	check(false, "a", "b")
	register("b", "other", false)
	if m := r.GetModelCatalogForProviders("openai", []string{"codex"}).Metadata[id]; m == nil || !m.SupportConfigurationUpdate {
		t.Fatal("provider change leaked into Codex's catalog")
	}
	register("b", "codex", false)
	r.UnregisterClient("b")
	check(true, "a")
	register("c", "codex", false)
	r.RegisterClient("a", "codex", []*ModelInfo{{ID: "other"}})
	check(false, "c")
	r.UnregisterClient("a")
	register("c", "codex", true)
	check(true, "c")
}

func TestGetAvailableModelsByProviderKeepsRegisteredEmptySlice(t *testing.T) {
	for _, provider := range []string{"codex", "xai"} {
		r := newTestModelRegistry()
		r.RegisterClient("a", provider, []*ModelInfo{{ID: "shared"}})
		r.SuspendClientModel("a", "shared", "manual")
		if got := r.GetAvailableModelsByProvider(provider); got == nil || len(got) != 0 {
			t.Errorf("expected empty list for suspended %s, got %#v", provider, got)
		}
		r.UnregisterClient("a")
		if got := r.GetAvailableModelsByProvider(provider); got != nil {
			t.Errorf("expected nil after unregistering %s, got %#v", provider, got)
		}
	}
}
