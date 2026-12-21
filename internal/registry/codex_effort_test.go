package registry

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
)

func isolateEffortRefresh(t *testing.T, callback func([]string)) {
	t.Helper()
	modelRefreshes.mu.Lock()
	pending := modelRefreshes.pending
	modelRefreshes.pending = nil
	modelRefreshes.mu.Unlock()
	sub := NewModelRefreshSubscription(func(_ context.Context, providers []string) { callback(providers) })
	t.Cleanup(func() {
		sub.Stop()
		modelRefreshes.mu.Lock()
		modelRefreshes.pending = pending
		modelRefreshes.mu.Unlock()
	})
	sub.Start()
}

func TestCodexEffortUpdatesFollowClientCatalog(t *testing.T) {
	preserveModelCatalogs(t)
	// Use the same slug on all four plans, with stale, absent and disabled declarations.
	var ordinary map[string]json.RawMessage
	if err := json.Unmarshal(embeddedModelsJSON, &ordinary); err != nil {
		t.Fatal(err)
	}
	ordinary["codex-free"] = json.RawMessage(`[{"id":"gpt-5.5","support_configuration_update":true}]`)
	ordinary["codex-team"] = json.RawMessage(`[{"id":"gpt-5.5","SUPPORT_CONFIGURATION_UPDATE":false}]`)
	ordinary["codex-plus"] = json.RawMessage(`[{"id":"gpt-5.5","support_configuration_update":false}]`)
	ordinary["codex-pro"] = json.RawMessage(`[{"id":"gpt-5.5"}]`)
	ordinary["xai"] = json.RawMessage(`[{"id":"gpt-5.5","support_configuration_update":true}]`)
	raw, err := json.Marshal(ordinary)
	if err != nil {
		t.Fatal(err)
	}
	custom, err := parseOrdinaryCatalog(raw, "file")
	if err != nil {
		t.Fatal(err)
	}
	if err := loadModelsFromBytes(raw, "fixture"); err != nil {
		t.Fatal(err)
	}
	if getModels().CodexFree[0].SupportConfigurationUpdate || getModels().XAI[0].SupportConfigurationUpdate {
		t.Fatal("a stale declaration granted support without a matching client capability")
	}

	const alias = "tenant/assistant"
	var aliases staticModelsJSON
	aliases.CodexPro = []*ModelInfo{{ID: alias, UpstreamID: "gpt-5.5"}, {ID: "gpt-5.5", UpstreamID: "private"}}
	registry := newTestModelRegistry()
	register := func() {
		info := LookupStaticModelInfo("gpt-5.5")
		info.ID, info.UpstreamID = alias, info.ID
		registry.RegisterClientPreservingState("selected", "codex", []*ModelInfo{info})
	}
	register()
	var calls int
	isolateEffortRefresh(t, func(providers []string) {
		if !slices.Equal(providers, []string{"codex"}) {
			t.Errorf("unexpected providers %v", providers)
		}
		calls++
		register()
	})

	path := filepath.Join(t.TempDir(), "client.json")
	controller := catalogController{sources: CatalogSources{Codex: path}, local: true}
	const template = `{"models":[{"slug":"gpt-5.5","display_name":"fixture","minimal_client_version":"1",
        "priority":1,"visibility":"list","shell_type":"shell_command","supported_in_api":true,
        "support_verbosity":true,"truncation_policy":{"mode":"tokens","limit":1000},
        "experimental_supported_tools":[],"supported_reasoning_levels":[],
        "model_messages":{"instructions_template":"fixture"}`
	for _, tc := range []struct {
		name, fields              string
		enabled, changed, invalid bool
	}{
		{"enable", `,"supports_reasoning_effort_updates":true`, true, true, false},
		{"metadata", `,"supports_reasoning_effort_updates":true,"description":"other"`, true, true, false},
		{"invalid", `,"supports_reasoning_effort_updates":null`, true, false, true},
		{"disable", `,"supports_reasoning_effort_updates":false`, false, true, false},
		{"identical", `,"supports_reasoning_effort_updates":false`, false, false, false},
		{"reenable", `,"supports_reasoning_effort_updates":true`, true, true, false},
		{"remove flag", "", false, true, false},
	} {
		// Each step depends on the last successfully published snapshot.
		t.Log(tc.name)
		before := getModels()
		previous := before.CodexPro[0].SupportConfigurationUpdate
		pinned := registry.CodexCatalogForAttempt("selected")
		_, rev := GetCodexClientModelsSnapshot()
		// This ordinary refresh started first but will be published last.
		late, err := parseOrdinaryCatalog(raw, "default")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(template+tc.fields+`}]}`), 0600); err != nil {
			t.Fatal(err)
		}
		priorCalls := calls
		controller.refresh(t.Context(), clientCatalog, "fixture")
		status := controller.states[clientCatalog]
		if status.Changed != tc.changed || (status.Error != "") != tc.invalid {
			t.Fatalf("unexpected refresh status %+v", status)
		}
		if tc.changed {
			rev++
		}
		if _, got := GetCodexClientModelsSnapshot(); got != rev {
			t.Fatalf("revision %d, want %d", got, rev)
		}
		wantCalls := 0
		if previous != tc.enabled {
			wantCalls = 1
		}
		if calls-priorCalls != wantCalls || len(status.Providers) != wantCalls {
			t.Fatalf("callbacks=%d providers=%v, want %d", calls-priorCalls, status.Providers, wantCalls)
		}
		if changed := modelsCatalogStore.publishModels(late); len(changed) != 0 {
			t.Fatalf("stale ordinary snapshot changed effective plans: %v", changed)
		}
		modelsCatalogStore.mu.RLock()
		client := modelsCatalogStore.codex.index
		modelsCatalogStore.mu.RUnlock()
		aliases.ApplyCodexEffortUpdates(client)
		if aliases.CodexPro[0].SupportConfigurationUpdate != tc.enabled || aliases.CodexPro[1].SupportConfigurationUpdate {
			t.Fatal("alias capabilities followed the public ID instead of the upstream slug")
		}
		if custom.ApplyCodexEffortUpdates(client) || !custom.CodexFree[0].SupportConfigurationUpdate ||
			custom.CodexTeam[0].SupportConfigurationUpdate || custom.CodexPlus[0].SupportConfigurationUpdate || custom.CodexPro[0].SupportConfigurationUpdate {
			t.Fatal("client refresh overwrote a custom ordinary catalog")
		}
		after := getModels()
		if after.CodexPro[0].SupportConfigurationUpdate != tc.enabled || after.CodexFree[0].SupportConfigurationUpdate != tc.enabled ||
			after.CodexTeam[0].SupportConfigurationUpdate || after.CodexPlus[0].SupportConfigurationUpdate || after.XAI[0].SupportConfigurationUpdate {
			t.Fatal("effective plan flags ignored the template or an explicit opt-out")
		}
		if before.CodexPro[0].SupportConfigurationUpdate != previous || pinned.Model(alias, "gpt-5.5").SupportConfigurationUpdate != previous {
			t.Fatal("refresh mutated a pinned snapshot")
		}
		if info := registry.CodexCatalogForAttempt("selected").Model(alias, "gpt-5.5"); info == nil || info.SupportConfigurationUpdate != tc.enabled {
			t.Fatal("selected alias did not follow the refreshed plan")
		}
	}
}

func TestCodexEffortUpdatesEmbeddedPlansAndProviderScope(t *testing.T) {
	for tier, models := range map[string][]*ModelInfo{
		"free": GetCodexFreeModels(), "team": GetCodexTeamModels(), "plus": GetCodexPlusModels(), "pro": GetCodexProModels(),
	} {
		want := map[string]bool{"gpt-6-luna": true, "gpt-5.6-terra": false, "gpt-6-chat-thinking": false}
		if tier != "free" {
			want["gpt-6.2-astra"], want["gpt-6.3-astra"] = true, true
		}
		for id, enabled := range want {
			i := slices.IndexFunc(models, func(m *ModelInfo) bool { return m.ID == id })
			if i < 0 || models[i].SupportConfigurationUpdate != enabled {
				t.Errorf("%s: expected %s with support=%t", tier, id, enabled)
			}
		}
	}
	const id = "gpt-6.3-astra"
	r := GetGlobalRegistry()
	t.Cleanup(func() { r.UnregisterClient(t.Name()) })
	for _, provider := range []string{"", "codex", "xai"} {
		if provider != "" {
			r.RegisterClient(t.Name(), provider, []*ModelInfo{LookupStaticModelInfo(id)})
		}
		for _, other := range []string{"xai", "openai-compatibility"} {
			if info := LookupModelInfo(id, other); info == nil || info.Thinking == nil || info.SupportConfigurationUpdate {
				t.Fatalf("Codex capability leaked to %s after registering %q", other, provider)
			}
		}
	}
	if !LookupStaticModelInfo(id).SupportConfigurationUpdate {
		t.Fatal("provider filtering mutated the Codex plan")
	}
}

func TestCodexEffortUpdatesRegistryHookUsesPublishedRoute(t *testing.T) {
	r := newTestModelRegistry()
	hook := &capturingHook{registeredCh: make(chan registeredCall, 1)}
	r.SetHook(hook)
	model := LookupStaticModelInfo("gpt-6.2-astra")
	for _, provider := range []string{"codex", "xai"} {
		r.RegisterClient("fixture", provider, []*ModelInfo{model, model})
		call := <-hook.registeredCh
		if len(call.models) != 1 || call.models[0].SupportConfigurationUpdate != (provider == "codex") || !model.SupportConfigurationUpdate {
			t.Fatalf("wrong capability in %s hook or original model", provider)
		}
	}
}

func TestCodexEffortRefreshSerializesCallbacks(t *testing.T) {
	var active, calls atomic.Int32
	isolateEffortRefresh(t, func([]string) {
		if active.Add(1) != 1 {
			t.Error("overlapping registration callbacks")
		}
		runtime.Gosched()
		calls.Add(1)
		active.Add(-1)
	})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { modelRefreshes.notify([]string{"codex"}) })
	}
	wg.Wait()
	if calls.Load() != 8 {
		t.Fatal("lost a catalog refresh")
	}
}
