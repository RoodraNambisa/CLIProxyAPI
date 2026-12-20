package registry

import (
	"encoding/json"
	"reflect"
	"testing"
)

func assertCodexModelsDoNotContain(t *testing.T, models []*ModelInfo, modelID string) {
	t.Helper()
	for _, model := range models {
		if model == nil {
			continue
		}
		if model.ID == modelID {
			t.Fatalf("expected codex models to exclude %q", modelID)
		}
	}
}

func assertCodexModelsContain(t *testing.T, models []*ModelInfo, modelID string) {
	t.Helper()
	for _, model := range models {
		if model == nil {
			continue
		}
		if model.ID == modelID {
			return
		}
	}
	t.Fatalf("expected codex models to include %q", modelID)
}

func TestGetCodexFreeModels_NoLongerIncludesBuiltInImageModel(t *testing.T) {
	assertCodexModelsDoNotContain(t, GetCodexFreeModels(), "gpt-image-2")
}

func TestGetCodexTeamModels_NoLongerIncludesBuiltInImageModel(t *testing.T) {
	assertCodexModelsDoNotContain(t, GetCodexTeamModels(), "gpt-image-2")
}

func TestGetCodexPlusModels_NoLongerIncludesBuiltInImageModel(t *testing.T) {
	assertCodexModelsDoNotContain(t, GetCodexPlusModels(), "gpt-image-2")
}

func TestCodexRetiredModelsOnlyRetainExplicitAliasMetadata(t *testing.T) {
	for tier, models := range map[string][]*ModelInfo{
		"free": GetCodexFreeModels(), "plus": GetCodexPlusModels(), "team": GetCodexTeamModels(), "pro": GetCodexProModels(),
	} {
		for _, id := range []string{codexSparkModelID, "gpt-5.4", "gpt-5.4-mini", "gpt-5.5"} {
			assertCodexModelsDoNotContain(t, models, id)
			allowed := (id != codexSparkModelID || tier == "pro") && (id != "gpt-5.4" || tier != "free")
			if (LegacyModelAlias("codex", id, tier) != nil) != allowed {
				t.Errorf("%s: alias metadata for %s, want %t", tier, id, allowed)
			}
		}
	}
}

func TestGetCodexProModels_NoLongerIncludesBuiltInImageModel(t *testing.T) {
	assertCodexModelsDoNotContain(t, GetCodexProModels(), "gpt-image-2")
}

func TestGetCodexPlusModels_ExcludesSpark(t *testing.T) {
	models := GetCodexPlusModels()
	if len(models) == 0 {
		t.Fatal("expected codex plus models to be non-empty")
	}
	for _, model := range models {
		if model == nil {
			continue
		}
		if model.ID == codexSparkModelID {
			t.Fatalf("expected codex plus models to exclude %q", codexSparkModelID)
		}
	}
}

func TestCodexClientFallbackIsNotADiscoverablePlanModel(t *testing.T) {
	embedded, _ := CodexClientMinimumVersions("gpt-5.5")
	if embedded == "" {
		t.Fatal("missing fallback")
	}
	for _, plan := range [][]*ModelInfo{GetCodexFreeModels(), GetCodexPlusModels(), GetCodexTeamModels(), GetCodexProModels()} {
		assertCodexModelsContain(t, plan, "gpt-6-chat-thinking")
	}
}

func TestGetCodexModels_GPT56Availability(t *testing.T) {
	assertCodexModelsDoNotContain(t, GetCodexFreeModels(), "gpt-5.6-sol")
	assertCodexModelsContain(t, GetCodexFreeModels(), "gpt-5.6-terra")
	assertCodexModelsContain(t, GetCodexFreeModels(), "gpt-5.6-luna")
	assertCodexModelsContain(t, GetCodexPlusModels(), "gpt-5.6-sol")
	assertCodexModelsContain(t, GetCodexTeamModels(), "gpt-5.6-sol")
	assertCodexModelsContain(t, GetCodexProModels(), "gpt-5.6-sol")
}

func TestGetCodexModels_AutoReviewAvailability(t *testing.T) {
	assertCodexModelsContain(t, GetCodexFreeModels(), "codex-auto-review")
	assertCodexModelsContain(t, GetCodexPlusModels(), "codex-auto-review")
	assertCodexModelsContain(t, GetCodexTeamModels(), "codex-auto-review")
	assertCodexModelsContain(t, GetCodexProModels(), "codex-auto-review")
}

func TestGetXAIModelsIncludesMediaBuiltins(t *testing.T) {
	models := GetXAIModels()
	want := map[string]bool{
		xaiBuiltinImageModelID:          false,
		xaiBuiltinImageQualityModelID:   false,
		xaiBuiltinVideoModelID:          false,
		xaiBuiltinVideo15PreviewModelID: false,
	}

	for _, model := range models {
		if model == nil {
			continue
		}
		if _, ok := want[model.ID]; ok {
			want[model.ID] = true
		}
	}

	for modelID, found := range want {
		if !found {
			t.Fatalf("expected xAI models to include %q", modelID)
		}
	}
}

func TestGetStaticModelDefinitionsByChannel_XAIAliases(t *testing.T) {
	for _, channel := range []string{"xai", "x-ai", "grok"} {
		if models := GetStaticModelDefinitionsByChannel(channel); len(models) == 0 {
			t.Fatalf("expected %q channel to return xAI models", channel)
		}
	}
}

func TestGetAntigravityModelsMatchesUpstreamCatalog(t *testing.T) {
	var bundled staticModelsJSON
	if err := json.Unmarshal(embeddedModelsJSON, &bundled); err != nil {
		t.Fatal(err)
	}
	models := GetAntigravityModels()
	if len(models) == 0 || !reflect.DeepEqual(models, bundled.Antigravity) {
		t.Fatal("published models, order or metadata differ from the locked Antigravity catalog")
	}
	for _, m := range models {
		if m == nil || m.Object != "model" || m.OwnedBy != "antigravity" || m.Type != "antigravity" {
			t.Fatalf("invalid Antigravity metadata: %#v", m)
		}
	}
	for _, id := range []string{"gemini-4-argon-high", "gemini-4-neon-xhigh", "gemini-3.8-flash-high", "gemini-3.5-flash-lite"} {
		m := LookupStaticModelInfoForProvider(id, "antigravity")
		if m == nil || m.Name != id || m.ContextLength <= 0 || m.MaxCompletionTokens <= 0 || m.Thinking == nil || len(m.Thinking.Levels) == 0 || !m.SupportsWebSearch {
			t.Errorf("incomplete metadata for %s: %+v", id, m)
		}
	}
}

func TestClientSupportsWebSearchUsesSelectedClientAndUpstreamModel(t *testing.T) {
	registryRef := GetGlobalRegistry()
	registryRef.RegisterClient("test-antigravity-websearch-capable", "antigravity", []*ModelInfo{
		{ID: "team-a/search-capable", UpstreamID: "gemini-web-search-test", SupportsWebSearch: true},
	})
	registryRef.RegisterClient("test-antigravity-websearch-unsupported", "antigravity", []*ModelInfo{
		{ID: "team-b/search-capable", UpstreamID: "gemini-web-search-test"},
	})
	t.Cleanup(func() {
		registryRef.UnregisterClient("test-antigravity-websearch-capable")
		registryRef.UnregisterClient("test-antigravity-websearch-unsupported")
	})

	if !registryRef.ClientSupportsWebSearch("test-antigravity-websearch-capable", "gemini-web-search-test(high)") {
		t.Fatal("selected capable client should support its resolved upstream model")
	}
	if registryRef.ClientSupportsWebSearch("test-antigravity-websearch-unsupported", "gemini-web-search-test") {
		t.Fatal("selected unsupported client must not inherit another client's capability")
	}
	if registryRef.ClientSupportsWebSearch("test-antigravity-websearch-capable", "team-a/search-capable") {
		t.Fatal("execution capability lookup must use the resolved upstream model, not the public alias")
	}
	if registryRef.ClientSupportsWebSearch("unknown-client", "gemini-web-search-test") {
		t.Fatal("unknown client must not support web search")
	}
}

func TestRetiredModelsDoNotOverrideCurrentProviderOrCustomSource(t *testing.T) {
	preserveModelCatalogs(t)
	const id = "gemini-3.5-flash-lite"
	for _, provider := range []string{"antigravity", "gemini"} {
		info := LookupStaticModelInfoForProvider(id, provider)
		if info == nil || info.Type != provider {
			t.Fatalf("%s: shared slug returned wrong source: %+v", provider, info)
		}
	}
	for _, provider := range []string{"codex", "vertex", "antigravity"} {
		if len(retiredModels()[provider]) == 0 {
			t.Fatalf("missing metadata %s", provider)
		}
	}
	current := getModels()
	custom := *current
	custom.custom = true
	changed := modelsCatalogStore.publishModels(&custom)
	if len(changed) != 3 {
		t.Fatalf("providers requiring alias re-evaluation: %v", changed)
	}
	if LegacyModelAlias("codex", "gpt-5.5", "pro") != nil || LookupStaticModelInfo("gpt-5.5") != nil {
		t.Fatal("older metadata overrode custom catalog")
	}
}

func TestOlderSourcesUseBundledOptionalSections(t *testing.T) {
	preserveModelCatalogs(t)
	current := getModels()
	older := *current
	older.GoogleUltra, older.Meta, older.Copilot = nil, nil, nil
	if changed := modelsCatalogStore.publishModels(&older); len(changed) > 0 {
		t.Fatalf("identical effective catalog triggered refresh: %v", changed)
	}
	for provider, read := range map[string]func() []*ModelInfo{"copilot": GetCopilotModels, "meta": GetMetaModels, "google-ultra": GetGoogleUltraModels} {
		got := read()
		if len(got) == 0 || !reflect.DeepEqual(got, current.modelsForLookup(provider)) {
			t.Errorf("fallback drift for %s", provider)
			continue
		}
		got[0].ID = "mutated"
		if read()[0].ID == "mutated" {
			t.Errorf("%s fallback was not cloned", provider)
		}
	}
}
