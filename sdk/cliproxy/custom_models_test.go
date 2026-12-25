package cliproxy

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

const sampleProvider = "sdk-sample"

type sampleCatalogExecutor struct{ coreauth.ProviderExecutor }

func (*sampleCatalogExecutor) Identifier() string { return sampleProvider }

func buildWithCustomCatalog(t *testing.T, b *Builder) *Service {
	t.Helper()
	dir := t.TempDir()
	svc, err := b.WithConfig(&config.Config{AuthDir: dir}).WithConfigPath(filepath.Join(dir, "config.yaml")).Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := svc.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return svc
}

func TestCustomCatalogFollowsCredentialLifecycle(t *testing.T) {
	entry := &ModelInfo{ID: " example ", SupportedParameters: []string{"seed"}, Thinking: &registry.ThinkingSupport{Levels: []string{"high"}}}
	b := NewIsolatedBuilder().WithCustomProviderModels(" SDK-Sample ", []*ModelInfo{
		entry, nil, {ID: ""}, {ID: "EXAMPLE", DisplayName: "duplicate"}, {ID: "exclude"},
	})
	entry.ID = "other"
	entry.SupportedParameters[0] = "changed"
	entry.Thinking.Levels[0] = "low"
	svc := buildWithCustomCatalog(t, b)
	manager := svc.coreManager
	manager.RegisterExecutor(&sampleCatalogExecutor{})
	b.WithCustomProviderModels(sampleProvider, nil)
	other := buildWithCustomCatalog(t, b)
	other.coreManager.RegisterExecutor(&sampleCatalogExecutor{})
	auth := &coreauth.Auth{ID: "file", Provider: sampleProvider, Status: coreauth.StatusActive, Attributes: map[string]string{"excluded_models": "excl*"}}
	svc.applyCoreAuthAddOrUpdate(t.Context(), auth)
	requireModels := func(want ...string) {
		t.Helper()
		models := svc.modelDirectory().GetModelsForClient(auth.ID)
		if len(models) != len(want) {
			t.Fatalf("expected %v, got %d models", want, len(models))
		}
		for _, id := range want {
			if !svc.modelDirectory().ClientSupportsModel(auth.ID, id) {
				t.Errorf("missing %q", id)
			}
		}
	}
	requireModels("example")
	got := svc.modelDirectory().GetModelsForClient(auth.ID)[0]
	if got.Thinking == nil || got.Thinking.Levels[0] != "high" || got.SupportedParameters[0] != "seed" {
		t.Fatal("shared mutable catalog")
	}
	other.applyCoreAuthAddOrUpdate(t.Context(), auth)
	if other.modelDirectory().ClientSupportsModel(auth.ID, "example") {
		t.Fatal("declarations crossed service boundary")
	}
	auth.Disabled = true
	svc.applyCoreAuthAddOrUpdate(t.Context(), auth)
	requireModels()
	auth.Disabled = false
	auth.Prefix = "group"
	auth.Attributes = nil
	svc.applyCoreAuthAddOrUpdate(t.Context(), auth)
	requireModels("example", "exclude", "group/example", "group/exclude")
	svc.applyCoreAuthRemoval(t.Context(), auth.ID)
	requireModels()
}

func TestCustomCatalogNeedsHostExecutor(t *testing.T) {
	svc := buildWithCustomCatalog(t, NewIsolatedBuilder().WithCustomProviderModels(sampleProvider, []*ModelInfo{{ID: "example"}}))
	m := svc.coreManager
	auth := &coreauth.Auth{ID: "file", Provider: sampleProvider}
	check := func(want bool) {
		t.Helper()
		svc.ensureExecutorsForAuth(auth)
		svc.registerModelsForAuth(auth)
		if got := m.HasExplicitExecutor(sampleProvider); got != want {
			t.Errorf("explicit binding %v, want %v", got, want)
		}
		if got := svc.modelDirectory().ClientSupportsModel(auth.ID, "example"); got != want {
			t.Errorf("model support %v, want %v", got, want)
		}
	}
	check(false)
	m.RegisterFallbackExecutor(&sampleCatalogExecutor{})
	check(false)
	m.RegisterExecutor(&sampleCatalogExecutor{})
	check(true)
	auth.Status = coreauth.StatusDisabled
	svc.registerModelsForAuth(auth)
	if svc.modelDirectory().ClientSupportsModel(auth.ID, "example") {
		t.Error("disabled credential published custom models")
	}
	auth.Status = coreauth.StatusActive
	m.UnregisterExecutor(sampleProvider)
	check(false)
	svc.ensureExecutorsForAuth(&coreauth.Auth{ID: "config", Provider: "openai-compatibility", Attributes: map[string]string{"compat_name": sampleProvider}})
	if _, ok := m.Executor(sampleProvider); ok {
		t.Error("custom credentials handed to fallback after unregistration")
	}
}

func TestCustomCatalogDoesNotReplaceConfiguredModels(t *testing.T) {
	b := NewIsolatedBuilder()
	for _, provider := range []string{sampleProvider, "gemini", "openai-compatibility"} {
		b.WithCustomProviderModels(provider, []*ModelInfo{{ID: "custom-only"}})
	}
	svc := buildWithCustomCatalog(t, b)
	svc.coreManager.RegisterExecutor(&sampleCatalogExecutor{})
	svc.cfg.OpenAICompatibility = []config.OpenAICompatibility{{Name: sampleProvider, BaseURL: "https://api.example.com/v1", Models: []config.OpenAICompatibilityModel{{Name: "configured"}}}}
	auth := &coreauth.Auth{ID: "file", Provider: sampleProvider}
	svc.registerModelsForAuth(auth)
	dir := svc.modelDirectory()
	if !dir.ClientSupportsModel(auth.ID, "configured") || dir.ClientSupportsModel(auth.ID, "custom-only") {
		t.Fatal("custom models overrode compatibility configuration")
	}
	svc.cfg.OpenAICompatibility[0].Disabled = true
	svc.registerModelsForAuth(auth)
	if len(dir.GetModelsForClient(auth.ID)) != 0 {
		t.Error("disabled channel reactivated a custom catalog")
	}
	auth.Provider = "gemini"
	svc.ensureExecutorsForAuth(auth)
	svc.registerModelsForAuth(auth)
	if len(dir.GetModelsForClient(auth.ID)) == 0 || dir.ClientSupportsModel(auth.ID, "custom-only") {
		t.Error("custom catalog shadowed built-in models")
	}
}
