package cliproxy

import (
	"slices"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestImageModelRegistrationAndReloadAreProviderScoped(t *testing.T) {
	previous := &config.Config{SDKConfig: config.SDKConfig{Images: config.ImagesConfig{
		ImageModels: []string{"tool-only"},
		ChatGPTWeb:  config.ChatGPTWebImageConfig{ImageModels: []string{"web-only", "gpt-image-2.5"}},
	}}}
	service := &Service{cfg: previous}
	for _, provider := range []string{"codex", "chatgpt-web"} {
		auth := &coreauth.Auth{ID: "independent-image-models-" + provider, Provider: provider, Status: coreauth.StatusActive,
			Attributes: map[string]string{"plan_type": "plus"}, Metadata: map[string]any{"lifecycle_state": coreauth.LifecycleStateActive, "access_token": "token"}}
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })
		service.registerModelsForAuth(auth)
		models := registry.GetGlobalRegistry().GetModelsForClient(auth.ID)
		for _, model := range models {
			if provider == "codex" && model.ID == "web-only" || provider == "chatgpt-web" && model.ID == "tool-only" {
				t.Fatalf("model %s leaked into %s", model.ID, provider)
			}
		}
		want := "tool-only"
		if provider == "chatgpt-web" {
			want = "web-only"
		}
		if !containsRegisteredModel(models, want) {
			t.Fatalf("%s missing %s: %v", provider, want, registeredModelIDs(models))
		}
	}
	next := *previous
	next.Images.ChatGPTWeb.ImageModels = []string{"new-web"}
	if shouldRefreshCodexRegistrations(previous, &next) || !shouldRefreshChatGPTWebRegistrations(previous, &next) {
		t.Fatal("Web alias change refreshed the wrong provider")
	}
	next = *previous
	next.Images.ImageModels = []string{"new-tool"}
	if !shouldRefreshCodexRegistrations(previous, &next) || shouldRefreshChatGPTWebRegistrations(previous, &next) {
		t.Fatal("Codex tool change refreshed the wrong provider")
	}
	next = *previous
	next.Images.Native.Generations = config.NativeImageEndpointConfig{Enabled: true, Models: []string{"new-native"}}
	if !shouldRefreshCodexRegistrations(previous, &next) || shouldRefreshChatGPTWebRegistrations(previous, &next) || !slices.Equal(configuredChatGPTWebImageModels(previous), configuredChatGPTWebImageModels(&next)) {
		t.Fatal("native switch affected Web registration")
	}
}

func TestDefaultImageCatalogRegistration(t *testing.T) {
	native := config.NativeImageEndpointConfig{Enabled: true}
	for _, tc := range []struct {
		name   string
		images config.ImagesConfig
		want   []string
	}{
		{"tools", config.ImagesConfig{}, (config.ImagesConfig{}).ResolvedImageModels()},
		{"generations", config.ImagesConfig{ImageModel: "custom", Native: config.NativeImagesConfig{Generations: native}}, config.DefaultCodexImageModels()},
		{"edits", config.ImagesConfig{ImageModel: "custom", Native: config.NativeImagesConfig{Edits: native}}, config.DefaultCodexImageModels()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := &Service{cfg: &config.Config{SDKConfig: config.SDKConfig{Images: tc.images}}}
			auth := &coreauth.Auth{ID: t.Name(), Provider: "codex", Status: coreauth.StatusActive, Attributes: map[string]string{"plan_type": "plus"}}
			reg := registry.GetGlobalRegistry()
			t.Cleanup(func() { reg.UnregisterClient(auth.ID) })
			service.registerModelsForAuth(auth)
			models := reg.GetModelsForClient(auth.ID)
			for _, id := range config.DefaultCodexImageModels() {
				i := slices.IndexFunc(models, func(m *registry.ModelInfo) bool { return m.ID == id })
				if (i >= 0) != slices.Contains(tc.want, id) {
					t.Errorf("unexpected registration for %s, got %v", id, registeredModelIDs(models))
				} else if i >= 0 && (models[i].Type != "openai" || models[i].OwnedBy != "openai" || models[i].Version != id) {
					t.Errorf("wrong Codex image metadata for %s: %+v", id, models[i])
				}
			}
			if !containsRegisteredModel(models, tc.images.ResolvedImageModel()) {
				t.Error("missing configured default image model")
			}
		})
	}
}
