package cliproxy

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestCodexImageGenerationCredentialRegistration(t *testing.T) {
	cfg := &config.Config{SDKConfig: config.SDKConfig{Images: config.ImagesConfig{ImageModel: "gpt-image-2", Native: config.NativeImagesConfig{Edits: config.NativeImageEndpointConfig{Enabled: true, Models: []string{"test-edit"}}}}}}
	a := &coreauth.Auth{Provider: "codex", Attributes: map[string]string{"priority": "5"}}
	models := []*ModelInfo{{ID: "text"}, codexImageModelInfo("test-edit"), codexImageModelInfo("gpt-image-2"), {ID: "fork", UpstreamID: "gpt-image-2"}}
	for _, value := range []any{true, false, "chat", "passthrough", nil} {
		a.Metadata = map[string]any{"disable_image_generation": value}
		cfg.AuthModelExclusions = nil
		for _, hard := range []bool{false, true} {
			if hard {
				cfg.AuthModelExclusions = []config.AuthModelExclusionRule{{Providers: []string{"codex"}, DisableImageGeneration: true, DisableImageGenerationPriorities: []int{5}}}
			}
			got := applyAuthModelExclusions(cfg, a, "codex", models)
			want := len(models)
			if hard || value == true {
				want = 1
			}
			if len(got) != want || got[0].ID != "text" {
				t.Fatalf("value=%v hard=%v models=%v", value, hard, registeredModelIDs(got))
			}
		}
	}
}

func TestCodexImageGenerationOnlyReloadReregistersAliases(t *testing.T) {
	cfg := &config.Config{SDKConfig: config.SDKConfig{Images: config.ImagesConfig{ImageModel: "gpt-image-2"}}, CodexKey: []config.CodexKey{{
		APIKey: "fixture-key", BaseURL: "https://test.invalid", Models: []config.CodexModel{{Name: "gpt-image-2", Alias: "public-image"}, {Name: "gpt-5.5", Alias: "public-chat"}},
	}}}
	s := &Service{cfg: cfg, coreManager: coreauth.NewManager(nil, nil, nil)}
	s.coreManager.SetConfig(cfg)
	reg := registry.GetGlobalRegistry()
	a := &coreauth.Auth{ID: t.Name(), Provider: "codex", Status: coreauth.StatusActive, Attributes: map[string]string{"api_key": "fixture-key", "base_url": "https://test.invalid", "plan_type": "plus"}}
	t.Cleanup(func() { reg.UnregisterClient(a.ID) })
	for _, mode := range []string{"chat", "true", "false", "true", ""} {
		if mode != "" {
			a.Attributes[coreauth.CodexImageGenerationAttributeKey] = mode
		} else {
			delete(a.Attributes, coreauth.CodexImageGenerationAttributeKey)
		}
		s.applyCoreAuthAddOrUpdate(t.Context(), a)
		models := reg.GetModelsForClient(a.ID)
		for _, id := range []string{"gpt-image-2", "public-image", "public-chat"} {
			if containsRegisteredModel(models, id) != (mode != "true" || id == "public-chat") {
				t.Fatalf("unexpected model list for mode %q: %v", mode, registeredModelIDs(models))
			}
		}
	}
}
