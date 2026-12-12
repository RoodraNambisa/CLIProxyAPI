package cliproxy

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"testing"
)

func TestCodexImageGenerationCredentialRegistration(t *testing.T) {
	cfg := &config.Config{SDKConfig: config.SDKConfig{Images: config.ImagesConfig{ImageModel: "gpt-image-2", Native: config.NativeImagesConfig{Edits: config.NativeImageEndpointConfig{Enabled: true, Models: []string{"test-edit"}}}}}}
	a := &coreauth.Auth{Provider: "codex", Attributes: map[string]string{"priority": "5"}}
	models := []*ModelInfo{{ID: "text"}, codexImageModelInfo("test-edit"), codexImageModelInfo("gpt-image-2"), {ID: "fork", Version: "gpt-image-2"}}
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
