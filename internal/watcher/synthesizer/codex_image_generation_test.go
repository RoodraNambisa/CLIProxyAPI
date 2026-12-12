package synthesizer

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"testing"
	"time"
)

func TestCodexImageGenerationCredentialReload(t *testing.T) {
	cfg := &config.Config{CodexKey: []config.CodexKey{{APIKey: "fixture", BaseURL: "https://one.invalid"}, {APIKey: "fixture", BaseURL: "https://two.invalid"}}}
	if _, err := PrepareManagedCredentials(cfg); err != nil {
		t.Fatal(err)
	}
	var previous *coreauth.Auth
	for _, mode := range []config.DisableImageGenerationMode{"true", "false", "chat", "passthrough", ""} {
		if mode == "" {
			cfg.CodexKey[0].DisableImageGeneration = nil
		} else {
			cfg.CodexKey[0].DisableImageGeneration = &mode
		}
		auths, err := NewConfigSynthesizer().Synthesize(&SynthesisContext{Config: cfg, Now: time.Now(), IDGenerator: NewStableIDGenerator()})
		if err != nil || len(auths) != 2 {
			t.Fatal(err)
		}
		a := auths[0]
		if coreauth.CodexCredentialImageGeneration(cfg, a) != mode || coreauth.CodexCredentialImageGeneration(cfg, auths[1]) != "" {
			t.Fatalf("channel projection %q", mode)
		}
		if previous != nil && (a.ID != previous.ID || a.Attributes["config_revision"] == previous.Attributes["config_revision"]) {
			t.Fatalf("invalid identity or revision change for %q", mode)
		}
		previous = a
	}
}
