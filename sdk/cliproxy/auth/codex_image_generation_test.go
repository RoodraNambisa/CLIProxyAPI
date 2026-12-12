package auth

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"testing"
)

func TestCodexImageGenerationProjectionAndRefresh(t *testing.T) {
	for _, key := range []string{CodexImageGenerationField, CodexImageGenerationAttributeKey} {
		for _, value := range []any{nil, false, true, "chat", "passthrough"} {
			a := &Auth{Provider: "codex", Metadata: map[string]any{key: value}}
			if err := ApplyCodexImageGenerationMetadata(a); err != nil {
				t.Fatal(err)
			}
			next := &Auth{Provider: "codex", Metadata: map[string]any{CodexImageGenerationField: true, "access_token": "synthetic"}}
			carryForwardCodexImageGeneration(a, next)
			if AuthDisablesImageGeneration(nil, next, "codex") != (value == true) || AuthDisablesChatImageGeneration(nil, next, "codex") != (value == true || value == "chat") || next.Metadata[key] != value || next.Metadata["access_token"] != "synthetic" {
				t.Fatalf("refresh lost setting %v", value)
			}
		}
	}
	for _, m := range []map[string]any{{CodexImageGenerationField: "sometimes"}, {CodexImageGenerationField: true, CodexImageGenerationAttributeKey: false}} {
		if ApplyCodexImageGenerationMetadata(&Auth{Provider: "codex", Metadata: m}) == nil {
			t.Fatal("accepted invalid metadata")
		}
	}
	mode := config.DisableImageGenerationAll
	cfg := &config.Config{CodexKey: []config.CodexKey{{APIKey: "shared", BaseURL: "https://one.invalid", DisableImageGeneration: &mode}}}
	a := &Auth{Provider: "codex", Attributes: map[string]string{"base_url": "https://one.invalid"}}
	if AuthDisablesImageGeneration(cfg, a, "codex") {
		t.Fatal("OAuth matched by URL")
	}
	a.Attributes["api_key"] = "shared"
	if !AuthDisablesImageGeneration(cfg, a, "codex") {
		t.Fatal("key match lost")
	}
	a.Attributes["base_url"] = "https://two.invalid"
	if AuthDisablesImageGeneration(cfg, a, "codex") {
		t.Fatal("unrelated channel matched")
	}
}
