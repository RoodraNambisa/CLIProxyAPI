package auth

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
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

func TestCodexImageGenerationManagementCatalogRelations(t *testing.T) {
	m := NewManager(nil, nil, nil)
	a := &Auth{ID: "codex-relation", Provider: "codex", Status: StatusActive, Metadata: map[string]any{"credential_uid": "source-fixture", "access_token": "ignored", CodexImageGenerationField: false}}
	if err := ApplyCodexImageGenerationMetadata(a); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Register(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	before, entries := m.ManagementAuthCatalogSnapshot()
	if len(entries) != 1 || entries[0].Metadata[CodexImageGenerationField] != false || entries[0].Metadata["access_token"] != nil {
		t.Fatal("unexpected management projection")
	}
	a.Metadata[CodexImageGenerationField] = "chat"
	if err := ApplyCodexImageGenerationMetadata(a); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Update(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	after, entries := m.ManagementAuthCatalogSnapshot()
	if before == after || len(entries) != 1 || entries[0].Metadata["credential_uid"] != "source-fixture" || !AuthDisablesChatImageGeneration(nil, entries[0], "codex") {
		t.Fatal("setting or source relationship was lost")
	}
}

func TestCodexImageGenerationChatOnlyRouting(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetConfig(&config.Config{DisabledImageGenerationToolFallback: true})
	m.RegisterExecutor(&authFallbackExecutor{id: "codex"})
	model := t.Name()
	high, low := model+"-high", model+"-low"
	registerCodexFallbackAuthForModel(t, m, &Auth{ID: high, Provider: "codex", Attributes: map[string]string{"priority": "10", CodexImageGenerationAttributeKey: "chat"}}, model)
	registerCodexFallbackAuthForModel(t, m, &Auth{ID: low, Provider: "codex", Attributes: map[string]string{"priority": "0"}}, model)
	req := core.Request{Model: model, Payload: imageToolFallbackPayload(model)}
	for _, tc := range []struct {
		opts core.Options
		want string
	}{
		{core.Options{}, low},
		{core.Options{Alt: "responses/compact"}, high},
		{core.Options{Metadata: map[string]any{core.ExecutionModelOverrideMetadataKey: model, core.ImageGenerationMaxResultsMetadataKey: 1}}, high},
	} {
		resp, err := m.Execute(t.Context(), []string{"codex"}, req, tc.opts)
		if err != nil || string(resp.Payload) != tc.want {
			t.Fatalf("expected %s got %s err=%v", tc.want, resp.Payload, err)
		}
	}
}
