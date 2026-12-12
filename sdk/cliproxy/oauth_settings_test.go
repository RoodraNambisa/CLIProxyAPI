package cliproxy

import (
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestOAuthSettingsCatalogOnly(t *testing.T) {
	cfg := &config.Config{OAuthSettings: map[string][]config.OAuthModelSetting{"codex": {{Name: "a", Alias: "public", MaxContextLength: 500}, {Name: "a", MaxContextLength: 300}}}}
	base := []*ModelInfo{{ID: "public", UpstreamID: "a", InputTokenLimit: 90, MaxCompletionTokens: 11}, {ID: "other", UpstreamID: "a"}, {ID: "unrelated"}}
	got := applyOAuthSettings(cfg, "codex", "oauth", base)
	if got[0].MaxContextLength != 500 || got[0].ContextLength != 500 || got[0].InputTokenLimit != 90 || got[0].MaxCompletionTokens != 11 || got[1].ContextLength != 300 || got[2] != base[2] || base[0].MaxContextLength != 0 {
		t.Fatal("missing context or mutated shared metadata")
	}
	for _, kind := range []string{"apikey", "api_key"} {
		if applyOAuthSettings(cfg, "codex", kind, base)[0] != base[0] {
			t.Fatal("OAuth settings reached an API key")
		}
	}
	if applyOAuthSettings(cfg, "claude", "oauth", base)[0] != base[0] {
		t.Fatal("cross-channel override")
	}
}

func TestOAuthSettingsHotRefreshPrefixedCredential(t *testing.T) {
	cfg := &config.Config{SDKConfig: config.SDKConfig{ForceModelPrefix: true}}
	m := coreauth.NewManager(nil, nil, nil)
	s := &Service{cfg: cfg, coreManager: m}
	a := &coreauth.Auth{ID: "oauth-ctx", Provider: "codex", Prefix: "team", Status: coreauth.StatusActive, Attributes: map[string]string{"plan_type": "plus"}, Unavailable: true, NextRetryAfter: time.Now().Add(time.Hour)}
	a.SetCredentialModelAliases([]config.OAuthModelAlias{{Name: "gpt-5.5", Alias: "public", Fork: true}})
	installed, err := m.Register(t.Context(), a)
	if err != nil {
		t.Fatal(err)
	}
	cleanupRegisteredModels(t, a.ID)
	s.registerModelsForAuth(installed)
	initial := requireRegisteredModel(t, a.ID, "team/public").MaxContextLength
	next, err := config.Clone(cfg)
	if err != nil {
		t.Fatal(err)
	}
	next.OAuthSettings = map[string][]config.OAuthModelSetting{"codex": {{Name: "gpt-5.5", MaxContextLength: 8192}, {Name: "gpt-5.5", Alias: "public", MaxContextLength: 32768}}}
	if _, err = s.ApplyRuntimeConfig(t.Context(), next); err != nil {
		t.Fatal(err)
	}
	if requireRegisteredModel(t, a.ID, "team/public").MaxContextLength != 32768 || requireRegisteredModel(t, a.ID, "team/gpt-5.5").MaxContextLength != 8192 {
		t.Fatal("prefix or alias specificity lost")
	}
	if _, err = s.ApplyRuntimeConfig(t.Context(), cfg); err != nil {
		t.Fatal(err)
	}
	if requireRegisteredModel(t, a.ID, "team/public").MaxContextLength != initial {
		t.Fatal("stale window after removal")
	}
	current, _ := m.GetByID(a.ID)
	if current.RuntimeInstanceID() != installed.RuntimeInstanceID() || !current.Unavailable || !current.NextRetryAfter.Equal(installed.NextRetryAfter) {
		t.Fatal("catalog refresh changed credential availability")
	}
}
