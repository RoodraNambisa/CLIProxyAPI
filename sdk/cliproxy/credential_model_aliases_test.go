package cliproxy

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/api/handlers/management"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	sdkauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

func TestOAuthCredentialAliasPatchHotReload(t *testing.T) {
	dir := t.TempDir()
	store := sdkauth.NewFileTokenStore()
	store.SetBaseDir(dir)
	manager := coreauth.NewManager(store, nil, nil)
	cfg := &config.Config{AuthDir: dir, OAuthModelAlias: map[string][]config.OAuthModelAlias{"codex": {{Name: "gpt-5.5", Alias: "test-public", Fork: true}}}}
	s := &Service{cfg: cfg, coreManager: manager}
	manager.SetConfig(cfg)
	manager.SetOAuthModelAlias(cfg.OAuthModelAlias)
	manager.AddHook(authMaintenanceHook{service: s})
	const id = "alias-fixture.json"
	cleanupRegisteredModels(t, id)
	a := &coreauth.Auth{ID: id, FileName: id, Provider: "codex", Attributes: map[string]string{"auth_kind": "oauth", "plan_type": "plus"}, Metadata: map[string]any{"type": "codex", "plan_type": "plus"}}
	if _, err := manager.Register(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	h := management.NewHandlerWithoutConfigFilePath(cfg, manager)
	defer func() { _ = h.Shutdown(context.Background()) }()
	patch := func(body string, status int) {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("PATCH", "/v0/management/auth-files/fields", strings.NewReader(body))
		h.PatchAuthFileFields(c)
		if w.Code != status {
			t.Fatalf("status %d: %s", w.Code, w.Body)
		}
	}
	check := func(want string) {
		t.Helper()
		if model := requireRegisteredModel(t, id, "test-public"); model.UpstreamID != want {
			t.Fatalf("wrong upstream %s", model.UpstreamID)
		}
	}
	check("gpt-5.5")
	patch(`{"name":"alias-fixture.json","model_aliases":[null]}`, 400)
	patch(`{"name":"alias-fixture.json","model-aliases":[{"name":"gpt-5.4","alias":"test-public","fork":true,"display-name":"Fixture"}]}`, 200)
	check("gpt-5.4")
	if !containsRegisteredModel(registry.GetGlobalRegistry().GetModelsForClient(id), "gpt-5.4") || requireRegisteredModel(t, id, "test-public").DisplayName != "Fixture" {
		t.Fatal("lost fork or display label")
	}
	data, err := os.ReadFile(filepath.Join(dir, id))
	if err != nil || gjson.GetBytes(data, "model_aliases.0.alias").String() != "test-public" || gjson.GetBytes(data, "model-aliases").Exists() {
		t.Fatalf("canonical persistence failed: %v", err)
	}
	patch(`{"names":["alias-fixture.json"],"fields":{"model_aliases":[],"model-aliases":[{"name":"gpt-5.4","alias":"stale"}]}}`, 200)
	check("gpt-5.5")
	data, err = os.ReadFile(filepath.Join(dir, id))
	if err != nil || gjson.GetBytes(data, "model_aliases").Exists() {
		t.Fatalf("clear failed: %v", err)
	}
}

func TestOAuthChannelCredentialAliasAndWindow(t *testing.T) {
	for _, provider := range []string{"devin", "meta", "copilot", "google-ultra"} {
		t.Run(provider, func(t *testing.T) {
			id := provider + "-alias-test.json"
			cfg := &config.Config{AuthDir: t.TempDir()}
			if provider == "google-ultra" {
				cfg.GoogleUltra = config.GoogleUltraConfig{ClientID: "id", ClientSecret: "fixture", ClientVersion: "fixture/1"}
			}
			store := sdkauth.NewFileTokenStore()
			store.SetBaseDir(cfg.AuthDir)
			m := coreauth.NewManager(store, nil, nil)
			m.SetConfig(cfg)
			s := &Service{cfg: cfg, coreManager: m}
			m.AddHook(authMaintenanceHook{service: s})
			cleanupRegisteredModels(t, id)
			a := &coreauth.Auth{ID: id, FileName: id, Provider: provider, Status: coreauth.StatusActive, Attributes: map[string]string{}, Metadata: map[string]any{"type": provider, "access_token": "fixture"}}
			switch provider {
			case "devin", "meta":
				a.Attributes["auth_kind"], a.Attributes["api_key"] = "oauth", "fixture"
				a.Metadata["auth_kind"], a.Metadata["api_key"] = "oauth", "fixture"
				if provider == "devin" {
					a.Metadata["session_token"] = "fixture"
				} else {
					a.Metadata["dca_token"] = "fixture"
				}
			case "copilot":
				a.Metadata["base_url"] = "https://api.githubcopilot.com"
			}
			installed, err := m.Register(t.Context(), a)
			if err != nil {
				t.Fatal(err)
			}
			s.registerModelsForAuth(installed)
			models := registry.GetGlobalRegistry().GetModelsForClient(id)
			if len(models) == 0 {
				t.Fatal("no local catalog")
			}
			source := models[0].ID
			h := management.NewHandlerWithoutConfigFilePath(cfg, m)
			defer func() { _ = h.Shutdown(context.Background()) }()
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest("PATCH", "/v0/management/auth-files/fields", strings.NewReader(fmt.Sprintf(`{"names":[%q],"fields":{"model_aliases":[{"name":%q,"alias":"review-public","fork":true}]}}`, id, source)))
			h.PatchAuthFileFields(c)
			if w.Code != 200 || gjson.GetBytes(w.Body.Bytes(), "updated").Int() != 1 {
				t.Fatalf("PATCH %d %s", w.Code, w.Body)
			}
			if requireRegisteredModel(t, id, "review-public").UpstreamID != source {
				t.Fatal("wrong alias source")
			}
			next, err := config.Clone(cfg)
			if err != nil {
				t.Fatal(err)
			}
			next.OAuthSettings = map[string][]config.OAuthModelSetting{provider: {{Name: source, Alias: "review-public", MaxContextLength: 32768}}}
			if _, err = s.ApplyRuntimeConfig(t.Context(), next); err != nil {
				t.Fatal(err)
			}
			if requireRegisteredModel(t, id, "review-public").MaxContextLength != 32768 {
				t.Fatal("window not refreshed")
			}
			data, err := os.ReadFile(filepath.Join(cfg.AuthDir, id))
			if err != nil || gjson.GetBytes(data, "model_aliases.0.name").Str != source {
				t.Fatal("mapping not saved")
			}
		})
	}
}

func TestRetiredAliasRespectsExplicitSelectionAndExclusions(t *testing.T) {
	service := &Service{cfg: &config.Config{}}
	a := &coreauth.Auth{ID: t.Name(), Provider: "codex", Attributes: map[string]string{"plan_type": "plus"}}
	rules := []config.OAuthModelAlias{{Name: "gpt-5.5", Alias: "legacy-channel", Fork: true}}
	for _, tc := range []struct {
		label   string
		rules   []config.OAuthModelAlias
		exclude []string
		want    bool
	}{
		{"missing", nil, nil, false},
		{"configured", rules, nil, true},
		{"excluded", rules, []string{"gpt-5.5"}, false},
	} {
		models := service.codexRegistrationModels(a, "oauth", tc.exclude, tc.rules)
		output := applyOAuthAliasEntries(tc.rules, models)
		if containsRegisteredModel(output, "legacy-channel") != tc.want || containsRegisteredModel(output, "gpt-5.5") != tc.want {
			t.Errorf("%s: unexpected alias availability", tc.label)
		}
	}
}
