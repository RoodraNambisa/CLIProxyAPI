package cliproxy

import (
	"context"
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
