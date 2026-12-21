package management

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/credentialedit"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

func TestServiceTierFileManagement(t *testing.T) {
	dir := t.TempDir()
	store := sdkAuth.NewFileTokenStore()
	store.SetBaseDir(dir)
	manager := auth.NewManager(store, nil, nil)
	_, err := manager.Register(t.Context(), &auth.Auth{ID: "fixture.json", FileName: "fixture.json", Provider: "codex", Storage: &codexauth.CodexTokenStorage{AccessToken: "fixture-token"}, Metadata: map[string]any{"type": "codex", "note": "keep", "credential_uid": "original", "disable_image_generation": true}})
	if err != nil {
		t.Fatal(err)
	}
	h := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: dir}, manager)
	patch := func(body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("PATCH", "/auth-files/fields", strings.NewReader(body))
		h.PatchAuthFileFields(c)
		return w
	}
	for _, tt := range []struct{ body, policy, model string }{
		{`{"name":"fixture.json","service-tier-policy":"default-fast","service-tier-models":{"a":"force-fast"}}`, "default-fast", "force-fast"},
		{`{"names":["fixture.json"],"fields":{"service-tier-policy":null}}`, "", "force-fast"},
		{`{"names":["fixture.json"],"fields":{"service-tier-policy":"allow-client","service-tier-models":null}}`, "allow-client", ""},
	} {
		w := patch(tt.body)
		if w.Code != 200 {
			t.Fatalf("patch: %d %s", w.Code, w.Body.String())
		}
		raw, err := os.ReadFile(filepath.Join(dir, "fixture.json"))
		if err != nil {
			t.Fatal(err)
		}
		if gjson.GetBytes(raw, "service-tier-policy").String() != tt.policy || gjson.GetBytes(raw, "service-tier-models.a").String() != tt.model || gjson.GetBytes(raw, "note").String() != "keep" || gjson.GetBytes(raw, "access_token").String() != "fixture-token" {
			t.Fatal("incorrect credential round trip")
		}
	}
	if w := patch(`{"name":"fixture.json","service-tier-models":{"*":"force-fast"}}`); w.Code != 400 {
		t.Fatalf("bad key: %d %s", w.Code, w.Body.String())
	}
}

func TestServiceTierPatchCompatibleKey(t *testing.T) {
	cfg := &config.Config{OpenAICompatibility: []config.OpenAICompatibility{{APIKeyEntries: []config.OpenAICompatibilityAPIKey{{APIKey: "test"}}}}}
	cfg.OpenAICompatibility[0].ServiceTierPolicy = "allow-client"
	cfg.OpenAICompatibility[0].ServiceTierModels = map[string]string{"m": "force-fast"}
	key := cfg.APICredentialRefs()[1]
	if err := credentialedit.ApplyFields(key, map[string]json.RawMessage{"service-tier-policy": []byte(`"force-fast"`), "service-tier-models": []byte(`{"m":"force-standard"}`)}); err != nil {
		t.Fatal(err)
	}
	list := NewHandlerWithoutConfigFilePath(cfg, nil).providerList(nil).openAICompatibilityWithAuthIndex()
	if len(list) != 1 || list[0].ServiceTierPolicy != "allow-client" || list[0].ServiceTierModels["m"] != "force-fast" || list[0].APIKeyEntries[0].ServiceTierModels["m"] != "force-standard" {
		t.Fatal("provider editor lost channel or child settings")
	}
	if key.TierSettings().ServiceTierModels["m"] != "force-standard" {
		t.Fatal(key.TierSettings())
	}
	if err := credentialedit.ApplyFields(key, map[string]json.RawMessage{"service-tier-policy": []byte("null"), "service-tier-models": []byte("null")}); err != nil {
		t.Fatal(err)
	}
	if key.TierSettings().ServiceTierPolicy != "" || key.TierSettings().ServiceTierModels != nil {
		t.Fatal("patch did not clear overrides")
	}
}
