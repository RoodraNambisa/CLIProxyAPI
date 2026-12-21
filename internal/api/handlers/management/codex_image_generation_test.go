package management

import (
	"context"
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
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

func TestCodexImageGenerationFileFields(t *testing.T) {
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
	for _, batch := range []bool{false, true} {
		for _, value := range []string{"false", "true", `"chat"`, `"passthrough"`, "null"} {
			body := `{"name":"fixture.json","disable-image-generation":` + value + "}"
			if batch {
				body = `{"names":["fixture.json"],"fields":{"disable_image_generation":` + value + "}}"
			}
			if w := patch(body); w.Code != 200 || strings.Contains(w.Body.String(), "failed_count\":1") {
				t.Fatalf("%s: %d %s", value, w.Code, w.Body.String())
			}
			data, err := os.ReadFile(filepath.Join(dir, "fixture.json"))
			if err != nil {
				t.Fatal(err)
			}
			want := value
			if want == "null" {
				want = ""
			}
			if gjson.GetBytes(data, "disable-image-generation").Raw != want || gjson.GetBytes(data, "disable_image_generation").Exists() || gjson.GetBytes(data, "credential_uid").String() != "original" || gjson.GetBytes(data, "note").String() != "keep" || gjson.GetBytes(data, "access_token").String() != "fixture-token" {
				t.Fatalf("unexpected persistence for mode %s", value)
			}
			current, _ := manager.GetByID("fixture.json")
			loaded, err := store.List(t.Context())
			if err != nil || len(loaded) != 1 {
				t.Fatal("reload failed", err)
			}
			for _, a := range []*auth.Auth{current, loaded[0]} {
				item := gin.H{}
				applyProviderCredentialSummary(item, a)
				b, _ := json.Marshal(item)
				if gjson.GetBytes(b, "disable-image-generation").Raw != want || !gjson.GetBytes(b, "capabilities.disable_image_generation").Bool() {
					t.Fatalf("bad summary %s", b)
				}
			}
		}
	}
	for _, body := range []string{`{"name":"fixture.json","disable-image-generation":7}`, `{"name":"fixture.json","disable_image_generation":true,"disable-image-generation":false}`, `{"names":["fixture.json"],"fields":{"disable-image-generation":"on"}}`} {
		if w := patch(body); w.Code != 400 {
			t.Fatalf("accepted invalid patch %d", w.Code)
		}
	}
	values, err := decodeAuthFileFieldValues([]byte(`{"disable-image-generation":"chat"}`))
	if err != nil || validateBatchAuthFileFields(&auth.Auth{Provider: "xai"}, values) == nil {
		t.Fatal("unrelated provider accepted")
	}
}

func TestCodexImageGenerationChannelEndpoints(t *testing.T) {
	cfg := &config.Config{CodexKey: []config.CodexKey{{APIKey: "synthetic-key", BaseURL: "https://example.invalid", AlphaSearch: true}}}
	if _, err := synthesizer.PrepareManagedCredentials(cfg); err != nil {
		t.Fatal(err)
	}
	h := &Handler{settings: configurationStore{draft: cfg, path: writeTestConfigFile(t)}}
	if err := config.SaveConfigPreserveComments(h.settings.path, cfg); err != nil {
		t.Fatal(err)
	}
	var applied *config.DisableImageGenerationMode
	h.SetRuntimeConfigApplier(func(_ context.Context, c *config.Config) (config.RuntimeApplyResult, error) {
		applied = c.CodexKey[0].DisableImageGeneration
		return config.RuntimeApplyResult{Applied: true}, nil
	})
	r := gin.New()
	r.Use(h.ConfigMutationMiddleware())
	r.PATCH("/provider-credentials/:id", h.PatchProviderCredential)
	r.GET("/provider-credentials/:id", h.GetProviderCredential)
	r.PATCH("/codex-api-key", h.ProviderKeys().PatchCodexKey)
	r.GET("/config", h.GetConfig)
	call := func(method, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		r.ServeHTTP(w, req)
		return w
	}
	if w := call("GET", "/config", ""); !gjson.Get(w.Body.String(), "codex-credential-image-generation-supported").Bool() {
		t.Fatal("missing capability")
	}
	id := cfg.CodexKey[0].CredentialID
	endpoint := "/provider-credentials/" + id
	for _, path := range []string{endpoint, "/codex-api-key"} {
		for _, value := range []string{"true", "false", `"chat"`, `"passthrough"`, "null", "7"} {
			rev := h.settings.draft.APICredentialRefs()[0].Revision()
			body := `{"revision":"` + rev + `","values":{"disable-image-generation":` + value + "}}"
			if path != endpoint {
				body = `{"index":0,"value":{"disable-image-generation":` + value + "}}"
			}
			w := call("PATCH", path, body)
			if value == "7" {
				if w.Code != 400 {
					t.Fatal("invalid channel accepted")
				}
				continue
			}
			if w.Code != 200 {
				t.Fatalf("%s %d %s", path, w.Code, w.Body.String())
			}
			reloaded, err := config.LoadConfig(h.settings.path)
			if err != nil {
				t.Fatal(err)
			}
			for stage, v := range map[string]*config.DisableImageGenerationMode{
				"runtime":   applied,
				"editable":  h.settings.draft.CodexKey[0].DisableImageGeneration,
				"disk":      reloaded.CodexKey[0].DisableImageGeneration,
				"published": h.currentConfig().CodexKey[0].DisableImageGeneration,
			} {
				raw, _ := json.Marshal(v)
				if string(raw) != value {
					t.Fatalf("patch %s: %s has %s, want %s", path, stage, raw, value)
				}
			}
			w = call("GET", endpoint, "")
			if value == "null" {
				value = ""
			}
			if w.Code != 200 || gjson.Get(w.Body.String(), "values.disable-image-generation").Raw != value || !gjson.Get(w.Body.String(), "values.alpha-search").Bool() || strings.Contains(w.Body.String(), "synthetic-key") {
				t.Fatalf("unexpected channel detail %d", w.Code)
			}
		}
	}
	if credentialedit.ApplyFields(config.APICredentialRef{Kind: "gemini", Value: &config.GeminiKey{}}, map[string]json.RawMessage{"disable-image-generation": []byte("true")}) == nil {
		t.Fatal("non-Codex channel accepted")
	}
}
