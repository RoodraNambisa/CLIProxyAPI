package management

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
)

func TestProviderListsBindPreconditionsToPublishedData(t *testing.T) {
	cfg := &config.Config{CodexKey: []config.CodexKey{{APIKey: "example", BaseURL: "https://example.invalid"}}}
	if _, err := synthesizer.PrepareManagedCredentials(cfg); err != nil {
		t.Fatal(err)
	}
	path := writeTestConfigFile(t)
	if err := config.SaveConfigPreserveComments(path, cfg); err != nil {
		t.Fatal(err)
	}
	h := NewHandler(cfg, path, nil)
	h.SetRuntimeConfigApplier(func(context.Context, *config.Config) (config.RuntimeApplyResult, error) {
		return config.RuntimeApplyResult{Applied: true}, nil
	})
	r := gin.New()
	r.Use(h.ConfigMutationMiddleware())
	lists := map[string]gin.HandlerFunc{
		"/gemini-api-key": h.ProviderKeys().GetGeminiKeys, "/interactions-api-key": h.ProviderKeys().GetInteractionsKeys,
		"/codex-api-key": h.ProviderKeys().GetCodexKeys, "/claude-api-key": h.ProviderKeys().GetClaudeKeys,
		"/xai-api-key": h.ProviderKeys().GetXAIKeys, "/vertex-api-key": h.ProviderKeys().GetVertexCompatKeys,
		"/openai-compatibility": h.ProviderKeys().GetOpenAICompat,
	}
	for path, get := range lists {
		r.GET(path, get)
	}
	r.PUT("/codex-api-key", h.ProviderKeys().PutCodexKeys)
	r.PATCH("/codex-api-key", h.ProviderKeys().PatchCodexKey)
	r.DELETE("/codex-api-key", h.ProviderKeys().DeleteCodexKey)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	tag := configETag(before)
	modified := append([]byte("# external editor\n"), before...)
	if err := os.WriteFile(path, modified, 0600); err != nil {
		t.Fatal(err)
	}
	// Disk advanced while the older configuration is still published.
	for route := range lists {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", route, nil))
		if w.Code != 200 || w.Header().Get("ETag") != tag {
			t.Errorf("wrong published version for %s", route)
		}
	}
	for _, method := range []string{"PUT", "PATCH", "DELETE"} {
		req := httptest.NewRequest(method, "/codex-api-key", strings.NewReader("[]"))
		req.Header.Set("If-Match", tag)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if w.Code != http.StatusPreconditionFailed {
			t.Errorf("%s did not stop a stale edit, got %d", method, w.Code)
		}
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != string(modified) {
		t.Fatal("external change overwritten")
	}
}

func TestProviderCreateReportsPublishedRevisionAndRejectsLostUpdate(t *testing.T) {
	cfg := &config.Config{}
	path := writeTestConfigFile(t)
	if err := config.SaveConfigPreserveComments(path, cfg); err != nil {
		t.Fatal(err)
	}
	h := NewHandler(cfg, path, nil)
	h.SetRuntimeConfigApplier(func(context.Context, *config.Config) (config.RuntimeApplyResult, error) {
		return config.RuntimeApplyResult{Applied: true}, nil
	})
	r := gin.New()
	r.Use(h.ConfigMutationMiddleware())
	r.POST("/provider-credentials", h.CreateProviderCredential)
	r.PATCH("/provider-credentials/:id", h.PatchProviderCredential)
	r.DELETE("/provider-credentials/:id", h.DeleteProviderCredential)
	call := func(method, url, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(method, url, strings.NewReader(body)))
		return w
	}
	w := call("POST", "/provider-credentials", `{"kind":"openai","values":{"name":"example","base-url":"https://example.invalid","api-key":"fixture"}}`)
	var created struct{ ID, Revision string }
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &created) != nil || created.ID == "" || created.Revision == "" {
		t.Fatalf("missing identity from create, status %d", w.Code)
	}
	ref, ok := h.currentConfig().APICredentialByID(created.ID)
	if !ok || ref.KeyPosition != 0 || ref.Revision() != created.Revision {
		t.Fatal("wrong create revision")
	}
	onDisk := func() (config.APICredentialRef, bool) {
		t.Helper()
		reloaded, err := config.LoadConfig(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range reloaded.APICredentialRefs() {
			if entry.Management.CredentialID == created.ID {
				return entry, true
			}
		}
		return config.APICredentialRef{}, false
	}
	if disk, ok := onDisk(); !ok || disk.Revision() != created.Revision {
		t.Fatal("created credential missing or changed on disk")
	}
	endpoint := "/provider-credentials/" + created.ID
	body := fmt.Sprintf(`{"revision":%q,"values":{"priority":4}}`, created.Revision)
	if w := call("PATCH", endpoint, body); w.Code != 200 {
		t.Fatalf("immediate edit failed: %d", w.Code)
	}
	current, ok := h.currentConfig().APICredentialByID(created.ID)
	if disk, exists := onDisk(); !exists || !ok || disk.Revision() != current.Revision() || disk.Revision() == created.Revision {
		t.Fatal("updated credential missing or out of date on disk")
	}
	for _, method := range []string{"PATCH", "DELETE"} {
		if w := call(method, endpoint, body); w.Code != 409 {
			t.Fatalf("%s with stale revision: %d", method, w.Code)
		}
	}
	if w := call("DELETE", endpoint, fmt.Sprintf(`{"revision":%q}`, current.Revision())); w.Code != http.StatusOK {
		t.Fatalf("delete failed: %d", w.Code)
	}
	if _, found := onDisk(); found {
		t.Fatal("deleted credential reappeared on disk")
	}
}

func TestProviderPatchRetainsInactiveAndExtensionFields(t *testing.T) {
	const input = `codex-api-key:
  - api-key: dormant
    future-data: preserve
  - api-key: fixture
    base-url: https://example.invalid
    future-option: untouched
    credential-id: visible
    priority: 7
  - api-key: another-inactive
    comment: retained
`
	h, r := configFieldRouter(t, input+configFieldTail, false)
	group := r.Group(configFieldPrefix, h.Middleware(), h.ConfigMutationMiddleware())
	group.PATCH("/provider-credentials/:id", h.PatchProviderCredential)
	group.DELETE("/provider-credentials/:id", h.DeleteProviderCredential)
	for _, method := range []string{"PATCH", "DELETE"} {
		active := h.currentConfig().APICredentialRefs()
		if len(active) != 1 || active[0].Management.CredentialID != "visible" {
			t.Fatal("unexpected active rows")
		}
		body := fmt.Sprintf(`{"revision":%q,"values":{"priority":0}}`, active[0].Revision())
		w := configFieldRequest(r, method, "/provider-credentials/visible", body)
		requireConfigFieldStatus(t, w, 200)
		data, err := os.ReadFile(h.settings.path)
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"api-key: dormant", "future-data: preserve", "api-key: another-inactive", "comment: retained", configFieldTail} {
			if !strings.Contains(string(data), want) {
				t.Fatalf("%s dropped inactive entry, extension or document tail (%q)", method, want)
			}
		}
		if hasField := strings.Contains(string(data), "future-option: untouched"); hasField != (method == "PATCH") {
			t.Fatalf("%s attached an extension to the wrong credential", method)
		}
		onDisk, err := config.LoadConfig(h.settings.path)
		if err != nil || len(onDisk.CodexKey) != len(h.currentConfig().CodexKey) || method == "PATCH" && onDisk.CodexKey[0].Priority != 0 {
			t.Fatalf("%s did not persist the active list", method)
		}
	}
}

func TestProviderEditCannotActivateShadowedDuplicate(t *testing.T) {
	for _, kind := range []string{"gemini-api-key", "interactions-api-key", "vertex-api-key"} {
		t.Run(kind, func(t *testing.T) {
			input := kind + `:
  - api-key: example
    credential-id: visible
  - api-key: example
    future-field: preserved
`
			h, r := configFieldRouter(t, input, false)
			group := r.Group(configFieldPrefix, h.Middleware(), h.ConfigMutationMiddleware())
			group.PATCH("/provider-credentials/:id", h.PatchProviderCredential)
			group.DELETE("/provider-credentials/:id", h.DeleteProviderCredential)
			send := func(method, fields string) *httptest.ResponseRecorder {
				t.Helper()
				refs := h.currentConfig().APICredentialRefs()
				if len(refs) != 1 || refs[0].Management.CredentialID != "visible" {
					t.Fatal("expected one active credential")
				}
				body := fmt.Sprintf(`{"revision":%q,"values":%s}`, refs[0].Revision(), fields)
				return configFieldRequest(r, method, "/provider-credentials/visible", body)
			}
			read := func() string {
				data, err := os.ReadFile(h.settings.path)
				if err != nil {
					t.Fatal(err)
				}
				return string(data)
			}
			requireConfigFieldStatus(t, send("PATCH", `{"priority":9}`), 200)
			before := read()
			if !strings.Contains(before, "future-field: preserved") || !strings.Contains(before, "priority: 9") {
				t.Fatal("editing an unrelated field must retain the inactive duplicate")
			}
			for _, method := range []string{"DELETE", "PATCH"} {
				w := send(method, `{"api-key":"rotated"}`)
				if w.Code != 400 || !strings.Contains(w.Body.String(), "inactive_credential_conflict") || read() != before {
					t.Fatalf("%s could revive a duplicate credential: status %d", method, w.Code)
				}
			}
		})
	}
}

func BenchmarkOpenAIProviderListRevisions(b *testing.B) {
	cfg := &config.Config{OpenAICompatibility: []config.OpenAICompatibility{{Name: "one", BaseURL: "https://example.invalid"}}}
	for i := 0; i < 128; i++ {
		cfg.OpenAICompatibility[0].APIKeyEntries = append(cfg.OpenAICompatibility[0].APIKeyEntries, config.OpenAICompatibilityAPIKey{APIKey: fmt.Sprintf("item-%d", i)})
		cfg.OpenAICompatibility[0].Models = append(cfg.OpenAICompatibility[0].Models, config.OpenAICompatibilityModel{Name: fmt.Sprintf("model-%d", i)})
	}
	h := NewHandlerWithoutConfigFilePath(cfg, nil)
	b.ReportAllocs()
	for b.Loop() {
		if len(h.providerList(nil).openAICompatibilityWithAuthIndex()[0].APIKeyEntries) != 128 {
			b.Fatal("missing credentials")
		}
	}
}
