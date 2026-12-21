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
		"/gemini-api-key": h.GetGeminiKeys, "/interactions-api-key": h.GetInteractionsKeys,
		"/codex-api-key": h.GetCodexKeys, "/claude-api-key": h.GetClaudeKeys,
		"/xai-api-key": h.GetXAIKeys, "/vertex-api-key": h.GetVertexCompatKeys,
		"/openai-compatibility": h.GetOpenAICompat,
	}
	for path, get := range lists {
		r.GET(path, get)
	}
	r.PUT("/codex-api-key", h.PutCodexKeys)
	r.PATCH("/codex-api-key", h.PatchCodexKey)
	r.DELETE("/codex-api-key", h.DeleteCodexKey)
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
	endpoint := "/provider-credentials/" + created.ID
	body := fmt.Sprintf(`{"revision":%q,"values":{"priority":4}}`, created.Revision)
	if w := call("PATCH", endpoint, body); w.Code != 200 {
		t.Fatalf("immediate edit failed: %d", w.Code)
	}
	for _, method := range []string{"PATCH", "DELETE"} {
		if w := call(method, endpoint, body); w.Code != 409 {
			t.Fatalf("%s with stale revision: %d", method, w.Code)
		}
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
