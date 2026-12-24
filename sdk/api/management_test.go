package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func loginRequest(handler gin.HandlerFunc, method, path string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(method, path, nil)
	handler(c)
	return recorder
}

func TestStandaloneLoginShutdown(t *testing.T) {
	cfg := &config.Config{AuthDir: t.TempDir()}
	old := NewManagementTokenRequester(cfg, nil)
	closeable, ok := old.(interface{ Shutdown(context.Context) error })
	if !ok {
		t.Fatal("embedded login has no shutdown path")
	}
	defer closeable.Shutdown(t.Context())
	cfg.AuthDir = ""
	w := loginRequest(old.RequestCodexToken, http.MethodGet, "/codex-auth-url")
	var response struct{ State string }
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &response) != nil || response.State == "" {
		t.Fatal("no callback session")
	}
	if err := closeable.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := closeable.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	status := loginRequest(old.GetAuthStatus, http.MethodGet, "/status?state="+response.State)
	var terminal struct{ Status string }
	if err := json.Unmarshal(status.Body.Bytes(), &terminal); err != nil || terminal.Status != "error" {
		t.Fatal("login remained active on shutdown")
	}
	if got := loginRequest(old.RequestCodexToken, http.MethodGet, "/codex-auth-url"); got.Code != http.StatusServiceUnavailable {
		t.Fatal("login restarted after shutdown")
	}
	if got := loginRequest(old.RequestGeminiCLIToken, http.MethodGet, "/gemini-auth-url"); got.Code != http.StatusGone {
		t.Fatal("retired Gemini CLI route changed")
	}
}

func TestEmbeddedProviderRoutesRespectShutdown(t *testing.T) {
	s := NewManagementLoginService(&config.Config{AuthDir: t.TempDir(), Port: 8317}, nil)
	if err := s.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	for name, route := range map[string]gin.HandlerFunc{
		"anthropic": s.RequestAnthropicToken, "codex": s.RequestCodexToken,
		"antigravity": s.RequestAntigravityToken, "kimi": s.RequestKimiToken,
		"google-ultra": s.RequestGoogleUltraToken, "meta": s.RequestMetaToken,
		"xai": s.RequestXAIToken, "copilot": s.RequestCopilotToken, "devin": s.RequestDevinToken,
	} {
		t.Run(name, func(t *testing.T) {
			if w := loginRequest(route, http.MethodGet, "/"+name+"-auth-url"); w.Code < 400 {
				t.Fatalf("accepted: %d", w.Code)
			}
		})
	}
}
