package management

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/googleultra"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestGoogleUltraLoginAndCancellation(t *testing.T) {
	cfg := &config.Config{AuthDir: t.TempDir()}
	h := NewHandlerWithoutConfigFilePath(cfg, nil)
	defer func() { _ = h.Shutdown(t.Context()) }()
	router := gin.New()
	router.GET("/auth", h.RequestGoogleUltraToken)
	router.GET("/config", h.GetConfig)
	get := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		return w
	}
	if w := get("/auth"); w.Code != 400 {
		t.Fatal("unconfigured login enabled")
	}
	cfg.GoogleUltra = config.GoogleUltraConfig{ClientID: "test-id", ClientVersion: "fixture/1", ClientSecret: "hidden-marker"}
	if err := h.SetConfig(cfg); err != nil {
		t.Fatal(err)
	}
	if w := get("/config"); strings.Contains(w.Body.String(), "hidden-marker") || !strings.Contains(w.Body.String(), `"google-ultra-configured":true`) {
		t.Fatal("bad management capability response")
	}
	start := func() string {
		w := get("/auth")
		var res struct{ URL, State string }
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &res) != nil {
			t.Fatalf("start: %d", w.Code)
		}
		u, err := url.Parse(res.URL)
		if err != nil || u.Query().Get("state") != res.State || u.Query().Get("nonce") == "" || u.Query().Get("code_challenge") == "" || !strings.Contains(u.Query().Get("scope"), googleultra.PlanScope) || !IsOAuthSessionPending(res.State, "google-ultra") {
			t.Fatal("invalid authorization request")
		}
		return res.State
	}
	state := start()
	if _, err := WriteOAuthCallbackFileForPendingSession(cfg.AuthDir, "antigravity", state, "code", ""); err == nil {
		t.Fatal("provider mismatch accepted")
	}
	if !CancelOAuthSession(state) {
		t.Fatal("session not canceled")
	}
	if _, err := WriteOAuthCallbackFileForPendingSession(cfg.AuthDir, "google-ultra", state, "code", ""); err == nil {
		t.Fatal("stale callback accepted")
	}
	state = start()
	if _, err := WriteOAuthCallbackFileForPendingSession(cfg.AuthDir, "google-ultra", state, "", "access_denied"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for IsOAuthSessionPending(state, "google-ultra") && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if _, status, ok := GetOAuthSession(state); !ok || status == "" {
		t.Fatal("denied callback did not fail")
	}
	CompleteOAuthSession(state)
}

func TestGoogleUltraSettingsSecret(t *testing.T) {
	path := writeTestConfigFile(t)
	h := &Handler{settings: configurationStore{draft: &config.Config{}, path: path}}
	h.SetRuntimeConfigApplier(func(context.Context, *config.Config) (config.RuntimeApplyResult, error) {
		return config.RuntimeApplyResult{Applied: true}, nil
	})
	patch := func(raw string) int {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("PATCH", "/google-ultra", strings.NewReader(raw))
		h.PatchGoogleUltra(c)
		if strings.Contains(w.Body.String(), "test-secret") {
			t.Fatal("secret echoed")
		}
		return w.Code
	}
	if patch(`{"client-id":"one","client-version":"test","client-secret":"test-secret"}`) != 200 ||
		patch(`{"client-id":"two","client-version":"changed"}`) != 400 ||
		patch(`{"client-id":"one","client-version":"changed"}`) != 200 {
		t.Fatal("unexpected patch status")
	}
	cfg, err := config.LoadConfig(path)
	if err != nil || cfg.GoogleUltra.ClientSecret != "test-secret" || cfg.GoogleUltra.ClientVersion != "changed" {
		t.Fatal("secret lost")
	}
}
