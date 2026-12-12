package management

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/claude"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	sdkauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestOAuthLoginProxyIsolationAndSaving(t *testing.T) {
	dir := t.TempDir()
	cfg := &config.Config{AuthDir: dir}
	cfg.ProxyURL = "direct"
	h := &Handler{cfg: cfg, tokenStore: sdkauth.NewFileTokenStore(), authManager: auth.NewManager(nil, nil, nil)}
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Proxy-Authorization") == "" || r.URL.Host != "oauth.invalid" {
			t.Error("proxy did not receive isolated authentication")
		}
		requests.Add(1)
		_, _ = io.WriteString(w, "ok")
	}))
	defer server.Close()
	raw := strings.Replace(server.URL, "http://", "http://private:secret@", 1)
	for _, save := range []bool{false, true} {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest("POST", "/codex-auth-url", strings.NewReader(fmt.Sprintf(`{"proxy_url":%q,"save_proxy":%t}`, raw, save)))
		var ctx context.Context
		WithOAuthLoginProxy(func(c *gin.Context) {
			scoped := h.oauthLoginConfig(c)
			if scoped.ProxyURL != raw || h.currentConfig().ProxyURL != "direct" {
				t.Fatal("proxy override escaped session")
			}
			ctx = PopulateAuthContext(t.Context(), c)
			client := util.SetProxy(&scoped.SDKConfig, &http.Client{})
			response, err := client.Get("http://oauth.invalid/token")
			if err != nil {
				t.Fatal(err)
			}
			_ = response.Body.Close()
			client.CloseIdleConnections()
			c.JSON(200, gin.H{"status": "ok"})
		})(c)
		if recorder.Code != 200 || ctx == nil || strings.Contains(recorder.Body.String(), "secret") {
			t.Fatal("invalid login response")
		}
		if strings.Contains(loginProxyError(ctx, errors.New(raw)).Error(), "secret") {
			t.Fatal("error leaked credentials")
		}
		name := fmt.Sprintf("fixture-%t.json", save)
		record := &auth.Auth{ID: name, FileName: name, Provider: "claude", Storage: &claude.ClaudeTokenStorage{AccessToken: "fixture"}, Metadata: map[string]any{"email": "fixture@example.test"}}
		path, err := h.saveTokenRecord(ctx, record)
		if err != nil {
			t.Fatal(err)
		}
		contents, err := os.ReadFile(path)
		var metadata map[string]any
		if err != nil || json.Unmarshal(contents, &metadata) != nil || (metadata["proxy_url"] == raw) != save || (record.ProxyURL == raw) != save {
			t.Fatalf("unexpected persistence for save=%t", save)
		}
		if !save && strings.Contains(string(contents), "secret") {
			t.Fatal("login-only proxy leaked")
		}
	}
	if requests.Load() != 2 {
		t.Fatal("proxy bypassed")
	}
}

func TestOAuthLoginProxyValidationAndCancel(t *testing.T) {
	for _, url := range []string{"", "file:///secret", "https://user:secret@/", "http://user:secret@host:99999", "http://********:********@host:8000", "http://host/path?token=secret"} {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/", strings.NewReader(fmt.Sprintf(`{"proxy_url":%q}`, url)))
		WithOAuthLoginProxy(func(*gin.Context) { t.Fatal("accepted invalid override") })(c)
		if w.Code != 400 || strings.Contains(w.Body.String(), "secret") {
			t.Fatal(w.Body.String())
		}
	}
	h := &Handler{cfg: &config.Config{AuthDir: t.TempDir()}}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/codex-auth-url", strings.NewReader(`{"proxy_url":"http://test:secret@127.0.0.1:3000","save_proxy":true}`))
	WithOAuthLoginProxy(h.RequestCodexToken)(c)
	var result struct{ State string }
	if json.Unmarshal(w.Body.Bytes(), &result) != nil || result.State == "" || strings.Contains(w.Body.String(), "secret") {
		t.Fatal("authorization URL leaked proxy data")
	}
	if !CancelOAuthSession(result.State) || beginOAuthSessionSave(result.State, "codex") == nil {
		t.Fatal("canceled session permitted save")
	}
	CompleteOAuthSession(result.State)
}
