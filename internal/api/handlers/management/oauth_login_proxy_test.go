package management

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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
	h := &Handler{settings: configurationStore{draft: cfg}, tokenStore: sdkauth.NewFileTokenStore(), authManager: auth.NewManager(nil, nil, nil)}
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
	h := &Handler{settings: configurationStore{draft: &config.Config{AuthDir: t.TempDir()}}}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/codex-auth-url", strings.NewReader(`{"proxy_url":"http://test:secret@127.0.0.1:3000","save_proxy":true}`))
	WithOAuthLoginProxy(h.RequestCodexToken)(c)
	defer h.lifetime.workers.Wait()
	var result struct{ State string }
	if json.Unmarshal(w.Body.Bytes(), &result) != nil || result.State == "" || strings.Contains(w.Body.String(), "secret") {
		t.Fatal("authorization URL leaked proxy data")
	}
	if !h.oauth.Cancel(result.State) || h.oauth.beginSave(result.State, "codex") == nil {
		t.Fatal("canceled session permitted save")
	}
	h.oauth.Complete(result.State)
}

func TestOAuthLoginProxyCancelDuringExchange(t *testing.T) {
	for _, provider := range []string{"codex", "anthropic", "antigravity"} {
		t.Run(provider, func(t *testing.T) {
			dir := t.TempDir()
			h := &Handler{settings: configurationStore{draft: &config.Config{AuthDir: dir}}}
			start := map[string]gin.HandlerFunc{"codex": h.RequestCodexToken, "anthropic": h.RequestAnthropicToken, "antigravity": h.RequestAntigravityToken}[provider]
			accepted := make(chan net.Conn, 1)
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodConnect {
					t.Errorf("method=%s", r.Method)
					return
				}
				conn, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				accepted <- conn
			}))
			defer proxy.Close()
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest("POST", "/"+provider+"-auth-url", strings.NewReader(fmt.Sprintf(`{"proxy_url":%q,"save_proxy":true}`, proxy.URL)))
			WithOAuthLoginProxy(start)(c)
			var res struct{ State string }
			if json.Unmarshal(w.Body.Bytes(), &res) != nil || res.State == "" {
				t.Fatal("missing state")
			}
			defer h.oauth.Complete(res.State)
			body, err := json.Marshal(oauthCallback{Code: "fixture", State: res.State})
			if err != nil {
				t.Fatal(err)
			}
			tmp := filepath.Join(dir, "callback.tmp")
			if err := os.WriteFile(tmp, body, 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(tmp, filepath.Join(dir, ".oauth-"+provider+"-"+res.State+".oauth")); err != nil {
				t.Fatal(err)
			}
			var conn net.Conn
			select {
			case conn = <-accepted:
			case <-time.After(4 * time.Second):
				t.Fatal("no proxy CONNECT")
			}
			defer func() { _ = conn.Close() }()
			out := httptest.NewRecorder()
			cc, _ := gin.CreateTestContext(out)
			cc.Request = httptest.NewRequest("DELETE", "/oauth-session?state="+res.State, nil)
			h.CancelAuthSession(cc)
			if !strings.Contains(out.Body.String(), `"cancelled":true`) {
				t.Fatal(out.Body.String())
			}
			if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
				t.Fatal(err)
			}
			if _, err := io.Copy(io.Discard, conn); err != nil && os.IsTimeout(err) {
				t.Fatal("proxy CONNECT survived cancellation")
			}
			h.lifetime.workers.Wait()
			if _, status, _ := h.oauth.lookup(res.State); status != oauthSessionCancelledStatus || h.oauth.beginSave(res.State, provider) == nil {
				t.Fatal("cancelled login allowed save")
			}
		})
	}
}

func TestOAuthCodeLoginShutdownAndSaveBoundary(t *testing.T) {
	h := &Handler{}
	start := func(state string) context.Context {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("GET", "/codex-auth-url", nil)
		started := make(chan context.Context, 1)
		if !h.startOAuthCodeLogin(c, state, codeLogin{provider: "codex"}, func(ctx context.Context) { started <- ctx; <-ctx.Done() }) {
			t.Fatal("login failed")
		}
		t.Cleanup(func() { h.oauth.Complete(state) })
		return <-started
	}
	saving := start("login-saving")
	pending := start("login-pending")
	if h.oauth.beginSave("login-saving", "codex") != nil || h.oauth.Cancel("login-saving") || saving.Err() != nil {
		t.Fatal("save boundary did not exclude cancellation")
	}
	if err := h.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if pending.Err() == nil || h.oauth.IsPending("login-pending", "codex") {
		t.Fatal("shutdown did not retire pending login")
	}
}

func TestManagementLoginErrorDoesNotEchoProviderContent(t *testing.T) {
	for _, err := range []error{
		errors.New("synthetic-private-body"),
		fmt.Errorf("synthetic-private-body: %w", context.Canceled),
		fmt.Errorf("synthetic-private-body: %w", context.DeadlineExceeded),
	} {
		got := loginProxyError(t.Context(), err)
		if got == nil || strings.Contains(got.Error(), "synthetic-private-body") {
			t.Error("public login failure exposed the upstream detail")
		}
	}
	if loginProxyError(t.Context(), nil) != nil {
		t.Fatal("introduced an error on success")
	}
}
