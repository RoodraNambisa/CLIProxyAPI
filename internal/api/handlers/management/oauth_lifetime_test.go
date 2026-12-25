package management

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestLoginCannotRebindBetweenSetupAndRegistration(t *testing.T) {
	for _, mode := range []string{"store", "manager", "directory", "pool", "shutdown"} {
		t.Run(mode, func(t *testing.T) {
			mgr := coreauth.NewManager(nil, nil, nil)
			root := t.TempDir()
			cfg := &config.Config{AuthDir: root}
			h := NewHandlerWithoutConfigFilePath(cfg, mgr)
			defer h.Shutdown(t.Context())
			out := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(out)
			c.Request = httptest.NewRequest(http.MethodGet, "/fixture", nil)
			if h.oauthLoginConfig(c) == nil {
				t.Fatal("no original config")
			}
			switch mode {
			case "store":
				mgr.SetStore(nil)
			case "manager":
				h.SetAuthManager(nil)
				h.SetAuthManager(mgr)
			case "directory":
				if err := h.SetConfig(&config.Config{AuthDir: t.TempDir()}); err != nil {
					t.Fatal(err)
				}
				if err := h.SetConfig(cfg); err != nil {
					t.Fatal(err)
				}
			case "pool":
				h.credentialResources().retireBinding()
			case "shutdown":
				if err := h.Shutdown(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			started := make(chan struct{}, 1)
			ok := h.startDeviceLogin(c, "fixture", "kimi", func(ctx context.Context) { started <- struct{}{} })
			if err := h.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			if ok || out.Code < 400 || len(started) > 0 || h.oauth.IsPending("fixture", "kimi") {
				t.Fatalf("stale registration: %t HTTP %d", ok, out.Code)
			}
		})
	}
}

func TestPendingLoginFollowsStoreLifetime(t *testing.T) {
	for _, provider := range []string{"anthropic", "codex", "antigravity", "google-ultra", "devin", "meta", "kimi", "xai", "copilot"} {
		t.Run(provider, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mgr := coreauth.NewManager(nil, nil, nil)
				h := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: t.TempDir()}, mgr)
				defer h.Shutdown(t.Context())
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Request = httptest.NewRequest(http.MethodGet, "/login", nil)
				state := "fixture-" + provider
				entered := make(chan context.Context, 1)
				run := func(ctx context.Context) { entered <- ctx; <-ctx.Done() }
				var ok bool
				switch provider {
				case "anthropic", "codex", "antigravity", "google-ultra":
					ok = h.startOAuthCodeLogin(c, state, codeLogin{provider: provider}, run)
				default:
					ok = h.startDeviceLogin(c, state, provider, run)
				}
				if !ok {
					t.Fatal("registration refused")
				}
				ctx := <-entered
				mgr.SetStore(nil)
				synctest.Wait()
				if ctx.Err() == nil || h.oauth.IsPending(state, provider) || h.oauth.BeginSave(state, provider) {
					t.Fatal("pending login survived replacement")
				}
				if session, found := h.oauth.Get(state); !found || session.Status == "" {
					t.Fatal("missing terminal status")
				}
			})
		})
	}
}

func TestCopilotSetupCannotPublishAfterDirectorySwitch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mgr := coreauth.NewManager(nil, nil, nil)
		h := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: t.TempDir()}, mgr)
		defer h.Shutdown(t.Context())
		out := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(out)
		c.Request = httptest.NewRequest(http.MethodGet, "/login", nil)
		calls := 0
		client := &http.Client{Transport: copilotLoginTransport(func(r *http.Request) (*http.Response, error) {
			calls++
			h.SetAuthManager(nil)
			h.SetAuthManager(mgr)
			return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"device_code":"example","user_code":"EX-1","verification_uri":"https://github.com/login/device","expires_in":600,"interval":5}`))}, nil
		})}
		h.startCopilotDeviceLogin(c, client)
		if out.Code < 400 || calls != 1 {
			t.Fatalf("setup returned HTTP %d, calls %d", out.Code, calls)
		}
	})
}

func TestLoginRejectsLateRegistrationAfterShutdown(t *testing.T) {
	h := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: t.TempDir()}, nil)
	if err := h.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodGet, "/login", nil)
	if h.startDeviceLogin(c, "late", "meta", func(context.Context) { t.Error("worker ran after stop") }) {
		t.Fatal("late registration")
	}
}
