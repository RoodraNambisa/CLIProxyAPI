package management

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestOAuthRedirectSetupFailureReleasesPrivateClient(t *testing.T) {
	for _, tc := range []struct {
		provider string
		status   int
		message  string
	}{
		{"anthropic", 500, "callback server unavailable"},
		{"codex", 500, "oauth_callback_unavailable"},
		{"antigravity", 500, "callback server unavailable"},
		{"google-ultra", 503, "Google AI Ultra callback unavailable"},
	} {
		t.Run(tc.provider, func(t *testing.T) {
			h := &Handler{settings: configurationStore{draft: &config.Config{}}}
			defer h.Shutdown(t.Context())
			out := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(out)
			c.Request = httptest.NewRequest(http.MethodGet, "/login?is_webui=true", nil)
			var closed atomic.Int32
			flow := codeLogin{provider: tc.provider, closeClient: func() { closed.Add(1) }}
			if h.startOAuthCodeLogin(c, "setup", flow, func(context.Context) { t.Error("provider ran") }) ||
				out.Code != tc.status || !strings.Contains(out.Body.String(), tc.message) || closed.Load() != 1 ||
				h.oauth.IsPending("setup", tc.provider) {
				t.Fatalf("setup failure: status %d, cleanups %d", out.Code, closed.Load())
			}
		})
	}
}

func TestOAuthRedirectLifetime(t *testing.T) {
	for _, mode := range []string{"rejected", "deadline", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := &Handler{settings: configurationStore{draft: &config.Config{}}}
				defer h.Shutdown(t.Context())
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Request = httptest.NewRequest(http.MethodGet, "/login", nil)
				var closed, ran atomic.Int32
				flow := codeLogin{provider: "google-ultra", ttl: time.Second, closeClient: func() { closed.Add(1) }}
				if mode == "rejected" {
					if err := h.Shutdown(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
				accepted := h.startOAuthCodeLogin(c, "lifetime", flow, func(ctx context.Context) {
					ran.Add(1)
					<-ctx.Done()
				})
				synctest.Wait()
				if mode == "rejected" {
					if accepted || ran.Load() != 0 {
						t.Fatal("ran after shutdown")
					}
				} else {
					if !accepted || ran.Load() != 1 || closed.Load() != 0 {
						t.Fatal("unexpected startup or premature close")
					}
					if mode == "cancel" {
						h.oauth.Cancel("lifetime")
					} else {
						time.Sleep(time.Second)
					}
					synctest.Wait()
				}
				if closed.Load() != 1 || h.oauth.IsPending("lifetime", flow.provider) {
					t.Fatal("provider released incorrectly or login still pending")
				}
			})
		})
	}
}
