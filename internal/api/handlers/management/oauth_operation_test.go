package management

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestLoginSetupEndsOnRetirement(t *testing.T) {
	for _, reason := range []string{"shutdown", "store", "request"} {
		t.Run(reason, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mgr := coreauth.NewManager(nil, nil, nil)
				h := &Handler{settings: configurationStore{draft: &config.Config{}}, authManager: mgr}
				defer h.Shutdown(t.Context())
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				c.Request = httptest.NewRequestWithContext(ctx, http.MethodGet, "/start", nil)
				setup, done := h.loginSetup(c)
				if setup.Err() != nil {
					t.Fatal("setup cancelled early")
				}
				var stopped chan error
				switch reason {
				case "shutdown":
					stopped = make(chan error, 1)
					go func() { stopped <- h.Shutdown(t.Context()) }()
				case "request":
					cancel()
				case "store":
					mgr.SetStore(nil)
				}
				synctest.Wait()
				if setup.Err() == nil {
					t.Error("setup did not stop")
				}
				done()
				if stopped != nil {
					if err := <-stopped; err != nil {
						t.Fatal(err)
					}
				}
			})
		})
	}
}

func TestStaleProxyRequestDoesNotStartLogin(t *testing.T) {
	h := &Handler{settings: configurationStore{draft: &config.Config{}}}
	defer h.Shutdown(t.Context())
	out := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(out)
	reader, writer := io.Pipe()
	defer reader.Close()
	c.Request = httptest.NewRequest("POST", "/login", reader)
	started := make(chan struct{})
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		h.OAuthLoginProxy(func(c *gin.Context) {
			h.startDeviceLogin(c, "fixture", "meta", func(context.Context) { close(started) })
		})(c)
	}()
	if _, err := io.WriteString(writer, "{"); err != nil {
		t.Fatal(err)
	}
	h.SetAuthManager(coreauth.NewManager(nil, nil, nil))
	if _, err := io.WriteString(writer, `"proxy_url":"direct"}`); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	<-returned
	if out.Code != http.StatusConflict || !strings.Contains(out.Body.String(), "oauth_target_changed") {
		t.Fatal(out.Code)
	}
	select {
	case <-started:
		t.Fatal("started against new target")
	default:
	}
}

func TestSavingLoginKeepsCancellationBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newOAuthSessionStore(time.Minute)
		owner, retire := context.WithCancel(t.Context())
		guard, cancel := context.WithCancel(t.Context())
		defer cancel()
		if !s.registerPending(guard, "saving", "meta", cancel, owner) || !s.BeginSave("saving", "meta") {
			t.Fatal("no save phase")
		}
		retire()
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if guard.Err() != nil || s.Cancel("saving") {
			t.Fatal("an accepted commit was cancelled")
		}
		if session, ok := s.Get("saving"); !ok || session.Phase != oauthSessionPhaseSaving {
			t.Fatal("commit expired before its result")
		}
		s.SetError("saving", "failed")
		time.Sleep(2 * time.Minute)
		if _, ok := s.Get("saving"); ok {
			t.Fatal("completed error retained beyond TTL")
		}
		s.Register("expiry", "meta")
		time.Sleep(time.Minute)
		if session, ok := s.Get("expiry"); !ok || session.Status == "" || s.IsPending("expiry", "meta") {
			t.Fatal("expired pending session appeared successful")
		}
	})
}

func TestEmbeddedLoginDoesNotStartConsoleMaintenance(t *testing.T) {
	h := NewLoginHandler(&config.Config{AuthDir: t.TempDir()}, nil)
	if h.lifetime.context() != nil || h.tasks.logins != nil || h.tasks.mutations != nil {
		t.Error("created background console resources")
	}
	if err := h.ShutdownLogins(t.Context()); err != nil {
		t.Fatal(err)
	}
	if h.tasks.logins != nil || h.tasks.mutations != nil {
		t.Fatal("shutdown created unused tasks")
	}
}

func TestRetiredLoginAcknowledgesOnlyOnceWithoutWriting(t *testing.T) {
	h, mgr, _ := recoveryFixture(t, recoveryMetadata())
	start := recoveryRequest(t, "GET", "codex-auth-url", "", func(c *gin.Context) {
		h.startCodexOAuth(c, nil, "", func(context.Context, string, *codex.PKCECodes) (*codex.CodexAuthBundle, error) {
			t.Error("exchange after retirement")
			return nil, nil
		})
	}, 200)
	state := start["state"].(string)
	mgr.SetStore(nil)
	submitRecovery(t, h, state, "ignored", 200)
	submitRecovery(t, h, state, "ignored-again", 409)
	h.lifetime.workers.Wait()
	if status := recoveryStatus(t, h, state); status["code"] != "credential_changed" {
		t.Fatal("lost conflict", status["code"])
	}
	if paths, _ := filepath.Glob(filepath.Join(h.configuredAuthDirSnapshot(), "*.oauth")); len(paths) > 0 {
		t.Fatal("retained callback")
	}
}

func TestOAuthWorkerDeadlineGuardsSave(t *testing.T) {
	for _, provider := range []string{"anthropic", "codex", "antigravity", "google-ultra", "devin", "meta", "kimi", "xai", "copilot"} {
		t.Run(provider, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := &Handler{settings: configurationStore{draft: &config.Config{}}}
				defer h.Shutdown(t.Context())
				start := func(state string) *loginWorker {
					c, _ := gin.CreateTestContext(httptest.NewRecorder())
					c.Request = httptest.NewRequest(http.MethodGet, "/login", nil)
					worker := h.beginLogin(c, state, provider, time.Second)
					if worker == nil {
						t.Fatal("login was not admitted")
					}
					return worker
				}

				late, saving := start("late"), start("saving")
				defer late.finish()
				defer saving.finish()
				if !h.oauth.BeginSave("saving", provider) {
					t.Fatal("could not begin commit")
				}
				// Provider work may return after its deadline but before the
				// worker's deferred cleanup publishes a terminal outcome.
				<-late.Done()
				<-saving.Done()
				if h.oauth.BeginSave("late", provider) || h.oauth.IsPending("late", provider) {
					t.Error("expired login still eligible for persistence")
				}
				if h.oauth.Cancel("saving") {
					t.Error("accepted commit became cancellable")
				}
				h.oauth.Complete("saving")
				if _, ok := h.oauth.lookupSession("saving", true); !ok {
					t.Fatal("lost confirmation after worker deadline")
				}
			})
		})
	}
}
