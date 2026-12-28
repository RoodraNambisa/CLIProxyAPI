package management

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	runtimeexecutor "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func expectDiagnosticConflict(t *testing.T, w *httptest.ResponseRecorder) {
	t.Helper()
	var problem credentialProblem
	if w.Code != http.StatusConflict || json.Unmarshal(w.Body.Bytes(), &problem) != nil || problem.Category != "credential_changed" || strings.Contains(w.Body.String(), "former-result") {
		t.Fatalf("expected a sanitized ownership conflict, got status %d and category %q", w.Code, problem.Category)
	}
}

func TestDiagnosticRejectsReplacedSelectionAfterNetwork(t *testing.T) {
	for _, change := range []string{"manager", "store", "file", "root", "discovery", "renewal"} {
		t.Run(change, func(t *testing.T) {
			h, manager, register := editFixture(t)
			a := register("selected.json", "first")
			var hits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				switch change {
				case "manager", "discovery":
					h.SetAuthManager(coreauth.NewManager(nil, nil, nil))
					h.SetAuthManager(manager)
				case "store":
					store, _ := manager.CredentialStoreSnapshot()
					manager.SetStore(nil)
					manager.SetStore(store)
				case "file":
					next := a.Clone()
					next.Metadata["email"] = "replacement@example.invalid"
					if _, err := manager.Register(r.Context(), next); err != nil {
						t.Error(err)
					}
				case "root":
					if err := h.SetConfig(&config.Config{AuthDir: t.TempDir()}); err != nil {
						t.Error(err)
					}
				case "renewal":
					next := a.Clone()
					next.Metadata["quota"] = "updated"
					if _, ok, err := manager.UpdateIfCurrentSourceHash(r.Context(), a, next); err != nil || !ok {
						t.Errorf("renewal: %t %v", ok, err)
					}
				}
				_, _ = io.WriteString(w, "former-result")
			}))
			defer server.Close()
			var w *httptest.ResponseRecorder
			if change == "discovery" {
				w = submitCredentialChange(t, h.DiscoverProviderCredentialModels, http.MethodPost, gin.H{"kind": "codex", "values": gin.H{"base-url": server.URL, "api-key": "fixture"}})
			} else {
				w = submitCredentialChange(t, h.APICall, http.MethodPost, gin.H{"auth_index": a.EnsureIndex(), "method": "GET", "url": server.URL})
			}
			if hits.Load() != 1 {
				t.Fatalf("unexpected request count %d, status %d", hits.Load(), w.Code)
			}
			if change == "renewal" {
				if w.Code != 200 || !strings.Contains(w.Body.String(), "former-result") {
					t.Fatalf("same credential should still own the reply, got %d", w.Code)
				}
				return
			}
			expectDiagnosticConflict(t, w)
		})
	}
}

type rebindBeforeRead struct {
	io.ReadCloser
	change func()
}

func (b *rebindBeforeRead) Read(p []byte) (int, error) {
	if f := b.change; f != nil {
		b.change = nil
		f()
	}
	return b.ReadCloser.Read(p)
}

func TestDiagnosticPinsBeforeReadingRequest(t *testing.T) {
	h, manager, _ := editFixture(t)
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1) }))
	defer srv.Close()
	intercept := func(c *gin.Context) {
		c.Request.Body = &rebindBeforeRead{c.Request.Body, func() {
			h.SetAuthManager(nil)
			h.SetAuthManager(manager)
		}}
		h.APICall(c)
	}
	w := submitCredentialChange(t, intercept, http.MethodPost, gin.H{"method": "GET", "url": srv.URL})
	expectDiagnosticConflict(t, w)
	if calls.Load() != 0 {
		t.Fatalf("request forwarded after manager changed")
	}
}

type changingProbe struct {
	sharedProbeExecutor
	rebind func()
}

func (p *changingProbe) Execute(ctx context.Context, auth *coreauth.Auth, req core.Request, opts core.Options) (core.Response, error) {
	p.rebind()
	return p.sharedProbeExecutor.Execute(ctx, auth, req, opts)
}

func TestDiagnosticProbeChecksOwnerAfterResponse(t *testing.T) {
	h, m, _ := editFixture(t)
	p := &changingProbe{sharedProbeExecutor: sharedProbeExecutor{provider: "claude"}, rebind: func() { h.SetAuthManager(nil); h.SetAuthManager(m) }}
	m.RegisterExecutor(p)
	a, err := m.Register(coreauth.WithSkipPersist(t.Context()), &coreauth.Auth{ID: "probe.json", FileName: "probe.json", Provider: p.provider})
	if err != nil {
		t.Fatal(err)
	}
	w := submitCredentialChange(t, h.ProbeAuthFileModel, http.MethodPost, gin.H{"name": a.ID, "model": "sample", "protocol": "chat"})
	if p.calls != 1 {
		t.Fatalf("probe executed %d times", p.calls)
	}
	expectDiagnosticConflict(t, w)
	if strings.Contains(w.Body.String(), "The answer is 42.") {
		t.Error("stale probe body returned")
	}
}

func TestDiagnosticCatalogDropsResultsAfterRebind(t *testing.T) {
	m := coreauth.NewManager(nil, nil, nil)
	cfg := &config.Config{}
	h := &Handler{authManager: m, settings: configurationStore{draft: cfg}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.SetAuthManager(nil)
		h.SetAuthManager(m)
		_, _ = io.WriteString(w, `{"data":[{"id":"former-result"}]}`)
	}))
	defer server.Close()
	m.RegisterExecutor(runtimeexecutor.NewXAIExecutor(cfg))
	a, err := m.Register(t.Context(), &coreauth.Auth{ID: "catalog.json", Provider: "xai", FileName: "catalog.json", Attributes: map[string]string{"base_url": server.URL, "api_key": "fixture"}})
	if err != nil {
		t.Fatal(err)
	}
	w := submitCredentialChange(t, h.RefreshXAIModels, http.MethodPost, gin.H{"name": a.ID})
	current, _ := m.GetByID(a.ID)
	if len(helps.XAIModelCatalogsForAuth(current)) != 0 {
		t.Error("stale catalog installed")
	}
	expectDiagnosticConflict(t, w)
}

func TestDiagnosticRefreshIsConditional(t *testing.T) {
	for _, change := range []string{"success", "instance", "selection"} {
		t.Run(change, func(t *testing.T) {
			owner := coreauth.NewManager(nil, nil, nil)
			peer := coreauth.NewManager(nil, nil, nil)
			h := &Handler{authManager: owner, settings: configurationStore{draft: &config.Config{}}}
			auth := &coreauth.Auth{ID: "refresh.json", FileName: "refresh.json", Provider: "antigravity", Metadata: map[string]any{"type": "antigravity", "email": "first@example.invalid", "refresh_token": "fixture-only"}}
			a, err := owner.Register(t.Context(), auth)
			if err != nil {
				t.Fatal(err)
			}
			other := auth.Clone()
			other.Metadata["email"] = "peer@example.invalid"
			if _, err = peer.Register(t.Context(), other); err != nil {
				t.Fatal(err)
			}
			d := h.diagnostics()
			d.selectAuth(a)
			transport := diagnosticRefreshTransport(func(r *http.Request) (*http.Response, error) {
				defer r.Body.Close()
				switch change {
				case "instance":
					h.SetAuthManager(peer)
				case "selection":
					if _, err := owner.Register(r.Context(), other); err != nil {
						t.Error(err)
					}
				}
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"access_token":"rotated-fixture","expires_in":1200}`))}, nil
			})
			token, err := d.refreshAntigravityOAuthAccessToken(t.Context(), a, transport)
			current, _ := owner.GetByID(a.ID)
			untouched, _ := peer.GetByID(a.ID)
			if untouched.Metadata["access_token"] != nil {
				t.Fatal("renewal reached a different manager")
			}
			if change == "success" {
				if err != nil || token == "" || current.Metadata["access_token"] != token || current.LastRefreshedAt.IsZero() || !d.current() {
					t.Errorf("renewal missing or invalidated, timestamp recorded=%t, err=%v", !current.LastRefreshedAt.IsZero(), err)
				}
			} else if err == nil || token != "" || current.Metadata["access_token"] != nil {
				t.Fatal("renewal outlived selected owner")
			}
		})
	}
}

type diagnosticRefreshTransport func(*http.Request) (*http.Response, error)

func (f diagnosticRefreshTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
