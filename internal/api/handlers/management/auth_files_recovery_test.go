package management

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestRefreshAuthFilesOperator(t *testing.T) {
	m := auth.NewManager(nil, nil, nil)
	h := &Handler{authManager: m, settings: configurationStore{draft: &config.Config{AuthDir: t.TempDir()}}}
	var calls atomic.Int32
	m.RegisterExecutor(codexPlanRefreshTestExecutor{refreshFn: func(a *auth.Auth) (*auth.Auth, error) {
		if a.EffectiveProxyURL() != "http://proxy.example.test" {
			t.Error("proxy missing")
		}
		calls.Add(1)
		if a.ID == "bad.json" {
			return nil, errors.New("secret-upstream-failure")
		}
		a.Metadata["access_token"] = "secret-rotated"
		return a, nil
	}})
	for _, id := range []string{"one.json", "bad.json", "disabled.json", "no-token.json"} {
		a := &auth.Auth{ID: id, Provider: "codex", FileName: id, ProxyURL: "http://proxy.example.test", Disabled: id == "disabled.json", Metadata: map[string]any{"refresh_token": "secret-old", "access_token": "old"}}
		if id == "no-token.json" {
			a.Metadata = nil
		}
		if _, err := m.Register(t.Context(), a); err != nil {
			t.Fatal(err)
		}
	}
	m.MarkResult(t.Context(), auth.Result{AuthID: "one.json", Model: "model", Error: &auth.Error{HTTPStatus: 429}})
	run := func(body string, want int) []refreshOutcome {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/", strings.NewReader(body))
		h.RefreshAuthFiles(c)
		if w.Code != want || strings.Contains(w.Body.String(), "secret") {
			t.Fatalf("status %d %s", w.Code, w.Body.String())
		}
		var result struct{ Results []refreshOutcome }
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result.Results
	}
	run(`{"all":true,"name":"one.json"}`, 400)
	if results := run(`{"name":"one.json"}`, 200); len(results) != 1 || !results[0].OK {
		t.Fatal(results)
	}
	current, _ := m.GetByID("one.json")
	if current.LastRefreshedAt.IsZero() || current.Metadata["access_token"] != "secret-rotated" || !current.ModelStates["model"].Quota.Exceeded {
		t.Fatal("refresh did not preserve quota or install token")
	}
	results := run(`{"names":["bad.json","missing.json","disabled.json","no-token.json","bad.json"]}`, 200)
	if len(results) != 4 || calls.Load() != 2 || results[0].Code != "refresh_failed" || results[1].Code != "not_found" || results[2].Code != "disabled" || results[3].Code != "unsupported" {
		t.Fatal(results)
	}
}

func TestVerifiedInferenceRecovery(t *testing.T) {
	for _, mode := range []string{"completed", "empty", "disabled", "concurrent", "shared", "fixed-401", "fixed-429"} {
		t.Run(mode, func(t *testing.T) {
			m := auth.NewManager(nil, nil, nil)
			cfg := &config.Config{AuthDir: t.TempDir(), SaveCooldownStatus: true}
			if strings.HasPrefix(mode, "fixed-") {
				cfg.FixedErrorCooldowns = []config.FixedErrorCooldownRule{{MessageContains: "manual", Scope: "auth", CooldownSeconds: 1800}}
			}
			m.SetConfig(cfg)
			const id = "operator-fixture.json"
			const model = "grok-4.6"
			delay := time.Hour
			fail := func(key string) {
				m.MarkResult(t.Context(), auth.Result{AuthID: id, Model: key, RetryAfter: &delay, Error: &auth.Error{HTTPStatus: 429, Message: "wait"}})
			}
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				body, _ := io.ReadAll(r.Body)
				if strings.Contains(string(body), "custom") || r.Header.Get("Authorization") != "Bearer test-only" {
					t.Error("request not isolated")
				}
				if mode == "concurrent" {
					fail(model)
				}
				w.Header().Set("Content-Type", "text/event-stream")
				if mode == "empty" {
					_, _ = io.WriteString(w, "data: [DONE]\n\n")
					return
				}
				_, _ = io.WriteString(w, probeResponsesFixture)
			}))
			defer server.Close()
			if _, err := m.Register(t.Context(), &auth.Auth{ID: id, FileName: id, Provider: "xai", Disabled: mode == "disabled", Attributes: map[string]string{"base_url": server.URL, "api_key": "test-only"}}); err != nil {
				t.Fatal(err)
			}
			reg := registry.GetGlobalRegistry()
			reg.RegisterClient(id, "xai", []*registry.ModelInfo{{ID: model}, {ID: "sibling"}})
			t.Cleanup(func() { reg.UnregisterClient(id) })
			fail("sibling")
			switch mode {
			case "shared":
				fail("")
			case "fixed-401", "fixed-429":
				failure := &auth.Error{HTTPStatus: 401, Message: "manual"}
				if mode == "fixed-429" {
					failure.HTTPStatus, failure.Code = 429, "credential_quota"
				}
				m.MarkResult(t.Context(), auth.Result{AuthID: id, Model: model, Error: failure})
			default:
				fail(model)
			}
			before, _ := m.GetByID(id)
			h := &Handler{authManager: m, settings: configurationStore{draft: cfg}}
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest("POST", "/", strings.NewReader(`{"name":"operator-fixture.json","model":"grok-4.6","prompt":"custom","upstream":"https://untrusted.example.test"}`))
			h.VerifyAuthFileInference(c)
			a, _ := m.GetByID(id)
			want := mode == "completed" || mode == "shared"
			if a.InferenceVerifiedAt.IsZero() == want || strings.Contains(w.Body.String(), "test-only") || strings.Contains(w.Body.String(), `"recovered":true`) != want {
				t.Fatalf("response=%s", w.Body.String())
			}
			if mode == "disabled" {
				if calls.Load() != 0 || !a.Disabled {
					t.Fatal("disabled credential used")
				}
				return
			}
			if !a.ModelStates["sibling"].Quota.Exceeded || calls.Load() != 1 {
				t.Fatal("changed unrelated state or retried")
			}
			if strings.HasPrefix(mode, "fixed-") {
				if w.Code != http.StatusConflict || a.CooldownScope != "auth" || !a.NextRetryAfter.After(time.Now()) || !a.NextRetryAfter.Equal(before.NextRetryAfter) {
					t.Fatalf("fixed cooldown changed: status=%d before=%v after=%v", w.Code, before.NextRetryAfter, a.NextRetryAfter)
				}
				return
			}
			if mode == "shared" && a.CooldownScope == "auth" || mode != "shared" && a.ModelStates[model].Quota.Exceeded == want {
				t.Fatal("wrong recovery scope")
			}
		})
	}
}
