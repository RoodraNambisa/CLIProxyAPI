package management

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	sdkauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

const recoveryName = "fixture-recovery.json"
const recoveryProxy = "http://fixture:fake-proxy-secret@proxy.example.test:3180"

func recoveryJWT(workspace, user, sub, email string, verified bool) string {
	raw, _ := json.Marshal(gin.H{
		"email": email, "email_verified": verified, "sub": sub,
		"https://api.openai.com/auth": gin.H{"chatgpt_account_id": workspace, "chatgpt_user_id": user, "user_id": user, "chatgpt_plan_type": "pro"},
	})
	return "e30." + base64.RawURLEncoding.EncodeToString(raw) + ".sig"
}

func recoveryBundle(suffix string) *codex.CodexAuthBundle {
	return &codex.CodexAuthBundle{TokenData: codex.CodexTokenData{
		AccessToken: "fake-access-" + suffix, RefreshToken: "fake-refresh-" + suffix, Email: "demo@example.test",
		AccountID: "w1", IDToken: recoveryJWT("w1", "u1", "s1", "demo@example.test", true),
		Expire: time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
	}}
}

func recoveryMetadata() map[string]any {
	return map[string]any{
		"type": "codex", "email": "demo@example.test", "account_id": "w1", "id_token": recoveryJWT("w1", "u1", "s1", "demo@example.test", true),
		"access_token": "fake-access-old", "refresh_token": "fake-refresh-old", "expired": time.Now().Add(-time.Hour).UTC().Format(time.RFC3339),
		"last_refresh": "2020-01-01T00:00:00Z", "proxy_url": recoveryProxy, "priority": 39, "credential_uid": "stable-link",
		"custom": map[string]any{"keep": []string{"unchanged"}}, "note": "original",
	}
}

func recoveryFixture(t *testing.T, meta map[string]any) (*Handler, *coreauth.Manager, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, recoveryName)
	data, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{AuthDir: dir}
	cfg.RemoteManagement.AuthFilesPagination.Enabled = true
	store := sdkauth.NewFileTokenStore()
	store.SetBaseDir(dir)
	manager := coreauth.NewManager(store, nil, nil)
	manager.SetConfig(cfg)
	if err = manager.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	h := &Handler{authManager: manager, tokenStore: store, settings: configurationStore{draft: cfg}}
	t.Cleanup(func() {
		if errShutdown := h.Shutdown(context.Background()); errShutdown != nil {
			t.Error(errShutdown)
		}
	})
	return h, manager, path
}

func assertRecoverySafe(t *testing.T, body string) {
	t.Helper()
	for _, secret := range []string{"fake-access-", "fake-refresh-", "fake-code-", "fake-proxy-secret", ".sig", "fake-sensitive", "fake-state-secret"} {
		if strings.Contains(body, secret) {
			t.Fatal("sensitive data in recovery response")
		}
	}
}

func recoveryRequest(t *testing.T, method, path, body string, handler gin.HandlerFunc, want int) gin.H {
	t.Helper()
	w := performManagementRequest(t, method, "/v0/management/"+path, body, handler)
	assertRecoverySafe(t, w.Body.String())
	var result gin.H
	if w.Code != want || json.Unmarshal(w.Body.Bytes(), &result) != nil || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("%s: status=%d body=%s", path, w.Code, w.Body.String())
	}
	if want >= 400 || result["status"] == "error" {
		for _, key := range []string{"message", "error", "retryable", "code"} {
			if result[key] == nil {
				t.Fatalf("missing %s in %v", key, result)
			}
		}
	}
	return result
}

func startRecovery(t *testing.T, h *Handler, body string, exchange codexOAuthExchange) string {
	t.Helper()
	if exchange == nil {
		exchange = func(_ context.Context, code string, pkce *codex.PKCECodes) (*codex.CodexAuthBundle, error) {
			if !strings.HasPrefix(code, "fake-code-") || pkce == nil || pkce.CodeVerifier == "" {
				return nil, errors.New("invalid exchange input")
			}
			return recoveryBundle(strings.TrimPrefix(code, "fake-code-")), nil
		}
	}
	result := recoveryRequest(t, "POST", "auth-files/codex/reauthorize", body, func(c *gin.Context) { h.reauthorizeCodexCredential(c, exchange) }, 200)
	state, _ := result["state"].(string)
	raw, _ := result["url"].(string)
	u, err := url.Parse(raw)
	if err != nil || state == "" || u.Query().Get("state") != state || result["status"] != "ok" || u.Query().Get("code_challenge") == "" {
		t.Fatal("invalid PKCE response")
	}
	t.Cleanup(func() { h.oauth.Cancel(state); h.oauth.Complete(state) })
	return state
}

func submitRecovery(t *testing.T, h *Handler, state, code string, want int) {
	t.Helper()
	body, _ := json.Marshal(gin.H{"provider": "codex", "state": state, "code": "fake-code-" + code})
	recoveryRequest(t, "POST", "oauth-callback", string(body), h.PostOAuthCallback, want)
}

func recoveryStatus(t *testing.T, h *Handler, state string) gin.H {
	t.Helper()
	return recoveryRequest(t, "GET", "get-auth-status?state="+state, "", h.GetAuthStatus, 200)
}

func TestCodexRecoveryPreservesFileAndReportsEvidence(t *testing.T) {
	for _, disabled := range []bool{false, true} {
		t.Run(fmt.Sprint(disabled), func(t *testing.T) {
			meta := recoveryMetadata()
			meta["disabled"] = disabled
			h, m, path := recoveryFixture(t, meta)
			a, _ := m.GetByID(recoveryName)
			before := a.RuntimeInstanceID()
			var calls atomic.Int32
			m.RegisterExecutor(recoveryProbeExecutor{run: func(*coreauth.Auth, core.Request, core.Options) (core.Response, error) {
				calls.Add(1)
				return core.Response{}, nil
			}})
			body := fmt.Sprintf(`{"auth_index":%q,"verify":%t,"verify_model":"demo"}`, a.Index, disabled)
			state := startRecovery(t, h, body, nil)
			if recoveryStatus(t, h, state)["status"] != "wait" {
				t.Fatal("expected pending")
			}
			submitRecovery(t, h, state, "new", 200)
			h.lifetime.workers.Wait()
			result := recoveryStatus(t, h, state)
			if result["status"] != "ok" || result["saved"] != true || result["adopted"] != true || result["renewal_verified"] != false || result["renewal_verified_at"] != nil || result["inference_verified"] != false || result["recovery_stage"] != "loaded" || calls.Load() != 0 {
				t.Fatalf("invalid recovery status: %v", result)
			}
			if disabled && result["verification_status"] != "disabled" || !disabled && result["verification_status"] != "not_requested" {
				t.Fatal(result)
			}
			submitRecovery(t, h, state, "duplicate", 409)
			current, found := m.GetByID(recoveryName)
			if !found || current.RuntimeInstanceID() == before || current.Metadata["access_token"] != "fake-access-new" {
				t.Fatal("the new login was not installed")
			}
			if current.Index != a.Index {
				t.Error("credential index changed")
			}
			// File stores can canonicalize the temporary directory (for
			// example /var -> /private/var). Compare the runtime paths exactly
			// and verify that both names resolve to the same committed file.
			stored, errStored := os.Stat(current.Attributes["path"])
			fixture, errFixture := os.Stat(path)
			if current.Attributes["path"] != a.Attributes["path"] || errStored != nil || errFixture != nil || !os.SameFile(stored, fixture) {
				t.Fatal("the original credential path was not preserved")
			}
			if current.Disabled != disabled {
				t.Error("disabled state changed")
			}
			if current.ProxyURL != recoveryProxy {
				t.Error("proxy changed")
			}
			if current.Attributes["priority"] != "39" {
				t.Error("priority changed")
			}
			raw, err := os.ReadFile(path)
			var saved map[string]any
			if err != nil || json.Unmarshal(raw, &saved) != nil || saved["disabled"] != disabled || saved["credential_uid"] != "stable-link" || saved["proxy_url"] != recoveryProxy || saved["refresh_token"] != "fake-refresh-new" || saved["priority"] != float64(39) || !bytes.Contains(raw, []byte("unchanged")) || bytes.Contains(raw, []byte("fake-code-")) {
				t.Fatal("file lost custom values, links, proxy or disabled state")
			}
			if files, err := filepath.Glob(filepath.Join(filepath.Dir(path), "*.json")); err != nil || len(files) != 1 {
				t.Fatal("recovery created a second credential")
			}
			for _, query := range []string{"", "?paged=true"} {
				list := recoveryRequest(t, "GET", "auth-files"+query, "", h.ListAuthFiles, 200)
				entry := list["files"].([]any)[0].(map[string]any)
				if entry["codex_reauthorize_supported"] != true || entry["renewal_state"] != "awaiting_first_renewal" || entry["recovery_stage"] != "loaded" || entry["requires_sign_in"] != false || entry["access_token_expires_at"] == nil || entry["adopted"] != true || entry["renewal_verified"] != false || entry["inference_verified"] != false {
					t.Fatal("invalid lifecycle in credential list")
				}
			}
		})
	}
}

type recoveryProbeExecutor struct {
	codexPlanRefreshTestExecutor
	run func(*coreauth.Auth, core.Request, core.Options) (core.Response, error)
}

func (e recoveryProbeExecutor) Execute(_ context.Context, a *coreauth.Auth, r core.Request, o core.Options) (core.Response, error) {
	return e.run(a, r, o)
}

func TestCodexRecoveryOptionalVerification(t *testing.T) {
	for _, mode := range []string{"ok", "empty", "incomplete", "failed", "unsupported", "media", "changed"} {
		t.Run(mode, func(t *testing.T) {
			h, m, _ := recoveryFixture(t, recoveryMetadata())
			const model = "fixture-mini"
			reg := registry.GetGlobalRegistry()
			reg.RegisterClient(recoveryName, "codex", []*registry.ModelInfo{{ID: "fixture-image"}, {ID: model}})
			t.Cleanup(func() { reg.UnregisterClient(recoveryName) })
			var calls atomic.Int32
			m.RegisterExecutor(recoveryProbeExecutor{run: func(a *coreauth.Auth, r core.Request, o core.Options) (core.Response, error) {
				calls.Add(1)
				if a.ID != recoveryName || a.Metadata["access_token"] != "fake-access-new" || r.Model != model || o.Headers.Get("X-Session-Id") == "" || o.AuthRequestSlot == nil || !bytes.Contains(r.Payload, []byte(modelProbeDefaultPrompt)) {
					t.Error("probe was not isolated")
				}
				switch mode {
				case "empty":
					return core.Response{Payload: []byte(`{"status":"completed","output":[]}`)}, nil
				case "incomplete":
					return core.Response{Payload: []byte(`{"status":"incomplete","output":[{"content":[{"type":"output_text","text":"OK"}]}]}`)}, nil
				case "failed":
					return core.Response{}, errors.New("fake-sensitive")
				case "changed":
					_, _, err := m.MutateRuntimeMetadataIfCurrent(context.Background(), a, func(next *coreauth.Auth) { next.Metadata["note"] = "newer" })
					if err != nil {
						t.Error(err)
					}
				}
				return core.Response{Payload: []byte(`{"status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"OK"}]}]}`)}, nil
			}})
			requested := model
			switch mode {
			case "ok":
				requested = ""
			case "unsupported":
				requested = "absent"
			case "media":
				requested = "fixture-image"
			}
			state := startRecovery(t, h, fmt.Sprintf(`{"name":%q,"verify":true,"verify_model":%q}`, recoveryName, requested), nil)
			submitRecovery(t, h, state, "new", 200)
			h.lifetime.workers.Wait()
			status := recoveryStatus(t, h, state)
			verified := mode == "ok"
			if status["status"] != "ok" || status["saved"] != true || status["adopted"] != true || status["renewal_verified"] != false || status["renewal_verified_at"] != nil || status["inference_verified"] != verified || (status["verification_status"] == "verified") != verified {
				t.Fatalf("wrong verification outcome: %v", status)
			}
			if mode == "unsupported" || mode == "media" {
				if calls.Load() != 0 || status["verification_status"] != "unavailable" {
					t.Fatal(status)
				}
			} else if calls.Load() != 1 {
				t.Fatal("expected a single pinned probe")
			}
			a, _ := m.GetByID(recoveryName)
			if a.InferenceVerifiedAt.IsZero() == verified || a.Metadata["access_token"] != "fake-access-new" {
				t.Fatal("validation did not respect installed generation")
			}
		})
	}
}

func TestCodexRecoveryConcurrentCallbacks(t *testing.T) {
	h, m, _ := recoveryFixture(t, recoveryMetadata())
	var exchanges atomic.Int32
	barrier := make(chan struct{})
	entered := make(chan struct{}, 2)
	exchange := func(ctx context.Context, code string, _ *codex.PKCECodes) (*codex.CodexAuthBundle, error) {
		exchanges.Add(1)
		entered <- struct{}{}
		select {
		case <-barrier:
			return recoveryBundle(code), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	first := startRecovery(t, h, `{"name":"fixture-recovery.json"}`, exchange)
	second := startRecovery(t, h, `{"name":"fixture-recovery.json"}`, exchange)
	var wg sync.WaitGroup
	var accepted atomic.Int32
	for i := 0; i < 12; i++ {
		wg.Go(func() {
			err := h.oauth.submitCallback("codex", first, "first", "")
			if err == nil {
				accepted.Add(1)
			} else if !errors.Is(err, errOAuthSessionNotPending) {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if accepted.Load() != 1 {
		t.Fatal("duplicate callback accepted")
	}
	submitRecovery(t, h, second, "second", 200)
	for range 2 {
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			t.Fatal("missing exchange")
		}
	}
	close(barrier)
	h.lifetime.workers.Wait()
	a, b := recoveryStatus(t, h, first), recoveryStatus(t, h, second)
	if a["status"] != "ok" {
		a, b = b, a
	}
	if exchanges.Load() != 2 || a["saved"] != true || b["saved"] != false || b["code"] != "credential_changed" {
		t.Fatalf("concurrent outcomes: %v %v", a, b)
	}
	if len(m.List()) != 1 {
		t.Fatal("duplicate account")
	}
}

func TestCodexRecoveryIdentityScope(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(map[string]any, *codex.CodexTokenStorage)
		match  bool
	}{
		{"same", func(map[string]any, *codex.CodexTokenStorage) {}, true},
		{"workspace", func(_ map[string]any, s *codex.CodexTokenStorage) {
			s.AccountID = "w2"
			s.IDToken = recoveryJWT("w2", "u1", "s1", s.Email, true)
		}, false},
		{"different-user-same-email", func(_ map[string]any, s *codex.CodexTokenStorage) {
			s.IDToken = recoveryJWT("w1", "u2", "s1", s.Email, true)
		}, false},
		{"different-subject", func(_ map[string]any, s *codex.CodexTokenStorage) {
			s.IDToken = recoveryJWT("w1", "u1", "s2", s.Email, true)
		}, false},
		{"no-downgrade", func(_ map[string]any, s *codex.CodexTokenStorage) {
			s.IDToken = recoveryJWT("w1", "", "", s.Email, true)
		}, false},
		{"conflicting-access", func(_ map[string]any, s *codex.CodexTokenStorage) {
			s.AccessToken = recoveryJWT("w1", "u2", "s1", s.Email, true)
		}, false},
		{"conflicting-id", func(_ map[string]any, s *codex.CodexTokenStorage) { s.AccountID = "w2" }, false},
		{"conflicting-local", func(m map[string]any, _ *codex.CodexTokenStorage) { m["user_id"] = "u2" }, false},
		{"strong-matches-new-email", func(_ map[string]any, s *codex.CodexTokenStorage) {
			s.Email = "updated@example.test"
			s.IDToken = recoveryJWT("w1", "u1", "s1", s.Email, true)
		}, true},
		{"legacy-verified-email", func(m map[string]any, _ *codex.CodexTokenStorage) {
			delete(m, "id_token")
			m["email"] = "DEMO@example.test"
		}, true},
		{"legacy-unverified-email", func(m map[string]any, s *codex.CodexTokenStorage) {
			delete(m, "id_token")
			s.IDToken = recoveryJWT("w1", "u1", "s1", s.Email, false)
		}, false},
		{"only-workspace", func(m map[string]any, _ *codex.CodexTokenStorage) { delete(m, "id_token"); delete(m, "email") }, false},
		{"only-subject", func(m map[string]any, _ *codex.CodexTokenStorage) {
			delete(m, "account_id")
			m["id_token"] = recoveryJWT("", "u1", "s1", "demo@example.test", true)
		}, false},
		{"unchanged-grant", func(_ map[string]any, s *codex.CodexTokenStorage) { s.RefreshToken = "fake-refresh-old" }, false},
		{"missing-token", func(_ map[string]any, s *codex.CodexTokenStorage) { s.AccessToken = "" }, false},
		{"expired", func(_ map[string]any, s *codex.CodexTokenStorage) { s.Expire = "2001-01-01T00:00:00Z" }, false},
		{"invalid-jwt", func(_ map[string]any, s *codex.CodexTokenStorage) { s.IDToken = "invalid" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			metadata := recoveryMetadata()
			token := (&codex.CodexAuth{}).CreateTokenStorage(recoveryBundle("new"))
			tc.mutate(metadata, token)
			a := &coreauth.Auth{Provider: "codex", Metadata: metadata, Attributes: map[string]string{"priority": "39"}}
			_, matched := codexReauthorizedAuth(a, token, time.Now())
			if matched != tc.match {
				t.Fatalf("matched=%t", matched)
			}
			if a.Metadata["access_token"] != "fake-access-old" {
				t.Fatal("mutated original")
			}
		})
	}
}

func TestCodexRecoveryRejectsUnsafeRequestsAndTargets(t *testing.T) {
	h, m, _ := recoveryFixture(t, recoveryMetadata())
	for _, body := range []string{
		`{}`, `{"name":"bad","name":"fixture-recovery.json"}`, `{"name":"fixture-recovery.json","verify":false,"verify":true}`,
		`{"name":"../fixture-recovery.json"}`, `{"name":"a/../fixture-recovery.json"}`, `{"name":"/fixture-recovery.json"}`,
		`{"name":"fixture-recovery.json","auth_index":"foo"}`, `{"name":"fixture-recovery.json","verify":"true"}`,
		`{"name":"fixture-recovery.json","proxy_url":"http://example.test"}`, `{"name":"fixture-recovery.json"}{}`,
		`{"name":"fixture-recovery.json","verify_model":"bad\nheader"}`, `{"name":"fixture-recovery.json","verify_model":"` + strings.Repeat("m", 8192) + `"}`,
	} {
		recoveryRequest(t, "POST", "auth-files/codex/reauthorize", body, h.ReauthorizeCodexCredential, 400)
	}
	recoveryRequest(t, "POST", "auth-files/codex/reauthorize", `{"auth_index":"missing"}`, h.ReauthorizeCodexCredential, 404)
	original, _ := m.GetByID(recoveryName)
	for _, change := range []func(*coreauth.Auth){
		func(a *coreauth.Auth) { a.Attributes["api_key"] = "fake-sensitive" },
		func(a *coreauth.Auth) { a.Metadata["api_key"] = "fake-sensitive" },
		func(a *coreauth.Auth) { a.Metadata["auth_kind"] = "api_key" },
		func(a *coreauth.Auth) { a.Attributes["runtime_only"] = "true" },
		func(a *coreauth.Auth) { a.Attributes["config_id"] = "config-fixture" },
		func(a *coreauth.Auth) { a.Metadata["auth_mode"] = "agentIdentity" },
		func(a *coreauth.Auth) { a.Provider = "claude" },
		func(a *coreauth.Auth) { a.Attributes["path"] = filepath.Join(t.TempDir(), recoveryName) },
		func(a *coreauth.Auth) { delete(a.Attributes, coreauth.SourceHashAttributeKey) },
	} {
		a := original.Clone()
		change(a)
		if _, failure := h.codexRecoveryTarget(m, a); failure == nil {
			t.Fatal("accepted unsupported target")
		}
	}
	m.SetStore(nil)
	recoveryRequest(t, "POST", "auth-files/codex/reauthorize", `{"name":"fixture-recovery.json"}`, h.ReauthorizeCodexCredential, 400)
}

func TestCodexRecoveryRejectsStaleFileOrRuntime(t *testing.T) {
	for _, mode := range []string{"changed", "replaced-identical", "deleted", "symlink", "new-installation", "store-changed", "manager-changed", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			h, m, path := recoveryFixture(t, recoveryMetadata())
			state := startRecovery(t, h, `{"name":"fixture-recovery.json"}`, func(context.Context, string, *codex.PKCECodes) (*codex.CodexAuthBundle, error) {
				t.Error("exchanged code after target changed")
				return nil, errors.New("unexpected")
			})
			auth, _ := m.GetByID(recoveryName)
			original, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "changed":
				err = os.WriteFile(path, []byte(`{"type":"codex","note":"newer"}`), 0600)
			case "replaced-identical", "symlink":
				backup := path + ".fixture"
				if err = os.Rename(path, backup); err != nil {
					t.Fatal(err)
				}
				if mode == "symlink" {
					err = os.Symlink(backup, path)
				} else {
					err = os.WriteFile(path, original, 0600)
				}
			case "deleted":
				err = os.Remove(path)
			case "new-installation":
				_, err = m.Update(coreauth.WithSkipPersist(t.Context()), auth)
			case "store-changed":
				m.SetStore(h.tokenStore)
			case "manager-changed":
				h.SetAuthManager(coreauth.NewManager(nil, nil, nil))
			case "disabled":
				auth.Disabled = true
				auth.Status = coreauth.StatusDisabled
				_, err = m.Update(t.Context(), auth)
			}
			if err != nil {
				t.Fatal(err)
			}
			before, _ := os.ReadFile(path)
			submitRecovery(t, h, state, "new", 200)
			h.lifetime.workers.Wait()
			result := recoveryStatus(t, h, state)
			if result["saved"] != false || result["code"] != "credential_changed" {
				t.Fatal(result)
			}
			after, _ := os.ReadFile(path)
			if !bytes.Equal(before, after) {
				t.Fatal("stale callback wrote file")
			}
			current, _ := m.GetByID(recoveryName)
			if current.Metadata["access_token"] != "fake-access-old" || mode == "disabled" && !current.Disabled {
				t.Fatal("stale callback changed runtime")
			}
		})
	}
}

func TestCodexRecoveryCancellationAndFailures(t *testing.T) {
	for _, mode := range []string{"pending", "exchange", "denied", "exchange-error", "mismatch", "expired", "ambiguous"} {
		t.Run(mode, func(t *testing.T) {
			h, m, path := recoveryFixture(t, recoveryMetadata())
			before, _ := os.ReadFile(path)
			started := make(chan struct{})
			state := startRecovery(t, h, `{"name":"fixture-recovery.json"}`, func(ctx context.Context, _ string, _ *codex.PKCECodes) (*codex.CodexAuthBundle, error) {
				close(started)
				switch mode {
				case "exchange":
					<-ctx.Done()
					return recoveryBundle("new"), nil
				case "exchange-error":
					return nil, errors.New("fake-sensitive https://example.test?code=fake-code-bad")
				case "mismatch":
					b := recoveryBundle("new")
					b.TokenData.IDToken = recoveryJWT("w1", "other", "s1", b.TokenData.Email, true)
					return b, nil
				}
				t.Error("unexpected token exchange")
				return nil, errors.New("unexpected")
			})
			switch mode {
			case "exchange", "exchange-error", "mismatch":
				submitRecovery(t, h, state, "new", 200)
				select {
				case <-started:
				case <-time.After(2 * time.Second):
					t.Fatal("exchange did not start")
				}
			case "denied":
				body := fmt.Sprintf(`{"provider":"codex","state":%q,"error":"fake-sensitive"}`, state)
				recoveryRequest(t, "POST", "oauth-callback", body, h.PostOAuthCallback, 200)
			case "ambiguous":
				body := fmt.Sprintf(`{"provider":"codex","state":%q,"redirect_url":"http://localhost/callback?state=other&code=fake-code-bad"}`, state)
				recoveryRequest(t, "POST", "oauth-callback", body, h.PostOAuthCallback, 400)
			case "expired":
				h.oauth.Complete(state)
			}
			if mode == "pending" || mode == "exchange" || mode == "ambiguous" {
				cancelled := recoveryRequest(t, "DELETE", "oauth-session?state="+state, "", h.CancelAuthSession, 200)
				if cancelled["cancelled"] != true {
					t.Fatal("cancel lost race before save")
				}
				submitRecovery(t, h, state, "late", 409)
			}
			h.lifetime.workers.Wait()
			status := recoveryStatus(t, h, state)
			if status["status"] != "error" || status["saved"] == true || mode == "mismatch" && status["code"] != "credential_identity_mismatch" || mode == "expired" && status["code"] != "oauth_session_expired" {
				t.Fatal(status)
			}
			after, err := os.ReadFile(path)
			a, _ := m.GetByID(recoveryName)
			if err != nil || !bytes.Equal(before, after) || a.Metadata["access_token"] != "fake-access-old" {
				t.Fatal("failed flow changed credential")
			}
			if files, _ := filepath.Glob(filepath.Join(h.settings.draft.AuthDir, "*.oauth")); len(files) > 0 {
				t.Fatal("callback written to disk")
			}
		})
	}
}

func TestCodexRecoverySharedForwarder(t *testing.T) {
	const target = "http://127.0.0.1:55567/codex/callback"
	var owner, peer callbackForwarders
	first, err := owner.acquire(0, "codex", target)
	if err != nil {
		t.Fatal(err)
	}
	defer first.close()
	second, err := owner.acquire(0, "codex", target)
	if err != nil {
		t.Fatal(err)
	}
	other, err := peer.acquire(0, "codex", target)
	if err != nil {
		t.Fatal(err)
	}
	defer other.close()
	if other.callbackForwarder == first.callbackForwarder {
		t.Fatal("shared listener across owners")
	}
	if first.callbackForwarder != second.callbackForwarder {
		t.Fatal("sibling listener stolen")
	}
	if _, err := owner.acquire(0, "codex", target+"/other"); err == nil {
		t.Fatal("redirect changed mid-login")
	}
	second.close()
	second.close()
	select {
	case <-first.done:
		t.Fatal("listener stopped while still in use")
	default:
	}
	first.close()
	select {
	case <-first.done:
	case <-time.After(time.Second):
		t.Fatal("listener still live")
	}
}

func TestCodexRecoveryConditionalSaveRace(t *testing.T) {
	h, m, path := recoveryFixture(t, recoveryMetadata())
	state := startRecovery(t, h, `{"name":"fixture-recovery.json"}`, nil)
	// Pause the file store after session validation and before its atomic save.
	release := sync.OnceFunc(authfileguard.Lock(path))
	defer release()
	submitRecovery(t, h, state, "new", 200)
	deadline := time.Now().Add(3 * time.Second)
	for {
		session, _ := h.oauth.Get(state)
		if session.Phase == oauthSessionPhaseSaving {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("save did not reach the conditional write")
		}
		time.Sleep(time.Millisecond)
	}
	if h.oauth.Cancel(state) {
		t.Fatal("cancel reported success after commit began")
	}
	newer := []byte(`{"type":"codex","refresh_token":"fake-refresh-external","note":"new generation"}`)
	if err := os.WriteFile(path, newer, 0600); err != nil {
		t.Fatal(err)
	}
	release()
	h.lifetime.workers.Wait()
	status := recoveryStatus(t, h, state)
	after, err := os.ReadFile(path)
	current, _ := m.GetByID(recoveryName)
	if err != nil || !bytes.Equal(after, newer) || current.Metadata["access_token"] != "fake-access-old" || status["saved"] != false || status["code"] != "credential_changed" {
		t.Fatalf("unprotected conditional save: %v", status)
	}
}

func TestCodexRecoveryRefreshDiagnosticsAndNewGrant(t *testing.T) {
	for _, tc := range []struct {
		name         string
		cause        error
		state, stage string
	}{
		{"outcome", &codex.RefreshOutcomeUnknownError{Stage: "pending"}, "refresh_outcome_unknown", "pending"},
		{"rejected", &codex.RefreshRejectedError{Code: "invalid_grant"}, "expired_sign_in_required", "response-status"},
		{"retry", &coreauth.Error{HTTPStatus: 503, Message: "fake-sensitive https://example.test?code=fake-code-bad", Diagnostic: &coreauth.ErrorDiagnostic{ResponseBody: "fake-sensitive"}}, "retry_scheduled", "refresh"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, m, _ := recoveryFixture(t, recoveryMetadata())
			m.RegisterExecutor(codexPlanRefreshTestExecutor{refreshFn: func(*coreauth.Auth) (*coreauth.Auth, error) { return nil, tc.cause }})
			auth, _ := m.GetByID(recoveryName)
			if err := m.ForceRefreshOAuth(t.Context(), auth); err == nil {
				t.Fatal("expected failed refresh")
			}
			list := recoveryRequest(t, "GET", "auth-files?paged=true", "", h.ListAuthFiles, 200)
			row := list["files"].([]any)[0].(map[string]any)
			failure, ok := row["refresh_error"].(map[string]any)
			if !ok || row["renewal_state"] != tc.state || failure["stage"] != tc.stage || failure["message"] == nil || failure["code"] == nil || failure["http_status"] == nil {
				t.Fatal("incomplete refresh diagnostic")
			}
			if tc.name == "retry" {
				if row["requires_sign_in"] != false || row["next_refresh_after"] == nil || failure["http_status"] != float64(503) {
					t.Fatal("incorrect retry")
				}
			} else if row["requires_sign_in"] != true || row["next_action"] != "sign_in" || row["next_refresh_after"] != nil {
				t.Fatal("missing sign-in requirement")
			}
			state := startRecovery(t, h, `{"name":"fixture-recovery.json"}`, nil)
			submitRecovery(t, h, state, "fresh", 200)
			h.lifetime.workers.Wait()
			current, _ := m.GetByID(auth.ID)
			status := current.CodexLifecycleAt(time.Now())
			if status.RequiresSignIn || status.RefreshError != nil || !current.NextRefreshAfter.IsZero() || status.RenewalState != "awaiting_first_renewal" || !current.LifecycleRefreshable() {
				t.Fatal("previous grant leaked into fresh login")
			}
			// The new login expires inside the lead window. Its next
			// proactive check is independent of the cleared retry gate.
			want := current.LastRefreshedAt.Add(status.AccessTokenExpiresAt.Sub(current.LastRefreshedAt) / 2)
			if !status.NextRefreshAfter.Equal(want) {
				t.Fatalf("fresh schedule %v, want %v", status.NextRefreshAfter, want)
			}
		})
	}
}

func TestCodexRecoveryPollSeparatesSaveFromProbe(t *testing.T) {
	h, m, _ := recoveryFixture(t, recoveryMetadata())
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(recoveryName, "codex", []*registry.ModelInfo{{ID: "fixture-mini"}})
	t.Cleanup(func() { reg.UnregisterClient(recoveryName) })
	entered, release := make(chan struct{}), make(chan struct{})
	finish := sync.OnceFunc(func() { close(release) })
	defer finish()
	m.RegisterExecutor(recoveryProbeExecutor{run: func(_ *coreauth.Auth, _ core.Request, _ core.Options) (core.Response, error) {
		close(entered)
		<-release
		return core.Response{}, errors.New("fake-sensitive")
	}})
	state := startRecovery(t, h, `{"name":"fixture-recovery.json","verify":true}`, nil)
	submitRecovery(t, h, state, "new", 200)
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("probe did not start")
	}
	status := recoveryStatus(t, h, state)
	if status["saved"] != true || status["adopted"] != true || status["status"] != "wait" || status["verification_status"] != "verifying" || status["inference_verified"] != false || h.oauth.Cancel(state) {
		t.Fatal(status)
	}
	finish()
	h.lifetime.workers.Wait()
	result := recoveryStatus(t, h, state)
	if result["status"] != "ok" || result["saved"] != true || result["verification_status"] != "failed" || result["inference_verified"] != false {
		t.Fatal(result)
	}
}

func TestCodexRecoveryDiskOnlyAndLegacyRedaction(t *testing.T) {
	h, m, _ := recoveryFixture(t, recoveryMetadata())
	a, _ := m.GetByID(recoveryName)
	a.LastError = &coreauth.Error{HTTPStatus: 401, Message: "fake-access-old oauth_code=fake-code-x", Diagnostic: &coreauth.ErrorDiagnostic{ResponseBody: "fake-sensitive"}}
	a.StatusMessage = "https://example.test/callback?state=fake-state-secret&code=fake-code-x"
	row := h.credentialView().buildAuthFileEntry(a)
	raw, err := json.Marshal(row)
	if err != nil {
		t.Fatal(err)
	}
	assertRecoverySafe(t, string(raw))
	if row["requires_sign_in"] != false || row["renewal_verified"] != false {
		t.Fatal("inferred a renewal from a generic 401")
	}
	h.SetAuthManager(nil)
	list := recoveryRequest(t, "GET", "auth-files", "", h.ListAuthFiles, 200)
	disk := list["files"].([]any)[0].(map[string]any)
	if disk["adopted"] != false || disk["codex_reauthorize_supported"] != false || disk["inference_verified"] != false || disk["renewal_verified"] != false || disk["recovery_stage"] == "loaded" {
		t.Fatal("disk file reported as adopted")
	}
}

func TestCodexRecoveryRenewalTimestampOnlyAfterInstallation(t *testing.T) {
	meta := recoveryMetadata()
	meta["renewal_verified_at"] = "2001-02-03T04:05:06Z"
	meta["renewal_verified"] = true
	h, manager, _ := recoveryFixture(t, meta)
	current, _ := manager.GetByID(recoveryName)
	if row := h.credentialView().buildAuthFileEntry(current); row["renewal_verified_at"] != nil || row["renewal_verified"] != false {
		t.Fatal("disk metadata was reported as runtime evidence")
	}
	manager.RegisterExecutor(codexPlanRefreshTestExecutor{refreshFn: func(a *coreauth.Auth) (*coreauth.Auth, error) {
		a.Metadata["access_token"] = "fake-access-rotated"
		a.Metadata["refresh_token"] = "fake-refresh-rotated"
		a.Metadata["expired"] = time.Now().Add(time.Hour).Format(time.RFC3339)
		return a, nil
	}})
	start := time.Now().UTC()
	if err := manager.ForceRefreshOAuth(t.Context(), current); err != nil {
		t.Fatal(err)
	}
	finish := time.Now().UTC()
	current, _ = manager.GetByID(recoveryName)
	expected := current.CodexLifecycleAt(finish).RenewalVerifiedAt
	for _, query := range []string{"", "?paged=true"} {
		list := recoveryRequest(t, "GET", "auth-files"+query, "", h.ListAuthFiles, 200)
		row := list["files"].([]any)[0].(map[string]any)
		text, _ := row["renewal_verified_at"].(string)
		stamp, err := time.Parse(time.RFC3339Nano, text)
		if err != nil || !stamp.Equal(expected) || stamp.Before(start) || stamp.After(finish) || row["renewal_verified"] != true || row["inference_verified"] != false {
			t.Fatalf("invalid renewal time: %v %v", stamp, err)
		}
	}
	state := startRecovery(t, h, `{"name":"fixture-recovery.json"}`, nil)
	submitRecovery(t, h, state, "relogin", 200)
	h.lifetime.workers.Wait()
	result := recoveryStatus(t, h, state)
	if result["status"] != "ok" || result["renewal_verified_at"] != nil || result["renewal_verified"] != false {
		t.Fatal("OAuth login inherited a prior rotation", result)
	}
}

func startOrdinaryCodexLogin(t *testing.T, h *Handler, suffix string) string {
	t.Helper()
	start := recoveryRequest(t, "GET", "codex-auth-url", "", func(c *gin.Context) {
		h.startCodexOAuth(c, nil, "", func(context.Context, string, *codex.PKCECodes) (*codex.CodexAuthBundle, error) {
			return recoveryBundle(suffix), nil
		})
	}, 200)
	state, _ := start["state"].(string)
	if state == "" || isCodexRecoveryState(state) {
		t.Fatal("missing ordinary OAuth state")
	}
	t.Cleanup(func() { h.oauth.Cancel(state); h.oauth.Complete(state) })
	return state
}

func TestCodexRecoveryLateOrdinaryLoginCannotReplaceTarget(t *testing.T) {
	h, manager, path := recoveryFixture(t, recoveryMetadata())
	name := codex.CredentialFileName("demo@example.test", "pro", fmt.Sprintf("%x", sha256.Sum256([]byte("w1")))[:8], true)
	target := filepath.Join(filepath.Dir(path), name)
	if err := os.Rename(path, target); err != nil {
		t.Fatal(err)
	}
	if err := manager.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	older := startOrdinaryCodexLogin(t, h, "ordinary")
	state := startRecovery(t, h, fmt.Sprintf(`{"name":%q}`, name), nil)
	submitRecovery(t, h, state, "targeted", 200)
	for deadline := time.Now().Add(3 * time.Second); recoveryStatus(t, h, state)["status"] == "wait"; {
		if time.Now().After(deadline) {
			t.Fatal("targeted login did not finish")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if result := recoveryStatus(t, h, state); result["status"] != "ok" || result["saved"] != true {
		t.Fatal(result)
	}
	before, err := os.ReadFile(target)
	if err != nil {
		t.Fatal(err)
	}
	submitRecovery(t, h, older, "late", 200)
	h.lifetime.workers.Wait()
	if result := recoveryStatus(t, h, older); result["status"] != "error" || result["code"] != "credential_already_exists" || result["retryable"] != false {
		t.Fatal("missing targeted reauthorization guidance", result)
	}
	after, err := os.ReadFile(target)
	current, ok := manager.GetByID(name)
	if err != nil || !bytes.Equal(before, after) || !ok || current.Metadata["access_token"] != "fake-access-targeted" || current.Metadata["credential_uid"] != "stable-link" {
		t.Fatal("late ordinary login replaced a newer targeted rotation")
	}
}

func TestCodexRecoveryOrdinaryLoginCreatesExactlyOnce(t *testing.T) {
	h, manager, path := recoveryFixture(t, recoveryMetadata())
	left := startOrdinaryCodexLogin(t, h, "left")
	right := startOrdinaryCodexLogin(t, h, "right")
	submitRecovery(t, h, left, "first", 200)
	submitRecovery(t, h, right, "second", 200)
	h.lifetime.workers.Wait()
	var success, conflict int
	for _, state := range []string{left, right} {
		switch result := recoveryStatus(t, h, state); {
		case result["status"] == "ok":
			success++
		case result["code"] == "credential_already_exists":
			conflict++
		default:
			t.Fatal(result)
		}
	}
	names, err := filepath.Glob(filepath.Join(filepath.Dir(path), "codex-*.json"))
	if success != 1 || conflict != 1 || err != nil || len(names) != 1 {
		t.Fatal("unexpected creation outcomes", success, conflict, err, len(names))
	}
	current, ok := manager.GetByID(filepath.Base(names[0]))
	raw, err := os.ReadFile(names[0])
	var stored map[string]any
	if !ok || err != nil || json.Unmarshal(raw, &stored) != nil || stored["access_token"] == nil || stored["access_token"] != current.Metadata["access_token"] || !coreauth.IsCodexOAuthCredential(current) {
		t.Fatal("new credential was not consistently installed")
	}
}

func TestCodexRecoveryOrdinaryLoginRejectsStoreChangeAndDiskOnlyConflict(t *testing.T) {
	for _, mode := range []string{"store-swap", "disk-only"} {
		t.Run(mode, func(t *testing.T) {
			h, manager, path := recoveryFixture(t, recoveryMetadata())
			state := startOrdinaryCodexLogin(t, h, "new")
			name := codex.CredentialFileName("demo@example.test", "pro", fmt.Sprintf("%x", sha256.Sum256([]byte("w1")))[:8], true)
			target := filepath.Join(filepath.Dir(path), name)
			expectedCode := "credential_already_exists"
			if mode == "store-swap" {
				expectedCode = "credential_changed"
				manager.SetStore(h.tokenStore)
			} else if err := os.WriteFile(target, []byte("{}"), 0600); err != nil {
				t.Fatal(err)
			}
			submitRecovery(t, h, state, "new", 200)
			h.lifetime.workers.Wait()
			if result := recoveryStatus(t, h, state); result["code"] != expectedCode {
				t.Fatal(result)
			}
			raw, err := os.ReadFile(target)
			if mode == "store-swap" && !errors.Is(err, os.ErrNotExist) || mode == "disk-only" && string(raw) != "{}" {
				t.Fatal("credential persisted despite conflict")
			}
		})
	}
}

type codexRecoveryRefreshExecutor struct {
	codexPlanRefreshTestExecutor
	refresh func(context.Context, *coreauth.Auth) (*coreauth.Auth, error)
}

func (e codexRecoveryRefreshExecutor) Refresh(ctx context.Context, a *coreauth.Auth) (*coreauth.Auth, error) {
	return e.refresh(ctx, a)
}

func TestCodexRecoveryConversionBindsStoreAndBlocksLostResponse(t *testing.T) {
	for _, mode := range []string{"oauth", "agentIdentity"} {
		t.Run(mode, func(t *testing.T) {
			meta := recoveryMetadata()
			meta["auth_mode"] = mode
			h, manager, path := recoveryFixture(t, meta)
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			current, _ := manager.GetByID(recoveryName)
			var calls atomic.Int32
			manager.RegisterExecutor(codexRecoveryRefreshExecutor{refresh: func(ctx context.Context, _ *coreauth.Auth) (*coreauth.Auth, error) {
				calls.Add(1)
				if store, ok := codex.RefreshStoreBinding(ctx); !ok || store != h.tokenStore {
					t.Error("conversion missed manager's authoritative store")
				}
				return nil, &codex.RefreshOutcomeUnknownError{Stage: "transport"}
			}})
			if _, err = h.identityConversion().refreshCodexAgentIdentitySource(t.Context(), current); !codex.RefreshOutcomeUnknown(err) {
				t.Fatal(err)
			}
			latest, _ := manager.GetByID(current.ID)
			if mode == "oauth" {
				s := latest.CodexLifecycleAt(time.Now())
				if s.RenewalState != codex.RefreshOutcomeUnknownCode || !s.RequiresSignIn || s.RefreshError == nil || s.RefreshError.Stage != "transport" || !s.RenewalVerifiedAt.IsZero() {
					t.Fatal(s)
				}
			}
			if _, err = h.identityConversion().refreshCodexAgentIdentitySource(t.Context(), latest); err == nil || calls.Load() != 1 {
				t.Fatal("replayed after lost response")
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatal("conversion changed the file after failure")
			}
		})
	}
}

func TestCodexRecoveryConversionRejectsReplacementDuringExchange(t *testing.T) {
	h, manager, path := recoveryFixture(t, recoveryMetadata())
	current, _ := manager.GetByID(recoveryName)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	manager.RegisterExecutor(codexRecoveryRefreshExecutor{refresh: func(ctx context.Context, a *coreauth.Auth) (*coreauth.Auth, error) {
		close(entered)
		<-release
		a.Metadata["access_token"] = "fake-access-stale"
		a.Metadata["expired"] = time.Now().Add(time.Hour).Format(time.RFC3339)
		return a, nil
	}})
	done := make(chan error, 1)
	go func() {
		_, errRefresh := h.identityConversion().refreshCodexAgentIdentitySource(t.Context(), current)
		done <- errRefresh
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("conversion refresh did not start")
	}
	manager.SetStore(h.tokenStore)
	close(release)
	if errRefresh := <-done; !errors.Is(errRefresh, errAgentIdentitySourceChanged) {
		t.Fatal("stale store was accepted", errRefresh)
	}
	latest, _ := manager.GetByID(current.ID)
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) || latest.Metadata["access_token"] != "fake-access-old" || !latest.CodexLifecycleAt(time.Now()).RenewalVerifiedAt.IsZero() {
		t.Fatal("stale store modified current credential")
	}
}

func TestCodexRecoveryRefreshIdentityContinuity(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*codex.CodexTokenData)
		allow  bool
	}{
		{"rotated", func(*codex.CodexTokenData) {}, true},
		{"opaque-no-id", func(data *codex.CodexTokenData) { data.IDToken = ""; data.AccountID = ""; data.Email = "" }, true},
		{"same-user-new-email", func(data *codex.CodexTokenData) {
			data.Email = "changed@example.test"
			data.IDToken = recoveryJWT("w1", "u1", "s1", data.Email, true)
		}, true},
		{"different-member", func(data *codex.CodexTokenData) { data.IDToken = recoveryJWT("w1", "u2", "s1", data.Email, true) }, false},
		{"different-subject", func(data *codex.CodexTokenData) { data.IDToken = recoveryJWT("w1", "u1", "s2", data.Email, true) }, false},
		{"conflicting-access", func(data *codex.CodexTokenData) { data.AccessToken = recoveryJWT("w1", "u2", "s2", data.Email, true) }, false},
		{"both-new-member", func(data *codex.CodexTokenData) {
			data.IDToken = recoveryJWT("w1", "u2", "s2", data.Email, true)
			data.AccessToken = data.IDToken
		}, false},
		{"rotated-to-another-workspace", func(data *codex.CodexTokenData) {
			data.AccountID = "w2"
			data.IDToken = recoveryJWT("w2", "u1", "s1", data.Email, true)
		}, false},
		{"inconsistent-id", func(data *codex.CodexTokenData) { data.IDToken = recoveryJWT("w2", "u1", "s1", data.Email, true) }, false},
		{"malformed-jwt", func(data *codex.CodexTokenData) { data.AccessToken = "x.!.sig" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := &coreauth.Auth{ID: recoveryName, Provider: "codex", Metadata: recoveryMetadata()}
			token := recoveryBundle("fresh").TokenData
			tc.mutate(&token)
			rotated, err := coreauth.ApplyCodexRefresh(a, &token)
			if tc.allow && (err != nil || rotated == nil) || !tc.allow && (rotated != nil || !codex.RefreshOutcomeUnknown(err) || codex.RefreshFailureStage(err) != "identity") {
				t.Fatal("invalid identity outcome", err)
			}
			if a.Metadata["access_token"] != "fake-access-old" {
				t.Fatal("mutated original credential")
			}
		})
	}
}
