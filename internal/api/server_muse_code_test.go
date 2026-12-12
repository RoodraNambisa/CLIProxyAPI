package api

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/client/musecode"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

func TestMetaMuseCodeRoutes(t *testing.T) {
	const sample = "{\"q\":\"example\"}"
	var calls atomic.Int32
	var limitedUpstream atomic.Bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		raw, err := io.ReadAll(r.Body)
		if err != nil || r.Header.Get("Authorization") != "Bearer mock-meta-key" || r.Header.Get("Cookie") != "" ||
			r.Header.Get("X-Api-Key") != "" || r.Header.Get("X-Unrelated") != "" ||
			r.Header.Get("X-Tbh-Session-Id") != "session" || r.Header.Get("If-None-Match") != "tag" {
			t.Error("incorrect upstream identity or forwarded headers")
		}
		if r.URL.RawQuery != "limit=3" || r.Method != musecode.Method(r.URL.Path) || (r.Method == http.MethodPost && string(raw) != sample) {
			t.Errorf("unexpected upstream %s %s or payload", r.Method, r.URL.Path)
		}
		w.Header().Set("Set-Cookie", "upstream")
		w.Header().Set("X-Other", "filtered")
		w.Header().Set("Etag", "result")
		w.Header().Set("Content-Type", "application/json")
		if limitedUpstream.Load() {
			w.Header().Set("Retry-After", "17")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, "{\"error\":{\"message\":\"try later\"}}")
			return
		}
		switch r.URL.Path {
		case "/muse-code/search":
			w.WriteHeader(http.StatusCreated)
		case "/muse-code/browser_open":
			w.WriteHeader(http.StatusBadRequest)
		case "/muse-code/config":
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		_, _ = io.WriteString(w, sample)
	}))
	defer upstream.Close()

	s := newTestServerWithConfig(t, func(cfg *config.Config) {
		cfg.APIKeys = []string{"test-key", "limited"}
		cfg.APIKeyGroups = []config.APIKeyGroup{{APIKey: "limited", Providers: []string{"devin"}}}
	})
	manager := s.handlers.AuthManager
	manager.RegisterExecutor(executor.NewMetaExecutor(s.cfg))
	a, err := manager.Register(t.Context(), &auth.Auth{
		ID: "meta-fixture", Provider: "meta", Status: auth.StatusActive, ProxyURL: "direct",
		Attributes: map[string]string{"api_key": "mock-meta-key", "base_url": upstream.URL + "/v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, errExcluded := manager.Register(t.Context(), &auth.Auth{
		ID: "meta-hidden-fixture", Provider: "meta", Status: auth.StatusActive, ProxyURL: "direct",
		Attributes: map[string]string{"priority": "100", "api_key": "not-eligible", "base_url": upstream.URL + "/v1"}})
	if errExcluded != nil {
		t.Fatal(errExcluded)
	}
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(a.ID, "meta", []*registry.ModelInfo{
		{ID: "meta-alias", UpstreamID: "muse-wonder-1.0", OwnedBy: "meta", Type: "meta", MaxContextLength: 45678},
		{ID: "shared", Type: "meta", OwnedBy: "meta", MaxContextLength: 32000},
	})
	defer reg.UnregisterClient(a.ID)
	reg.RegisterClient("devin-fixture", "devin", []*registry.ModelInfo{
		{ID: "devin/demo", OwnedBy: "devin", Type: "devin"},
		{ID: "shared", Type: "devin", OwnedBy: "devin", MaxContextLength: 64000},
	})
	defer reg.UnregisterClient("devin-fixture")
	manager.RefreshSchedulerEntry(a.ID)
	perform := func(method, path, key, payload string, want int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(payload))
		if key != "" {
			r.Header.Set("Authorization", "Bearer "+key)
		}
		r.Header.Set("X-Tbh-Session-Id", "session")
		r.Header.Set("Cookie", "private")
		r.Header.Set("X-Unrelated", "not for forwarding")
		r.Header.Set("If-None-Match", "tag")
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		s.engine.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s %s: status %d, want %d: %.240s", method, path, w.Code, want, w.Body.String())
		}
		return w
	}
	perform("GET", "/muse-code/models", "", "", 401)
	perform("GET", "/muse-code/config", "", "", 401)
	perform("GET", "/muse-code/config", "limited", "", 403)
	perform("GET", "/muse-code/unlisted", "test-key", "", 404)
	perform("POST", "/muse-code/config", "test-key", "", 404)
	all := perform("GET", "/muse-code/models", "test-key", "", 200)
	entries := gjson.GetBytes(all.Body.Bytes(), "data")
	if !strings.Contains(all.Body.String(), "devin/demo") || entries.Get("#(id==\"meta-alias\").metadata.muse-code.limit.context").Int() != 45678 {
		t.Fatalf("unexpected catalog %.450s", all.Body.String())
	}
	limited := perform("GET", "/muse-code/models", "limited", "", 200)
	if strings.Contains(limited.Body.String(), "meta-alias") || !strings.Contains(limited.Body.String(), "devin/demo") || !strings.Contains(limited.Header().Get("Cache-Control"), "no-store") {
		t.Fatal("lost client key catalog scope")
	}
	const limitPath = "#(id==\"shared\").metadata.muse-code.limit.context"
	if entries.Get(limitPath).Int() != 32000 || gjson.GetBytes(limited.Body.Bytes(), "data."+limitPath).Int() != 64000 {
		t.Fatal("cross-provider scope or limit leaked into the model catalog")
	}
	perform("POST", "/muse-code/search", "test-key", strings.Repeat("a", musecode.MaxBodySize+1), 413)
	if calls.Load() != 0 {
		t.Fatal("local catalog or invalid requests reached upstream")
	}
	for _, tc := range []struct {
		path, body string
		code       int
	}{
		{"/muse-code/config", "", 200}, {"/muse-code/search", sample, 201}, {"/muse-code/browser_open", sample, 400},
	} {
		w := perform(musecode.Method(tc.path), tc.path+"?limit=3&auth_token=test-key&API_KEY=private&key=test-key", "test-key", tc.body, tc.code)
		if w.Body.String() != sample || w.Header().Get("Set-Cookie") != "" || w.Header().Get("X-Other") != "" || w.Header().Get("ETag") != "result" {
			t.Fatalf("unexpected reply for %s", tc.path)
		}
	}
	if calls.Load() != 3 {
		t.Fatalf("unexpected request count %d", calls.Load())
	}
	limitedUpstream.Store(true)
	retried := perform("GET", "/muse-code/config?limit=3", "test-key", "", 429)
	if retried.Header().Get("Retry-After") != "17" {
		t.Errorf("missing retry delay: %v", retried.Header())
	}
}

func TestMetaMuseCodeDeviceKeyRefresh(t *testing.T) {
	var calls, mints atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/muse-code/config" {
			t.Error("unexpected auxiliary target")
			w.WriteHeader(400)
			return
		}
		calls.Add(1)
		switch r.Header.Get("Authorization") {
		case "Bearer LLM|first":
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, "{\"error\":{\"message\":\"revoked\"}}")
		case "Bearer LLM|second":
			w.WriteHeader(http.StatusNotModified)
		default:
			t.Error("unexpected token")
			w.WriteHeader(400)
		}
	}))
	defer upstream.Close()
	mint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := "LLM|first"
		if mints.Add(1) > 1 {
			key = "LLM|second"
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"api_key": key, "base_url": upstream.URL + "/v1"})
	}))
	defer mint.Close()
	t.Setenv("META_MINT_URL", mint.URL)
	s := newTestServer(t)
	manager := s.handlers.AuthManager
	manager.RegisterExecutor(executor.NewMetaExecutor(s.cfg))
	a, err := manager.Register(t.Context(), &auth.Auth{
		ID: "meta-muse-refresh-fixture", Provider: "meta", Status: auth.StatusActive, ProxyURL: "direct",
		Metadata: map[string]any{"auth_kind": "oauth", "dca_token": "dca:fixture", "base_url": mint.URL + "/unused"},
	})
	if err != nil {
		t.Fatal(err)
	}
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(a.ID, "meta", []*registry.ModelInfo{{ID: "muse-spark-1.3"}})
	defer reg.UnregisterClient(a.ID)
	manager.RefreshSchedulerEntry(a.ID)
	for range 2 {
		r := httptest.NewRequest("GET", "/muse-code/config", nil)
		r.Header.Set("Authorization", "Bearer test-key")
		w := httptest.NewRecorder()
		s.engine.ServeHTTP(w, r)
		if w.Code != http.StatusNotModified {
			t.Fatalf("config status %d: %.160s", w.Code, w.Body.String())
		}
	}
	current, _ := manager.GetByID(a.ID)
	if mints.Load() != 2 || calls.Load() != 3 || current.Metadata["api_key"] != "LLM|second" {
		t.Fatalf("unexpected mint/attempt count or stale key: %d/%d", mints.Load(), calls.Load())
	}
}
