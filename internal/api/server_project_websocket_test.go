package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

// Exercise the literal /sessions route with the real authentication stack.
// Both credential kinds advertise the same model and the dynamic sideband
// route remains installed. Neither grants project access on its own.
func TestServerProjectLiveSocket(t *testing.T) {
	var hits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.RequestURI() != "/v1/live/sessions" || r.Header.Get("Authorization") != "Bearer synthetic-project" {
			t.Error("wrong upstream or credential")
			w.WriteHeader(403)
			return
		}
		var upgrader websocket.Upgrader
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer func() { _ = c.Close() }()
		_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
		if _, data, err := c.ReadMessage(); err != nil || gjson.GetBytes(data, "session.model").Str != auth.OpenAILiveModel {
			t.Error("missing session.start")
			return
		}
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"session.started","session":{"id":"session_test"}}`))
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"session.closed","usage":{"seconds":4}}`))
	}))
	defer upstream.Close()
	s := newTestServerWithConfig(t, func(cfg *config.Config) {
		cfg.Debug = false
		cfg.ProxyURL = "direct"
		cfg.Codex.LiveEnabled = true
		cfg.WebsocketAuth = false
		cfg.Multimedia.LiveSessions = true
		cfg.CodexKey = []config.CodexKey{{BaseURL: upstream.URL + "/v1", APIKey: "synthetic-project", Models: []config.CodexModel{{Name: auth.OpenAILiveModel}}}}
		cfg.IndexAPICredentials()
	})
	defer s.codexLive.Close()
	manager := s.handlers.AuthManager
	cfg := s.currentConfig()
	manager.SetConfig(cfg)
	manager.RegisterExecutor(executor.NewCodexAutoExecutor(cfg))
	register := func(a *auth.Auth) {
		t.Helper()
		if _, err := manager.Register(t.Context(), a); err != nil {
			t.Fatal(err)
		}
		directory := registry.GetGlobalRegistry()
		models := registry.GetCodexRealtimeModels()
		if a.Attributes["api_key"] != "" {
			models = []*registry.ModelInfo{{ID: auth.OpenAILiveModel, Type: "openai"}}
		}
		directory.RegisterClient(a.ID, "codex", models)
		// Mirror service registration after publishing an updated catalog.
		manager.RefreshSchedulerEntry(a.ID)
		t.Cleanup(func() { directory.UnregisterClient(a.ID) })
	}
	register(&auth.Auth{ID: "oauth-only", Provider: "codex", Attributes: map[string]string{"base_url": upstream.URL + "/v1"}, Metadata: map[string]any{"access_token": "oauth-fixture"}})
	edge := httptest.NewServer(s.engine)
	defer edge.Close()
	endpoint := "ws" + strings.TrimPrefix(edge.URL, "http") + "/v1/live/sessions"
	dial := func(suffix string, header http.Header, want int) *websocket.Conn {
		t.Helper()
		c, resp, err := websocket.DefaultDialer.DialContext(t.Context(), endpoint+suffix, header)
		if resp == nil {
			t.Fatalf("missing upgrade response: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("HTTP %d, want %d", resp.StatusCode, want)
		}
		if c != nil {
			t.Cleanup(func() { _ = c.Close() })
			_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
		}
		return c
	}
	header := http.Header{"Authorization": {"Bearer test-key"}}
	dial("", nil, 401)
	dial("?model=gpt-live-1.2", header, 400)
	start := func() *websocket.Conn {
		t.Helper()
		c := dial("", header, 101)
		if err := c.WriteMessage(websocket.TextMessage, []byte(`{"type":"session.start","session":{"model":"gpt-live-1.2"}}`)); err != nil {
			t.Fatal(err)
		}
		return c
	}
	c := start()
	if _, b, err := c.ReadMessage(); err != nil || gjson.GetBytes(b, "error.code").Str != "live_auth_unavailable" || hits.Load() != 0 {
		t.Fatal("OAuth selected for project session")
	}
	entries, err := synthesizer.NewConfigSynthesizer().Synthesize(&synthesizer.SynthesisContext{Config: cfg, Now: time.Now(), IDGenerator: synthesizer.NewStableIDGenerator()})
	if err != nil || len(entries) != 1 {
		t.Fatal("could not create project fixture")
	}
	register(entries[0])
	c = start()
	for _, event := range []string{"session.started", "session.closed"} {
		if _, b, err := c.ReadMessage(); err != nil || gjson.GetBytes(b, "type").Str != event {
			t.Fatalf("missing %s: %v, error code %s", event, err, gjson.GetBytes(b, "error.code").Str)
		}
	}
	if hits.Load() != 1 {
		t.Fatal("unexpected project attempts")
	}
}
