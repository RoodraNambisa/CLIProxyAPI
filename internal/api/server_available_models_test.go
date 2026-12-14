package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

func TestAvailableModelsIndependentOfFirstClientKey(t *testing.T) {
	t.Setenv("MANAGEMENT_PASSWORD", "secret")
	s := newTestServerWithConfig(t, func(cfg *config.Config) {
		cfg.RemoteManagement.SecretKey = "secret"
		cfg.RemoteManagement.AllowRemote = true
		cfg.APIKeys = []string{"restricted", "unrestricted"}
		cfg.APIKeyGroups = []config.APIKeyGroup{{APIKey: "restricted", Providers: []string{"claude"}}}
	})
	const route = "/v0/management/available-models"
	const model = "available-models-private-test"
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(t.Name(), "codex", []*registry.ModelInfo{{ID: model, DisplayName: "extra info", OwnedBy: "internal-only"}})
	t.Cleanup(func() { reg.UnregisterClient(t.Name()) })
	fetch := func(path, key string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		w := httptest.NewRecorder()
		s.engine.ServeHTTP(w, req)
		return w
	}
	check := func(path, key string, want bool) {
		t.Helper()
		w := fetch(path, key)
		var data struct {
			Data []map[string]any `json:"data"`
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &data) != nil || data.Data == nil {
			t.Fatalf("unexpected %s status %d", path, w.Code)
		}
		count := 0
		for _, item := range data.Data {
			if path == route && (len(item) != 1 || item["id"] == nil) {
				t.Fatal("unexpected metadata")
			}
			if item["id"] == model {
				count++
			}
		}
		if (count == 1) != want || count > 1 {
			t.Fatalf("%s: model count %d, want present=%v", path, count, want)
		}
		if path == route && w.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatal("missing uncached management response")
		}
	}
	for _, key := range []string{"", "restricted", "unrestricted"} {
		if w := fetch(route, key); w.Code != http.StatusUnauthorized && w.Code != http.StatusForbidden {
			t.Errorf("management model list exposed: %d", w.Code)
		}
	}
	var flags map[string]any
	if err := json.Unmarshal(fetch("/v0/management/config", "secret").Body.Bytes(), &flags); err != nil || flags["available-models-supported"] != true {
		t.Fatal("missing management capability")
	}
	check("/v1/models", "restricted", false)
	check("/v1/models", "unrestricted", true)
	check(route, "secret", true)
	reg.UnregisterClient(t.Name())
	check(route, "secret", false)
}
