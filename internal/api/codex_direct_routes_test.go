package api

import (
	"net/http/httptest"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/tidwall/gjson"
)

func TestCodexDirectRoutesAndScopedModelDetails(t *testing.T) {
	s := newTestServer(t)
	r := registry.GetGlobalRegistry()
	r.RegisterClient(t.Name(), "codex", []*registry.ModelInfo{{ID: "fixture/nested", Object: "model", Type: "openai", OwnedBy: "fixture"}})
	t.Cleanup(func() { r.UnregisterClient(t.Name()) })
	for _, tc := range []struct {
		method, path string
		auth         bool
		code         int
		field        string
	}{
		{"GET", "/v1/models/fixture/nested", true, 200, "id"},
		{"GET", "/v1/models/fixture/nested?client_version=0.177.1", true, 200, "slug"},
		{"GET", "/v1/models/fixture/unknown", true, 404, ""},
		{"GET", "/v1/models/fixture/nested", false, 401, ""},
		{"GET", "/backend-api/codex/responses", false, 401, ""},
		{"POST", "/backend-api/codex/responses", false, 401, ""},
		{"POST", "/backend-api/codex/responses/compact", false, 401, ""},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		if tc.auth {
			req.Header.Set("Authorization", "Bearer test-key")
		}
		w := httptest.NewRecorder()
		s.engine.ServeHTTP(w, req)
		if w.Code != tc.code || tc.field != "" && gjson.GetBytes(w.Body.Bytes(), tc.field).String() != "fixture/nested" {
			t.Errorf("%s %s code=%d want=%d body=%.128s", tc.method, tc.path, w.Code, tc.code, w.Body.String())
		}
	}
}
