package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestServerClientKeyUsageIsIsolatedAcrossInstances(t *testing.T) {
	const key = "shared-client-fixture"
	setup := func() *Server {
		return newTestServerWithConfig(t, func(cfg *config.Config) { cfg.APIKeys = []string{key} })
	}
	a, b := setup(), setup()
	read := func(s *Server) string {
		t.Helper()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodGet, "/v0/management/api-keys", nil)
		s.mgmt.GetAPIKeys(c)
		var result struct {
			LastUsed map[string]string `json:"last-used"`
		}
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &result) != nil || result.LastUsed == nil {
			t.Fatal("missing last-used map")
		}
		return result.LastUsed[key]
	}
	request := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	request.Header.Set("Authorization", "Bearer "+key)
	recorder := httptest.NewRecorder()
	a.engine.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("models: HTTP %d", recorder.Code)
	}
	stamp := read(a)
	if stamp == "" || read(b) != "" {
		t.Fatal("management exposed usage from a different service")
	}
	other := *b.currentConfig()
	other.APIKeys = []string{"replacement-client"}
	if err := b.UpdateClients(&other); err != nil {
		t.Fatal(err)
	}
	if read(a) != stamp {
		t.Fatal("updating a second service reset the first service")
	}
	r := httptest.NewRecorder()
	b.engine.ServeHTTP(r, request.Clone(t.Context()))
	if r.Code != http.StatusUnauthorized {
		t.Fatalf("removed client: HTTP %d", r.Code)
	}
}
