package api

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestOpenAIVideoRoutes(t *testing.T) {
	s := newTestServerWithConfig(t, func(c *config.Config) {
		c.RequestBodyAudit = config.NormalizeRequestBodyAudit(config.RequestBodyAuditConfig{Enable: true, Keywords: []string{"blocked"}, Error: config.RequestBodyAuditErrorConfig{StatusCode: 403, Message: "blocked"}})
	})
	for _, tc := range []struct {
		method, path, body string
		auth               bool
		want               int
	}{
		{"POST", "/openai/v1/videos", "{}", false, 401},
		{"GET", "/openai/v1/videos/id", "", false, 401},
		{"GET", "/openai/v1/videos/id/content", "", false, 401},
		{"POST", "/openai/v1/videos", `{"prompt":"blocked"}`, true, 403},
		{"POST", "/openai/v1/videos", `{"model":"other"}`, true, 400},
		{"POST", "/v1/videos", `{"model":"sora-2","prompt":"x"}`, true, 400},
		{"GET", "/openai/v1/videos/id/content?variant=thumb", "", true, 400},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		if tc.auth {
			req.Header.Set("Authorization", "Bearer test-key")
		}
		rr := httptest.NewRecorder()
		s.engine.ServeHTTP(rr, req)
		if rr.Code != tc.want {
			t.Errorf("%s status=%d want %d: %s", tc.path, rr.Code, tc.want, rr.Body)
		}
	}
	invalid := *s.currentConfig()
	invalid.VideoResultAuthCacheTTL = "-2s"
	if err := s.UpdateClients(&invalid); err == nil {
		t.Fatal("invalid TTL accepted")
	}
}
