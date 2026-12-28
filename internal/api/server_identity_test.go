package api

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	management "github.com/router-for-me/CLIProxyAPI/v6/internal/api/handlers/management"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelconfig"
)

func TestServerIdentityCORSAndPublicEndpoints(t *testing.T) {
	t.Setenv("MANAGEMENT_PASSWORD", "fixture-key")
	handler := management.NewHandler(&config.Config{}, filepath.Join(t.TempDir(), "config.yaml"), nil)
	t.Cleanup(func() { _ = handler.Shutdown(context.Background()) })
	engine := gin.New()
	engine.Use(corsMiddleware())
	const path = "/fixture/v0/management/server/server-id"
	engine.GET(path, handler.Middleware(), handler.GetServerID)
	engine.GET("/codex/callback", func(c *gin.Context) { c.Status(200) })
	engine.GET("/v1/models", func(c *gin.Context) { c.Status(200) })
	for _, tc := range []struct {
		method, path string
		status       int
	}{{"OPTIONS", path, 204}, {"GET", "/v1/models", 200}, {"GET", "/codex/callback", 200}, {"GET", path, 200}} {
		r := httptest.NewRequest(tc.method, tc.path, nil)
		r.Header.Set("Authorization", "Bearer fixture-key")
		r.Header.Set("Origin", "https://fixture.invalid")
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, r)
		identity := w.Header().Get(management.ServerIDHeader)
		exposed := w.Header().Get("Access-Control-Expose-Headers")
		want := tc.method == "GET" && tc.path == path
		if w.Code != tc.status || (identity != "") != want || strings.Contains(exposed, management.ServerIDHeader) != want {
			t.Fatalf("%s %s unexpected exposure, status %d", tc.method, tc.path, w.Code)
		}
		if tc.method == "OPTIONS" {
			allow := w.Header().Get("Access-Control-Allow-Headers")
			for _, name := range []string{"Authorization", management.ExpectedServerIDHeader, "X-CPA-Credential-Revision", "X-CPA-Usage-Client-IP", "If-Match"} {
				if !strings.Contains(allow, name) {
					t.Fatalf("preflight did not permit %s", name)
				}
			}
		}
	}
}

func TestServerIdentityRegisteredRouteAndConditionalWrites(t *testing.T) {
	t.Setenv("MANAGEMENT_PASSWORD", "fixture-admin")
	s := newTestServerWithConfig(t, func(cfg *config.Config) { cfg.RemoteManagement.AccessPath = "panel" })
	const prefix = "/panel/v0/management"
	const source = "request-retry: 2\n# fixture\n"
	if errWrite := os.WriteFile(s.configFilePath, []byte(source), 0o600); errWrite != nil {
		t.Fatal(errWrite)
	}
	request := func(method, path, secret, id, etag, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.RemoteAddr = "127.0.0.1:9010"
		r.Header.Set("Origin", "https://panel.invalid")
		r.Header.Set("Authorization", "Bearer "+secret)
		if id != "" {
			r.Header.Set(management.ExpectedServerIDHeader, id)
		}
		if etag != "" {
			r.Header.Set("If-Match", etag)
		}
		w := httptest.NewRecorder()
		s.engine.ServeHTTP(w, r)
		return w
	}
	w := request("GET", prefix+"/server/server-id", "fixture-admin", "", "", "")
	id := w.Header().Get(management.ServerIDHeader)
	if w.Code != 200 || id == "" || !strings.Contains(w.Body.String(), `"server-id":"`+id+`"`) || !strings.Contains(w.Body.String(), `"persistent":true`) {
		t.Fatalf("registered identity endpoint status=%d", w.Code)
	}
	for _, tc := range []struct{ method, path, secret string }{
		{"GET", prefix + "/server/server-id", "wrong"},
		{"GET", "/panel/codex/callback", "fixture-admin"},
		{"POST", prefix + "/oauth-callback", "fixture-admin"},
		{"OPTIONS", prefix + "/server/server-id", "fixture-admin"},
		{"GET", "/v1/models", "test-key"},
		{"GET", "/v0/management/config", "fixture-admin"},
	} {
		if got := request(tc.method, tc.path, tc.secret, "", "", ""); got.Header().Get(management.ServerIDHeader) != "" || strings.Contains(got.Body.String(), id) {
			t.Fatalf("%s %s exposed identity", tc.method, tc.path)
		}
	}
	w = request("GET", prefix+"/config.yaml", "fixture-admin", id, "", "")
	tag := w.Header().Get("ETag")
	exposed := strings.Join(w.Header().Values("Access-Control-Expose-Headers"), ",")
	if w.Code != 200 || tag == "" || w.Body.String() != source || !strings.Contains(exposed, "ETag") || !strings.Contains(exposed, management.ServerIDHeader) {
		t.Fatalf("configuration read status=%d, ETag=%q", w.Code, tag)
	}
	for _, tc := range []struct {
		id, tag string
		status  int
	}{{"wrong", tag, 409}, {"wrong", `"stale"`, 409}, {id, `"stale"`, 412}} {
		w = request("PUT", prefix+"/config.yaml", "fixture-admin", tc.id, tc.tag, "request-retry: 3\n")
		if w.Code != tc.status || w.Header().Get(management.ServerIDHeader) != id {
			t.Fatalf("write status=%d, want %d", w.Code, tc.status)
		}
		if raw, errRead := os.ReadFile(s.configFilePath); errRead != nil || string(raw) != source {
			t.Fatal("rejected write changed YAML", errRead)
		}
	}
	w = request("PUT", prefix+"/config.yaml", "fixture-admin", id, tag, "request-retry: 3\n")
	if w.Code != 200 || w.Header().Get("ETag") == tag || w.Header().Get(management.ServerIDHeader) != id {
		t.Fatalf("matching write status=%d", w.Code)
	}
}

func TestServerIdentitySentinelOnlyUsesManagementKey(t *testing.T) {
	t.Setenv("MANAGEMENT_PASSWORD", "management-fixture")
	cfg := &config.Config{SentinelSolver: sentinelconfig.Server{Enabled: true, APIKeys: []string{"solver-fixture"}}}
	server, errServer := NewSentinelOnlyServer(cfg, filepath.Join(t.TempDir(), "config.yaml"), "management-fixture")
	if errServer != nil {
		t.Fatal(errServer)
	}
	defer func() { _ = server.Stop(context.Background()) }()
	for key, want := range map[string]int{"management-fixture": 200, "solver-fixture": 401} {
		r := httptest.NewRequest("GET", "/v0/management/server/server-id", nil)
		r.Header.Set("Authorization", "Bearer "+key)
		r.RemoteAddr = "127.0.0.1:8400"
		w := httptest.NewRecorder()
		server.engine.ServeHTTP(w, r)
		if w.Code != want || (w.Header().Get(management.ServerIDHeader) != "") != (want == 200) {
			t.Fatalf("unexpected Sentinel identity response %d", w.Code)
		}
	}
}
