package management

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestOAuthDraftDirectAndMountedWrites(t *testing.T) {
	for _, mounted := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte("debug: false\n"), 0600); err != nil {
			t.Fatal(err)
		}
		h := NewHandler(&config.Config{}, path, nil)
		defer func() { _ = h.Shutdown(t.Context()) }()
		router := gin.New()
		if mounted {
			router.Use(h.ConfigMutationMiddleware())
		}
		const target = "/v0/management/oauth-excluded-models"
		router.PATCH(target, h.Settings().PatchOAuthExcludedModels)
		router.DELETE(target, h.Settings().DeleteOAuthExcludedModels)
		call := func(method, body, tag string, expected int) {
			t.Helper()
			c := httptest.NewRecorder()
			req := httptest.NewRequest(method, target+"?provider=codex", strings.NewReader(body))
			if tag != "" {
				req.Header.Set("If-Match", tag)
			}
			router.ServeHTTP(c, req)
			if c.Code != expected {
				t.Fatalf("mounted=%v status=%d want=%d reply=%s", mounted, c.Code, expected, c.Body.String())
			}
		}
		call(http.MethodPatch, `{"provider":"codex","models":["old"]}`, "", 200)
		call(http.MethodPatch, `{"provider":"codex","models":["new"]}`, `"stale"`, http.StatusPreconditionFailed)
		if got := h.currentConfig().OAuthExcludedModels["codex"]; len(got) != 1 || got[0] != "old" {
			t.Fatal("stale draft reached the live snapshot")
		}
		call(http.MethodDelete, "", "", 200)
		call(http.MethodDelete, "", "", 404)
		if len(h.currentConfig().OAuthExcludedModels) != 0 {
			t.Fatal("removed provider still published")
		}
	}
}

func TestPlanIdentityAndOAuthReloadUseSnapshot(t *testing.T) {
	h := NewHandler(&config.Config{}, filepath.Join(t.TempDir(), "config.yaml"), nil)
	defer func() { _ = h.Shutdown(t.Context()) }()
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 40 {
			if err := h.SetConfig(&config.Config{Debug: i%2 == 0}); err != nil {
				t.Error(err)
				return
			}
		}
	})
	for range 40 {
		_ = h.diagnostics().codexPlanTypeRefreshSoftwareIdentity(nil)
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodDelete, "/?provider=codex", nil)
		h.Settings().DeleteOAuthExcludedModels(c)
	}
	wg.Wait()
}
