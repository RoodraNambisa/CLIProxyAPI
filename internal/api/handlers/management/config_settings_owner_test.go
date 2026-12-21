package management

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestDirectSettingsWriteHonorsPrecondition(t *testing.T) {
	cfg := &config.Config{LogsRetentionDays: 4}
	h := &Handler{settings: configurationStore{draft: cfg, path: writeTestConfigFile(t)}}
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPut, "/logs-retention-days", strings.NewReader(`{"value":12}`))
	c.Request.Header.Set("If-Match", `"expired"`)
	h.Settings().PutLogsRetentionDays(c)
	if rec.Code != http.StatusPreconditionFailed || cfg.LogsRetentionDays != 4 {
		t.Fatalf("stale request status %d, days %d", rec.Code, cfg.LogsRetentionDays)
	}
}

func TestRejectedSettingsEditDiscardsPrivateCandidate(t *testing.T) {
	cfg := &config.Config{OAuthExcludedModels: map[string][]string{"codex": {"original"}}}
	h := &Handler{settings: configurationStore{draft: cfg, path: writeTestConfigFile(t)}}
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPut, "/oauth-excluded-models", nil)
	var candidate *config.Config
	if h.changeSetting(c, func(next *config.Config) bool {
		candidate = next
		next.OAuthExcludedModels["codex"][0] = "candidate"
		if cfg.OAuthExcludedModels["codex"][0] != "original" {
			t.Error("edit mutated the configuration before validation")
		}
		return false
	}) || candidate == nil || cfg.OAuthExcludedModels["codex"][0] != "original" || h.settings.configWriteInProgress() {
		t.Fatal("rejected candidate escaped its transaction")
	}
}
