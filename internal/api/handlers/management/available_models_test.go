package management

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

func TestAvailableModelsFollowsCurrentManager(t *testing.T) {
	h := &Handler{}
	for _, model := range []string{"scope-left", "scope-right"} {
		manager := coreauth.NewManagerWithIsolatedModels(nil, nil, nil)
		manager.ModelDirectory().RegisterClient("scope-admin", "codex", []*registry.ModelInfo{{ID: model}})
		h.SetAuthManager(manager)
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		h.GetAvailableModels(c)
		entries := gjson.GetBytes(w.Body.Bytes(), "data").Array()
		if w.Code != http.StatusOK || len(entries) != 1 || entries[0].Get("id").Str != model {
			t.Errorf("expected only %q, got %d models (HTTP %d)", model, len(entries), w.Code)
		}
	}
}
