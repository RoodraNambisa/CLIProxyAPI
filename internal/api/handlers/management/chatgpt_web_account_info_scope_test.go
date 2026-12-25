package management

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	runtimeexecutor "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Exercise the real executor with a missing local credential. The task finishes
// immediately, so no provider traffic or timing assumptions are needed.
func TestChatGPTWebAccountInfoTaskBinding(t *testing.T) {
	manager := coreauth.NewManagerWithIsolatedModels(nil, nil, nil)
	cfg := &config.Config{AuthDir: t.TempDir()}
	provider := runtimeexecutor.NewChatGPTWebExecutor(cfg, manager)
	manager.RegisterExecutor(provider)
	t.Cleanup(func() { _ = provider.Close() })
	newHandler := func() *Handler { return &Handler{settings: configurationStore{draft: cfg}, authManager: manager} }
	owner, peer := newHandler(), newHandler()
	start := func(h *Handler) string {
		t.Helper()
		ctx, response := newChatGPTWebAccountInfoRequest(http.MethodPost, `{"names":["missing.json"],"force":true}`)
		h.StartChatGPTWebAccountInfoRefreshTask(ctx)
		var task struct{ ID string }
		if response.Code != http.StatusAccepted || json.Unmarshal(response.Body.Bytes(), &task) != nil || task.ID == "" {
			t.Fatalf("task submission: %d %s", response.Code, response.Body.String())
		}
		return task.ID
	}
	check := func(label string, h *Handler, id string, want int) {
		t.Helper()
		for _, method := range []string{http.MethodGet, http.MethodDelete} {
			ctx, response := newChatGPTWebAccountInfoRequest(method, "")
			ctx.Params = gin.Params{{Key: "id", Value: id}}
			if method == http.MethodGet {
				h.GetChatGPTWebAccountInfoRefreshTask(ctx)
			} else {
				h.CancelChatGPTWebAccountInfoRefreshTask(ctx)
			}
			if response.Code != want {
				t.Errorf("%s: %s got %d, want %d", label, method, response.Code, want)
			}
			if want == http.StatusNotFound && response.Code == want {
				checkTaskRequestError(t, response, want, "account_info_task_not_found", "")
			}
		}
	}
	id := start(owner)
	check("other handler", peer, id, http.StatusNotFound)
	check("original handler", owner, id, http.StatusOK)
	peerID := start(peer)
	owner.SetAuthManager(coreauth.NewManagerWithIsolatedModels(nil, nil, nil))
	owner.SetAuthManager(manager)
	check("restored handler", owner, id, http.StatusNotFound)
	check("unaffected peer", peer, peerID, http.StatusOK)
	current := start(owner)
	check("new task", owner, current, http.StatusOK)
	manager.SetStore(nil)
	check("replaced store", owner, current, http.StatusNotFound)
}
