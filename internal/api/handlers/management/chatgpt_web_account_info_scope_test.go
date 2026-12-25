package management

import (
	"encoding/json"
	"io"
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

// A selection made before an account replacement must never become an
// unconditional refresh for the replacement, even when the file name matches.
func TestChatGPTWebAccountInfoRefreshRevision(t *testing.T) {
	m := coreauth.NewManagerWithIsolatedModels(nil, nil, nil)
	provider := &accountInfoControllerTestExecutor{}
	m.RegisterExecutor(provider)
	h := &Handler{settings: configurationStore{draft: &config.Config{}}, authManager: m}
	register := func(email string) string {
		a, err := m.Register(t.Context(), &coreauth.Auth{ID: "web.json", FileName: "web.json", Provider: provider.Identifier(), Status: coreauth.StatusActive, Metadata: map[string]any{"email": email}})
		if err != nil || a.ManagementEditRevision() == "" {
			t.Fatalf("register: %v", err)
		}
		return a.ManagementEditRevision()
	}
	old := register("original@example.invalid")
	fresh := register("current@example.invalid")
	if old == fresh {
		t.Fatal("replacement did not change the revision")
	}
	c, resp := newChatGPTWebAccountInfoRequest(http.MethodGet, "")
	h.GetChatGPTWebAccountInfo(c)
	var capability struct {
		Supported bool `json:"supports_credential_revisions"`
	}
	if json.Unmarshal(resp.Body.Bytes(), &capability) != nil || !capability.Supported {
		t.Fatal("missing conditional task support")
	}
	for _, test := range []struct {
		label, body string
		want        int
	}{
		{"stale", `{"names":["web.json"],"credential_revisions":{"web.json":"` + old + `"}}`, 409},
		{"incomplete", `{"names":["web.json","other.json"],"credential_revisions":{"web.json":"` + fresh + `"}}`, 400},
		{"missing", `{"names":["other.json"],"credential_revisions":{"other.json":"` + fresh + `"}}`, 409},
		{"null", `{"names":["web.json"],"credential_revisions":null}`, 400},
		{"matching", `{"names":["web.json","web.json"],"credential_revisions":{"web.json":"` + fresh + `"}}`, 202},
		{"legacy", `{"names":["web.json"]}`, 202},
	} {
		t.Run(test.label, func(t *testing.T) {
			provider.targets = nil
			c, w := newChatGPTWebAccountInfoRequest(http.MethodPost, test.body)
			h.StartChatGPTWebAccountInfoRefreshTask(c)
			if w.Code != test.want || (len(provider.targets) == 1) != (w.Code == http.StatusAccepted) {
				t.Errorf("status=%d targets=%d", w.Code, len(provider.targets))
			}
			if test.want == http.StatusConflict {
				checkTaskRequestError(t, w, test.want, "account_info_credential_changed", "")
				var problem credentialProblem
				if json.Unmarshal(w.Body.Bytes(), &problem) != nil || problem.Category != "credential_changed" {
					t.Error("missing selection hint")
				}
			}
		})
	}
}

func TestChatGPTWebAccountInfoRefreshRetiredDuringUpload(t *testing.T) {
	manager := coreauth.NewManagerWithIsolatedModels(nil, nil, nil)
	provider := &accountInfoControllerTestExecutor{}
	manager.RegisterExecutor(provider)
	handler := &Handler{settings: configurationStore{draft: &config.Config{}}, authManager: manager}
	c, w := newChatGPTWebAccountInfoRequest(http.MethodPost, `{"names":["example.json"],"force":true}`)
	c.Request.Body = io.NopCloser(&rebindOnRead{Reader: c.Request.Body, apply: func() { manager.SetStore(nil) }})
	handler.StartChatGPTWebAccountInfoRefreshTask(c)
	checkTaskRequestError(t, w, http.StatusConflict, "account_info_credential_changed", "")
	if len(provider.targets) != 0 {
		t.Fatal("retired submission reached the queue")
	}
}
