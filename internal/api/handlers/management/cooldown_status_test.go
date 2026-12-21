package management

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestCooldownSidecarManagementClearSurvivesRestart(t *testing.T) {
	cfg := &config.Config{AuthDir: t.TempDir(), SaveCooldownStatus: true}
	const id = "config-fixture"
	restart := func() *Handler {
		m := auth.NewManager(nil, nil, nil)
		m.SetConfig(cfg)
		_, err := m.Register(auth.WithSkipPersist(t.Context()), &auth.Auth{ID: id, Provider: "codex", Attributes: map[string]string{"source": "config:codex[fixture]", "api_key": "test-only"}})
		if err != nil {
			t.Fatal(err)
		}
		return &Handler{settings: configurationStore{draft: cfg}, authManager: m}
	}
	h := restart()
	delay := time.Hour
	for _, model := range []string{"one", "two"} {
		h.authManager.MarkResult(t.Context(), auth.Result{AuthID: id, Model: model, RetryAfter: &delay, Error: &auth.Error{HTTPStatus: 429}})
	}
	h = restart()
	clear := func(all bool) {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/", strings.NewReader(`{"items":[{"id":"config-fixture","models":["one"]}]}`))
		if all {
			h.ClearAllAuthCooldowns(c)
		} else {
			h.ClearSelectedAuthCooldowns(c)
		}
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
		h = restart()
	}
	clear(false)
	a, _ := h.authManager.GetByID(id)
	if a.ModelStates["one"] != nil || a.ModelStates["two"] == nil || !a.ModelStates["two"].Quota.Exceeded {
		t.Fatal("selected clear lost sibling or restored old strike")
	}
	clear(true)
	a, _ = h.authManager.GetByID(id)
	if len(a.ModelStates) > 0 || a.Unavailable {
		t.Fatal("full clear reappeared")
	}
}
