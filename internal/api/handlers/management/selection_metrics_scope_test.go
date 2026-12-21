package management

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type selectionProbe struct{ coreauth.ProviderExecutor }

func (selectionProbe) Identifier() string { return "codex" }
func (selectionProbe) Execute(context.Context, *coreauth.Auth, core.Request, core.Options) (core.Response, error) {
	return core.Response{Payload: []byte("{}")}, nil
}

func TestSelectionMetricsFollowServingManager(t *testing.T) {
	active := coreauth.NewManagerWithIsolatedModels(nil, nil, nil)
	idle := coreauth.NewManagerWithIsolatedModels(nil, nil, nil)
	active.RegisterExecutor(selectionProbe{})
	a := &coreauth.Auth{ID: "metric-fixture", Provider: "codex", Status: coreauth.StatusActive}
	if _, err := active.Register(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	active.ModelDirectory().RegisterClient(a.ID, a.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	current := NewHandlerWithoutConfigFilePath(&config.Config{}, active)
	sibling := NewHandlerWithoutConfigFilePath(&config.Config{}, idle)
	defer current.Shutdown(t.Context())
	defer sibling.Shutdown(t.Context())
	read := func(h *Handler, system bool) coreauth.SelectionRuntimeSnapshot {
		t.Helper()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodGet, "/metrics?provider=codex&model=test-model", nil)
		key := "selection_metrics"
		if system {
			h.GetSystemMetrics(c)
			key = "credential_selection"
		} else {
			h.GetRoutingDiagnostics(c)
		}
		var raw map[string]json.RawMessage
		var stats coreauth.SelectionRuntimeSnapshot
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &raw) != nil || json.Unmarshal(raw[key], &stats) != nil {
			t.Fatalf("missing %s", key)
		}
		return stats
	}
	before := coreauth.SelectionMetricsSnapshot()
	idleStats := read(sibling, false)
	old := read(current, false)
	if _, err := active.Execute(t.Context(), []string{"codex"}, core.Request{Model: "test-model"}, core.Options{}); err != nil {
		t.Fatal(err)
	}
	total := coreauth.SelectionMetricsSnapshot()
	if total.FastPaths+total.CompatibilityPaths <= before.FastPaths+before.CompatibilityPaths {
		t.Fatal("missing process-wide accounting")
	}
	for _, system := range []bool{false, true} {
		next := read(current, system)
		if next.FastPaths+next.CompatibilityPaths <= old.FastPaths+old.CompatibilityPaths {
			t.Error("missing manager counters")
		}
		if got := read(sibling, system); got != idleStats {
			t.Errorf("idle sibling included active selections; system=%v", system)
		}
	}
}
