package handlers

import (
	"slices"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestModelDirectoryMatchesExecution(t *testing.T) {
	const local, global, id = "scope-local-handler", "scope-default-handler", "directory-handler"
	defaults := registry.GetGlobalRegistry()
	defaults.RegisterClient(id, "foreign", []*registry.ModelInfo{{ID: global}})
	defer defaults.UnregisterClient(id)
	manager := coreauth.NewManagerWithIsolatedModels(nil, nil, nil)
	manager.ModelDirectory().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: local}})
	h := NewBaseAPIHandlers(nil, manager)
	models := h.ModelsForProviderAccess(nil, "openai")
	if len(models) != 1 || models[0]["id"] != local {
		t.Errorf("public catalog did not match the scheduler, got %d entries", len(models))
	}
	for _, name := range []string{local + "(high)", "auto(high)"} {
		providers, resolved, err := h.getRequestDetails(t.Context(), name)
		if err != nil || !slices.Equal(providers, []string{"codex"}) || resolved != local+"(high)" {
			t.Errorf("%q got %v %s %v", name, providers, resolved, err)
		}
	}
	if _, _, err := h.getRequestDetails(t.Context(), global); err == nil {
		t.Error("allowed an unrelated default provider")
	}
}
