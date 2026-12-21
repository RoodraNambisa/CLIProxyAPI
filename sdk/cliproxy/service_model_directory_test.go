package cliproxy

import (
	"testing"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestServiceModelDirectoryIsolation(t *testing.T) {
	const id = "service-model-scope"
	first := &Service{coreManager: coreauth.NewManagerWithIsolatedModels(nil, nil, nil)}
	second := &Service{coreManager: coreauth.NewManagerWithIsolatedModels(nil, nil, nil)}
	auth := &coreauth.Auth{ID: id, Provider: "codex"}
	defaults := GlobalModelRegistry()
	t.Cleanup(func() { defaults.UnregisterClient(id) })
	first.registerResolvedModelsForAuth(auth, "codex", []*ModelInfo{{ID: "scope-first"}})
	second.registerResolvedModelsForAuth(auth, "codex", []*ModelInfo{{ID: "scope-second"}})
	for s, want := range map[*Service]string{first: "scope-first", second: "scope-second"} {
		models := s.coreManager.ModelDirectory().GetModelsForClient(id)
		if len(models) != 1 || models[0].ID != want {
			t.Errorf("wanted %s for its own service, got %v", want, models)
		}
	}
	if defaults.ClientSupportsModel(id, "scope-first") || defaults.ClientSupportsModel(id, "scope-second") {
		t.Error("service registration leaked to default registry")
	}
	first.registerModelsForAuth(&coreauth.Auth{ID: id, Disabled: true})
	if len(first.coreManager.ModelDirectory().GetModelsForClient(id)) != 0 || !second.coreManager.ModelDirectory().ClientSupportsModel(id, "scope-second") {
		t.Error("disabling a credential changed the wrong catalog")
	}
}
