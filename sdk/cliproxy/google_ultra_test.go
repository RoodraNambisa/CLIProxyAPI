package cliproxy

import (
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"testing"
)

func TestGoogleUltraModelRegistration(t *testing.T) {
	s := &Service{cfg: &config.Config{GoogleUltra: config.GoogleUltraConfig{ClientID: "id", ClientSecret: "fixture", ClientVersion: "fixture/1"}}, coreManager: auth.NewManager(nil, nil, nil)}
	a := &auth.Auth{ID: "ultra-fixture", Provider: "google-ultra"}
	defer GlobalModelRegistry().UnregisterClient(a.ID)
	s.ensureExecutorsForAuth(a)
	if e, ok := s.coreManager.Executor("google-ultra"); !ok || e.Identifier() != "google-ultra" {
		t.Fatal("missing executor")
	}
	s.registerModelsForAuth(a)
	if !GlobalModelRegistry().ClientSupportsModel(a.ID, "gemini-4-neon") || GlobalModelRegistry().ClientSupportsModel(a.ID, "gpt-5") {
		t.Fatal("incorrect plan catalog")
	}
	s.cfg = &config.Config{}
	s.registerModelsForAuth(a)
	if GlobalModelRegistry().ClientSupportsModel(a.ID, "gemini-4-neon") {
		t.Fatal("disabled Ultra still routes")
	}
}
