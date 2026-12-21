package openai

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"testing"
)

func TestWebsocketIncrementalCapabilityFollowsDirectory(t *testing.T) {
	const id = "scope-ws"
	for _, local := range []string{"left", "right"} {
		m := coreauth.NewManagerWithIsolatedModels(nil, nil, nil)
		a, err := m.Register(coreauth.WithSkipPersist(t.Context()), &coreauth.Auth{ID: id, Provider: "codex", Status: coreauth.StatusActive, Attributes: map[string]string{"websockets": "true"}})
		if err != nil {
			t.Fatal(err)
		}
		m.ModelDirectory().RegisterClient(a.ID, a.Provider, []*registry.ModelInfo{{ID: local}})
		h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(nil, m))
		for _, model := range []string{"auto(high)", "left", "right"} {
			want := model == local || model == "auto(high)"
			if h.websocketUpstreamSupportsIncrementalInputForModel(model) != want {
				t.Errorf("catalog %q, incremental capability %q want %t", local, model, want)
			}
		}
	}
}
