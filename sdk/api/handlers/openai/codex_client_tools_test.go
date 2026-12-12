package openai

import (
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

type codexToolFixture struct{ auth.ProviderExecutor }

func (*codexToolFixture) Identifier() string             { return "fixture-bridge" }
func (*codexToolFixture) SupportsCodexClientTools() bool { return true }

func TestCodexClientToolCapabilitySwitches(t *testing.T) {
	const model = "fixture-bridge-tool"
	m := auth.NewManager(nil, nil, nil)
	m.RegisterExecutor(&codexToolFixture{})
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(t.Name(), "fixture-bridge", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { reg.UnregisterClient(t.Name()); reg.UnregisterClient(t.Name() + "-other") })
	base := handlers.NewBaseAPIHandlers(&config.SDKConfig{}, m)
	check := func(patch, search bool) {
		t.Helper()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "/v1/models?client_version=0.153.4", nil)
		NewOpenAIAPIHandler(base).OpenAIModels(c)
		entry := gjson.GetBytes(w.Body.Bytes(), `models.#(slug=="fixture-bridge-tool")`)
		if !entry.Exists() || (entry.Get("apply_patch_tool_type").Str == "freeform") != patch || entry.Get("supports_search_tool").Bool() != search {
			t.Fatal(entry.Raw)
		}
	}
	check(false, false)
	base.UpdateClients(&config.SDKConfig{Client: config.ClientConfig{Codex: config.CodexClientConfig{EnableApplyPatch: true}}})
	check(true, false)
	base.UpdateClients(&config.SDKConfig{Client: config.ClientConfig{Codex: config.CodexClientConfig{EnableApplyPatch: true, EnableToolSearch: true}}})
	check(true, true)
	reg.RegisterClient(t.Name()+"-other", "unknown", []*registry.ModelInfo{{ID: model}})
	check(false, false)
	reg.UnregisterClient(t.Name() + "-other")
	check(true, true)
}
