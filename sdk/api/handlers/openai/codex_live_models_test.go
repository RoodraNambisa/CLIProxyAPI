package openai

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

func TestCodexClientCatalogDoesNotInventResponsesTemplatesForRealtime(t *testing.T) {
	reg := registry.GetGlobalRegistry()
	clientID := "realtime-catalog-" + t.Name()
	models := registry.GetCodexRealtimeModels()
	models = append(models, &registry.ModelInfo{ID: "team/voice-catalog-fixture", UpstreamID: registry.CodexLiveModelID, Type: registry.CodexRealtimeModelType})
	models = append(models, &registry.ModelInfo{ID: "ordinary-codex-catalog-fixture", Object: "model", OwnedBy: "openai", Type: "codex"})
	reg.RegisterClient(clientID, "codex", models)
	defer reg.UnregisterClient(clientID)
	response := CodexClientModelsResponse(reg.GetAvailableModels("openai"))
	ordinaryFound := false
	for _, entry := range response["models"].([]map[string]any) {
		slug, _ := entry["slug"].(string)
		if registry.IsCodexRealtimeModel(slug) || slug == "team/voice-catalog-fixture" {
			t.Fatal("native realtime model received a Responses prompt template")
		}
		if slug == "ordinary-codex-catalog-fixture" {
			ordinaryFound = true
		}
	}
	if !ordinaryFound {
		t.Fatal("ordinary Codex model disappeared from the client catalog")
	}
	for _, model := range registry.GetCodexRealtimeModels() {
		if !reg.ClientSupportsModel(clientID, model.ID) {
			t.Fatal("catalog filtering removed the native routing model")
		}
	}
}

func TestCodexClientRealtimeNameSharedWithProject(t *testing.T) {
	reg := registry.GetGlobalRegistry()
	const id = "gpt-live-1.2"
	oauth, project := t.Name()+"-oauth", t.Name()+"-project"
	defer reg.UnregisterClient(oauth)
	defer reg.UnregisterClient(project)
	for _, phase := range []string{"oauth", "project", "oauth", "project"} {
		if phase == "oauth" {
			reg.RegisterClient(oauth, "codex", registry.GetCodexRealtimeModels())
		} else {
			reg.RegisterClient(project, "project", []*registry.ModelInfo{
				{ID: id, Type: "openai-compatibility"},
				{ID: "prefix/voice", Type: "openai-compatibility", UpstreamID: "gpt-realtime-2.1"},
				{ID: "prefix/chat", Type: "openai-compatibility", UpstreamID: "text-only"},
			})
		}
		response := CodexClientModelsResponse(reg.GetAvailableModels("openai"))
		for _, entry := range response["models"].([]map[string]any) {
			if entry["slug"] == id || entry["slug"] == "prefix/voice" {
				t.Fatalf("chat catalog exposed %s after registering %s", entry["slug"], phase)
			}
		}
	}
	if !reg.ClientSupportsModel(oauth, id) || !reg.ClientSupportsModel(project, id) {
		t.Fatal("chat filtering altered native or project routes")
	}
}
