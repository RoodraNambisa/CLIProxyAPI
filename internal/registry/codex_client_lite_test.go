package registry

import "testing"

func TestCodexClientLiteTemplateReload(t *testing.T) {
	original, revision := GetCodexClientModelsSnapshot()
	t.Cleanup(func() {
		codexClientCatalogStore.mu.Lock()
		defer codexClientCatalogStore.mu.Unlock()
		codexClientCatalogStore.data, codexClientCatalogStore.revision = original, revision
		codexClientCatalogStore.liteModels = codexLiteModelIndex(original)
	})
	if CodexClientModelUsesResponsesLite("gpt-5.5") || CodexClientModelUsesResponsesLite("gpt-6-unknown") || !CodexClientModelUsesResponsesLite("gpt-6-astra") {
		t.Fatal("unexpected embedded templates")
	}
	updated := modifiedClientCatalog(t, func(p *codexClientModelsPayload) {
		for _, model := range p.Models {
			if model["slug"] == "gpt-5.5" {
				model["use_responses_lite"] = true
			}
		}
	})
	if _, err := loadCodexClientModelsFromBytes(updated, "fixture"); err != nil {
		t.Fatal(err)
	}
	if !CodexClientModelUsesResponsesLite("GPT-5.5") {
		t.Fatal("stale Lite index")
	}
}
