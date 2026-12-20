package api

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// Export only non-sensitive compiled defaults. A live server can override
// these values. No environment, config file or credential is inspected.
func TestPanelDefaultsContract(t *testing.T) {
	imageConfig := config.ImagesConfig{}
	type webModel struct {
		ID      string   `json:"id"`
		Profile string   `json:"profile"`
		Formats []string `json:"formats"`
	}
	var models []webModel
	for _, id := range imageConfig.ResolvedChatGPTWebImageModels() {
		models = append(models, webModel{id, config.DefaultChatGPTWebImageUsageProfile(id), config.DefaultChatGPTWebImageOutputFormats(id)})
	}
	maxDetails, retentionDays := (&config.Config{}).UsageMemoryLimits()
	defaults := map[string]any{
		"observability":  config.DefaultObservability(),
		"usageMemory":    map[string]int{"maxDetails": maxDetails, "retentionDays": retentionDays},
		"requestCapture": config.RequestCapturePolicy{}.Resolved(),
		"billing":        config.UsageBillingConfig{}.EffectiveDefaults(),
		"images": map[string]any{
			"defaultModel":  imageConfig.ResolvedImageModel(),
			"nativeModels":  config.DefaultCodexImageModels(),
			"webModels":     models,
			"usageProfiles": config.ChatGPTWebImageUsageProfiles(),
			"formats":       config.ChatGPTWebImageOutputFormats(),
		},
	}
	data, err := json.MarshalIndent(defaults, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	data = append(data, '\n')
	path := filepath.Join("testdata", "server-defaults.json")
	if *updateManagementContract {
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0644); err != nil {
			t.Fatal(err)
		}
	}
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(content, data) {
		t.Errorf("compiled defaults changed; review %s and regenerate with -update-management-contract", path)
	}
}
