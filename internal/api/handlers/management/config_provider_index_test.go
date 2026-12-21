package management

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestProviderDeleteRejectsPartialIndex(t *testing.T) {
	for _, item := range []struct {
		name    string
		handler func(ProviderKeysEndpoints, *gin.Context)
	}{
		{"gemini", ProviderKeysEndpoints.DeleteGeminiKey},
		{"interactions", ProviderKeysEndpoints.DeleteInteractionsKey},
		{"claude", ProviderKeysEndpoints.DeleteClaudeKey},
		{"codex", ProviderKeysEndpoints.DeleteCodexKey},
		{"xai", ProviderKeysEndpoints.DeleteXAIKey},
		{"vertex", ProviderKeysEndpoints.DeleteVertexCompatKey},
		{"openai", ProviderKeysEndpoints.DeleteOpenAICompat},
	} {
		t.Run(item.name, func(t *testing.T) {
			cfg := &config.Config{
				GeminiKey:           []config.GeminiKey{{APIKey: "sample"}},
				InteractionsKey:     []config.GeminiKey{{APIKey: "sample"}},
				ClaudeKey:           []config.ClaudeKey{{APIKey: "sample"}},
				CodexKey:            []config.CodexKey{{APIKey: "sample", BaseURL: "https://provider.invalid"}},
				XAIKey:              []config.XAIKey{{APIKey: "sample"}},
				VertexCompatAPIKey:  []config.VertexCompatKey{{APIKey: "sample", BaseURL: "https://provider.invalid"}},
				OpenAICompatibility: []config.OpenAICompatibility{{Name: "sample", BaseURL: "https://provider.invalid"}},
			}
			h := &Handler{settings: configurationStore{draft: cfg, path: writeTestConfigFile(t)}}
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodDelete, "/providers?index=0extra", nil)
			item.handler(h.ProviderKeys(), c)
			if rec.Code != http.StatusBadRequest || len(cfg.GeminiKey)+len(cfg.InteractionsKey)+len(cfg.ClaudeKey)+len(cfg.CodexKey)+len(cfg.XAIKey)+len(cfg.VertexCompatAPIKey)+len(cfg.OpenAICompatibility) != 7 {
				t.Fatalf("partial index was not rejected before editing: %d", rec.Code)
			}
		})
	}
}
