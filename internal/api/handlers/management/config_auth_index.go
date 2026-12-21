package management

import (
	"fmt"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
)

type geminiKeyWithAuthIndex struct {
	Revision string `json:"revision"`
	config.GeminiKey
	AuthIndex string `json:"auth-index,omitempty"`
}

type claudeKeyWithAuthIndex struct {
	Revision string `json:"revision"`
	config.ClaudeKey
	AuthIndex string `json:"auth-index,omitempty"`
}

type xaiKeyWithAuthIndex struct {
	Revision string `json:"revision"`
	config.XAIKey
	AuthIndex string `json:"auth-index,omitempty"`
}

type codexKeyWithAuthIndex struct {
	Revision string `json:"revision"`
	config.CodexKey
	AuthIndex string `json:"auth-index,omitempty"`
}

type vertexCompatKeyWithAuthIndex struct {
	Revision string `json:"revision"`
	config.VertexCompatKey
	AuthIndex string `json:"auth-index,omitempty"`
}

type openAICompatibilityAPIKeyWithAuthIndex struct {
	Revision string `json:"revision"`
	config.OpenAICompatibilityAPIKey
	AuthIndex string `json:"auth-index,omitempty"`
}

type openAICompatibilityWithAuthIndex struct {
	config.ServiceTierSettings
	Revision string `json:"revision"`
	config.APIManagement
	RequestScopedErrors []config.RequestScopedErrorRule          `json:"request-scoped-errors,omitempty"`
	RequestRetry        *int                                     `json:"request-retry,omitempty"`
	Name                string                                   `json:"name"`
	Priority            int                                      `json:"priority,omitempty"`
	Disabled            bool                                     `json:"disabled"`
	Prefix              string                                   `json:"prefix,omitempty"`
	BaseURL             string                                   `json:"base-url"`
	APIKeyEntries       []openAICompatibilityAPIKeyWithAuthIndex `json:"api-key-entries,omitempty"`
	Models              []config.OpenAICompatibilityModel        `json:"models,omitempty"`
	Headers             map[string]string                        `json:"headers,omitempty"`
	AuthIndex           string                                   `json:"auth-index,omitempty"`
}

func (h *Handler) liveAuthIndexByID() map[string]string {
	out := map[string]string{}
	if h == nil {
		return out
	}
	manager := h.coreAuthRuntimeManager()
	if manager == nil {
		return out
	}
	return manager.AuthIndexSnapshot()
}

// providerListSnapshot pairs the collection with the version it was
// actually derived from. A newer file on disk cannot bless an older list.
type providerListSnapshot struct {
	cfg  *config.Config
	live map[string]string
}

func (h *Handler) providerList(c *gin.Context) providerListSnapshot {
	cfg := h.currentConfig()
	if cfg != nil && c != nil {
		c.Header("Cache-Control", "no-store")
		setConfigETag(c, cfg.SourceETag)
	}
	return providerListSnapshot{cfg: cfg, live: h.liveAuthIndexByID()}
}

func (view providerListSnapshot) geminiKeysWithAuthIndex() []geminiKeyWithAuthIndex {
	cfg, liveIndexByID := view.cfg, view.live
	if cfg == nil {
		return nil
	}

	idGen := synthesizer.NewStableIDGenerator()
	out := make([]geminiKeyWithAuthIndex, len(cfg.GeminiKey))
	for i := range cfg.GeminiKey {
		entry := cfg.GeminiKey[i]
		authIndex := ""
		if key := strings.TrimSpace(entry.APIKey); key != "" {
			id, _ := idGen.Next("gemini:apikey", key, entry.BaseURL)
			authIndex = liveIndexByID[id]
			if entry.CredentialIndex != "" {
				authIndex = entry.CredentialIndex
			}
		}
		entry.ProxyURL = proxyutil.MaskProxyURL(entry.ProxyURL)
		out[i] = geminiKeyWithAuthIndex{
			GeminiKey: entry,
			Revision:  config.APICredentialRef{Value: &cfg.GeminiKey[i]}.Revision(),
			AuthIndex: authIndex,
		}
	}
	return out
}

func (view providerListSnapshot) interactionsKeysWithAuthIndex() []geminiKeyWithAuthIndex {
	cfg, liveIndexByID := view.cfg, view.live
	if cfg == nil {
		return nil
	}

	idGen := synthesizer.NewStableIDGenerator()
	out := make([]geminiKeyWithAuthIndex, len(cfg.InteractionsKey))
	for i := range cfg.InteractionsKey {
		entry := cfg.InteractionsKey[i]
		authIndex := ""
		if key := strings.TrimSpace(entry.APIKey); key != "" {
			id, _ := idGen.Next("gemini-interactions:apikey", key, entry.BaseURL)
			authIndex = liveIndexByID[id]
			if entry.CredentialIndex != "" {
				authIndex = entry.CredentialIndex
			}
		}
		entry.ProxyURL = proxyutil.MaskProxyURL(entry.ProxyURL)
		out[i] = geminiKeyWithAuthIndex{
			GeminiKey: entry,
			Revision:  config.APICredentialRef{Value: &cfg.InteractionsKey[i]}.Revision(),
			AuthIndex: authIndex,
		}
	}
	return out
}

func (view providerListSnapshot) claudeKeysWithAuthIndex() []claudeKeyWithAuthIndex {
	cfg, liveIndexByID := view.cfg, view.live
	if cfg == nil {
		return nil
	}

	idGen := synthesizer.NewStableIDGenerator()
	out := make([]claudeKeyWithAuthIndex, len(cfg.ClaudeKey))
	for i := range cfg.ClaudeKey {
		entry := cfg.ClaudeKey[i]
		authIndex := ""
		if key := strings.TrimSpace(entry.APIKey); key != "" {
			id, _ := idGen.Next("claude:apikey", key, entry.BaseURL)
			authIndex = liveIndexByID[id]
			if entry.CredentialIndex != "" {
				authIndex = entry.CredentialIndex
			}
		}
		entry.ProxyURL = proxyutil.MaskProxyURL(entry.ProxyURL)
		out[i] = claudeKeyWithAuthIndex{
			ClaudeKey: entry,
			Revision:  config.APICredentialRef{Value: &cfg.ClaudeKey[i]}.Revision(),
			AuthIndex: authIndex,
		}
	}
	return out
}

func (view providerListSnapshot) codexKeysWithAuthIndex() []codexKeyWithAuthIndex {
	cfg, liveIndexByID := view.cfg, view.live
	if cfg == nil {
		return nil
	}

	idGen := synthesizer.NewStableIDGenerator()
	out := make([]codexKeyWithAuthIndex, len(cfg.CodexKey))
	for i := range cfg.CodexKey {
		entry := cfg.CodexKey[i]
		authIndex := ""
		if key := strings.TrimSpace(entry.APIKey); key != "" {
			id, _ := idGen.Next("codex:apikey", key, entry.BaseURL)
			authIndex = liveIndexByID[id]
			if entry.CredentialIndex != "" {
				authIndex = entry.CredentialIndex
			}
		}
		entry.ProxyURL = proxyutil.MaskProxyURL(entry.ProxyURL)
		out[i] = codexKeyWithAuthIndex{
			CodexKey:  entry,
			Revision:  config.APICredentialRef{Value: &cfg.CodexKey[i]}.Revision(),
			AuthIndex: authIndex,
		}
	}
	return out
}

func (view providerListSnapshot) vertexCompatKeysWithAuthIndex() []vertexCompatKeyWithAuthIndex {
	cfg, liveIndexByID := view.cfg, view.live
	if cfg == nil {
		return nil
	}

	idGen := synthesizer.NewStableIDGenerator()
	out := make([]vertexCompatKeyWithAuthIndex, len(cfg.VertexCompatAPIKey))
	for i := range cfg.VertexCompatAPIKey {
		entry := cfg.VertexCompatAPIKey[i]
		id, _ := idGen.Next("vertex:apikey", entry.APIKey, entry.BaseURL, entry.ProxyURL)
		authIndex := liveIndexByID[id]
		if entry.CredentialIndex != "" {
			authIndex = entry.CredentialIndex
		}
		entry.ProxyURL = proxyutil.MaskProxyURL(entry.ProxyURL)
		out[i] = vertexCompatKeyWithAuthIndex{
			VertexCompatKey: entry,
			Revision:        config.APICredentialRef{Value: &cfg.VertexCompatAPIKey[i]}.Revision(),
			AuthIndex:       authIndex,
		}
	}
	return out
}

func (view providerListSnapshot) openAICompatibilityWithAuthIndex() []openAICompatibilityWithAuthIndex {
	cfg, liveIndexByID := view.cfg, view.live
	if cfg == nil {
		return nil
	}

	var revisions config.APIRevisionBatch
	normalized := normalizedOpenAICompatibilityEntries(cfg.OpenAICompatibility)
	out := make([]openAICompatibilityWithAuthIndex, len(normalized))
	idGen := synthesizer.NewStableIDGenerator()
	for i := range normalized {
		entry := normalized[i]
		providerName := synthesizer.OpenAICompatRuntimeProviderName(entry.Name)
		idKind := fmt.Sprintf("openai-compatibility:%s", providerName)

		response := openAICompatibilityWithAuthIndex{
			ServiceTierSettings: entry.ServiceTierSettings,
			Revision:            config.APICredentialRef{Value: &cfg.OpenAICompatibility[i]}.Revision(),
			APIManagement:       entry.APIManagement,
			RequestRetry:        entry.RequestRetry,
			RequestScopedErrors: entry.RequestScopedErrors,
			Name:                entry.Name,
			Priority:            entry.Priority,
			Disabled:            entry.Disabled,
			Prefix:              entry.Prefix,
			BaseURL:             entry.BaseURL,
			Models:              entry.Models,
			Headers:             entry.Headers,
			AuthIndex:           "",
		}
		if len(entry.APIKeyEntries) == 0 {
			if !entry.Disabled {
				id, _ := idGen.Next(idKind, entry.BaseURL)
				response.AuthIndex = liveIndexByID[id]
				if entry.CredentialIndex != "" {
					response.AuthIndex = entry.CredentialIndex
				}
			}
		} else {
			response.APIKeyEntries = make([]openAICompatibilityAPIKeyWithAuthIndex, len(entry.APIKeyEntries))
			for j := range entry.APIKeyEntries {
				apiKeyEntry := entry.APIKeyEntries[j]
				rawProxyURL := apiKeyEntry.ProxyURL
				apiKeyEntry.ProxyURL = proxyutil.MaskProxyURL(apiKeyEntry.ProxyURL)
				authIndex := ""
				if !entry.Disabled {
					id, _ := idGen.Next(idKind, apiKeyEntry.APIKey, entry.BaseURL, rawProxyURL)
					authIndex = liveIndexByID[id]
					if apiKeyEntry.CredentialIndex != "" {
						authIndex = apiKeyEntry.CredentialIndex
					}
				}
				response.APIKeyEntries[j] = openAICompatibilityAPIKeyWithAuthIndex{
					Revision:                  revisions.Revision(config.APICredentialRef{Value: &cfg.OpenAICompatibility[i].APIKeyEntries[j], Parent: &cfg.OpenAICompatibility[i], KeyPosition: j}),
					OpenAICompatibilityAPIKey: apiKeyEntry,
					AuthIndex:                 authIndex,
				}
			}
		}
		out[i] = response
	}
	return out
}

func (view providerListSnapshot) xaiKeysWithAuthIndex() []xaiKeyWithAuthIndex {
	cfg, liveIndexByID := view.cfg, view.live
	if cfg == nil {
		return nil
	}

	idGen := synthesizer.NewStableIDGenerator()
	out := make([]xaiKeyWithAuthIndex, len(cfg.XAIKey))
	for i := range cfg.XAIKey {
		entry := cfg.XAIKey[i]
		authIndex := ""
		if key := strings.TrimSpace(entry.APIKey); key != "" {
			id, _ := idGen.Next("xai:apikey", key, entry.BaseURL)
			authIndex = liveIndexByID[id]
			if entry.CredentialIndex != "" {
				authIndex = entry.CredentialIndex
			}
		}
		entry.ProxyURL = proxyutil.MaskProxyURL(entry.ProxyURL)
		out[i] = xaiKeyWithAuthIndex{
			XAIKey:    entry,
			Revision:  config.APICredentialRef{Value: &cfg.XAIKey[i]}.Revision(),
			AuthIndex: authIndex,
		}
	}
	return out
}
