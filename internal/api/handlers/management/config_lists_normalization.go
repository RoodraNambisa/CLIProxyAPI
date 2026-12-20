package management

import (
	"fmt"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
)

func normalizeOpenAICompatibilityEntry(entry *config.OpenAICompatibility) {
	if entry == nil {
		return
	}
	// Trim base-url; empty base-url indicates provider should be removed by sanitization
	entry.BaseURL = strings.TrimSpace(entry.BaseURL)
	entry.Headers = config.NormalizeHeaders(entry.Headers)
	existing := make(map[string]struct{}, len(entry.APIKeyEntries))
	for i := range entry.APIKeyEntries {
		trimmed := strings.TrimSpace(entry.APIKeyEntries[i].APIKey)
		entry.APIKeyEntries[i].APIKey = trimmed
		if trimmed != "" {
			existing[trimmed] = struct{}{}
		}
	}
}

func applyProxyURLPatch(current string, incoming *string, replaceMasked bool) (string, error) {
	if incoming == nil {
		return current, nil
	}
	value := strings.TrimSpace(*incoming)
	if replaceMasked || !isMaskedProxyURL(value) {
		return value, nil
	}
	if !proxyutil.MaskedProxyURLMatches(value, current) {
		return "", fmt.Errorf("proxy-url must contain the complete proxy credential")
	}
	return current, nil
}

func sliceContainsMaskedProxyURL[T any](entries []T, proxyURL func(T) string) bool {
	for _, entry := range entries {
		if isMaskedProxyURL(proxyURL(entry)) {
			return true
		}
	}
	return false
}

func restoreMaskedProxyURLs[T any](incoming, current []T, identity func(T) string, proxyURL func(*T) *string, replaceMasked bool) error {
	if replaceMasked {
		return nil
	}
	used := make([]bool, len(current))
	for incomingIndex := range incoming {
		incomingURL := proxyURL(&incoming[incomingIndex])
		if incomingURL == nil || !isMaskedProxyURL(*incomingURL) {
			continue
		}
		incomingIdentity := identity(incoming[incomingIndex])
		matched := -1
		matchedRawURL := ""
		for currentIndex := range current {
			if used[currentIndex] || identity(current[currentIndex]) != incomingIdentity {
				continue
			}
			currentURL := proxyURL(&current[currentIndex])
			if currentURL == nil || !proxyutil.MaskedProxyURLMatches(*incomingURL, *currentURL) {
				continue
			}
			if matched >= 0 && *currentURL != matchedRawURL {
				return fmt.Errorf("proxy-url is ambiguous; submit the complete proxy credential")
			}
			if matched < 0 {
				matched = currentIndex
				matchedRawURL = *currentURL
			}
		}
		if matched < 0 {
			return fmt.Errorf("proxy-url must contain the complete proxy credential")
		}
		used[matched] = true
		*incomingURL = *proxyURL(&current[matched])
	}
	return nil
}

func restoreMaskedOpenAICompatibilityProxyURLs(incoming, current []config.OpenAICompatibility, replaceMasked bool) error {
	if replaceMasked {
		return nil
	}
	usedProviders := make([]bool, len(current))
	for providerIndex := range incoming {
		if !sliceContainsMaskedProxyURL(incoming[providerIndex].APIKeyEntries, func(key config.OpenAICompatibilityAPIKey) string { return key.ProxyURL }) {
			continue
		}
		matchedProvider := -1
		for currentIndex := range current {
			if usedProviders[currentIndex] || !strings.EqualFold(strings.TrimSpace(incoming[providerIndex].Name), strings.TrimSpace(current[currentIndex].Name)) {
				continue
			}
			if matchedProvider >= 0 {
				return fmt.Errorf("proxy-url is ambiguous; submit the complete proxy credential")
			}
			matchedProvider = currentIndex
		}
		if matchedProvider < 0 {
			return fmt.Errorf("proxy-url must contain the complete proxy credential")
		}
		if errRestore := restoreMaskedProxyURLs(
			incoming[providerIndex].APIKeyEntries,
			current[matchedProvider].APIKeyEntries,
			func(entry config.OpenAICompatibilityAPIKey) string { return entry.APIKey },
			func(entry *config.OpenAICompatibilityAPIKey) *string { return &entry.ProxyURL },
			false,
		); errRestore != nil {
			return errRestore
		}
		usedProviders[matchedProvider] = true
	}
	return nil
}

func replaceMaskedProxyRequested(c *gin.Context) bool {
	return c != nil && strings.EqualFold(strings.TrimSpace(c.Query("replace-masked-proxy")), "true")
}

func normalizedOpenAICompatibilityEntries(entries []config.OpenAICompatibility) []config.OpenAICompatibility {
	out := cloneOpenAICompatibilityEntries(entries)
	for i := range entries {
		normalizeOpenAICompatibilityEntry(&out[i])
	}
	return out
}

func cloneOpenAICompatibilityEntries(entries []config.OpenAICompatibility) []config.OpenAICompatibility {
	if len(entries) == 0 {
		return nil
	}
	out := make([]config.OpenAICompatibility, len(entries))
	for i := range entries {
		out[i] = entries[i]
		out[i].APIKeyEntries = append([]config.OpenAICompatibilityAPIKey(nil), entries[i].APIKeyEntries...)
		out[i].Models = append([]config.OpenAICompatibilityModel(nil), entries[i].Models...)
		if len(entries[i].Headers) > 0 {
			out[i].Headers = make(map[string]string, len(entries[i].Headers))
			for key, value := range entries[i].Headers {
				out[i].Headers[key] = value
			}
		}
	}
	return out
}

func normalizeClaudeKey(entry *config.ClaudeKey) {
	if entry == nil {
		return
	}
	entry.APIKey = strings.TrimSpace(entry.APIKey)
	entry.BaseURL = strings.TrimSpace(entry.BaseURL)
	entry.ProxyURL = strings.TrimSpace(entry.ProxyURL)
	entry.Headers = config.NormalizeHeaders(entry.Headers)
	entry.ExcludedModels = config.NormalizeExcludedModels(entry.ExcludedModels)
	if len(entry.Models) == 0 {
		return
	}
	normalized := make([]config.ClaudeModel, 0, len(entry.Models))
	for i := range entry.Models {
		model := entry.Models[i]
		model.Name = strings.TrimSpace(model.Name)
		model.Alias = strings.TrimSpace(model.Alias)
		if model.Name == "" && model.Alias == "" {
			continue
		}
		normalized = append(normalized, model)
	}
	entry.Models = normalized
}

func normalizeCodexKey(entry *config.CodexKey) {
	if entry == nil {
		return
	}
	entry.APIKey = strings.TrimSpace(entry.APIKey)
	entry.Prefix = strings.TrimSpace(entry.Prefix)
	entry.BaseURL = strings.TrimSpace(entry.BaseURL)
	entry.ProxyURL = strings.TrimSpace(entry.ProxyURL)
	entry.Headers = config.NormalizeHeaders(entry.Headers)
	entry.ExcludedModels = config.NormalizeExcludedModels(entry.ExcludedModels)
	if len(entry.Models) == 0 {
		return
	}
	normalized := make([]config.CodexModel, 0, len(entry.Models))
	for i := range entry.Models {
		model := entry.Models[i]
		model.Name = strings.TrimSpace(model.Name)
		model.Alias = strings.TrimSpace(model.Alias)
		if model.Name == "" && model.Alias == "" {
			continue
		}
		normalized = append(normalized, model)
	}
	entry.Models = normalized
}

func normalizeVertexCompatKey(entry *config.VertexCompatKey) {
	if entry == nil {
		return
	}
	entry.APIKey = strings.TrimSpace(entry.APIKey)
	entry.Prefix = strings.TrimSpace(entry.Prefix)
	entry.BaseURL = strings.TrimSpace(entry.BaseURL)
	entry.ProxyURL = strings.TrimSpace(entry.ProxyURL)
	entry.Headers = config.NormalizeHeaders(entry.Headers)
	entry.ExcludedModels = config.NormalizeExcludedModels(entry.ExcludedModels)
	if len(entry.Models) == 0 {
		return
	}
	normalized := make([]config.VertexCompatModel, 0, len(entry.Models))
	for i := range entry.Models {
		model := entry.Models[i]
		model.Name = strings.TrimSpace(model.Name)
		model.Alias = strings.TrimSpace(model.Alias)
		if model.Name == "" || model.Alias == "" {
			continue
		}
		normalized = append(normalized, model)
	}
	entry.Models = normalized
}

func sanitizedOAuthModelAlias(entries map[string][]config.OAuthModelAlias) map[string][]config.OAuthModelAlias {
	if len(entries) == 0 {
		return nil
	}
	copied := make(map[string][]config.OAuthModelAlias, len(entries))
	for channel, aliases := range entries {
		if len(aliases) == 0 {
			continue
		}
		copied[channel] = append([]config.OAuthModelAlias(nil), aliases...)
	}
	if len(copied) == 0 {
		return nil
	}
	cfg := config.Config{OAuthModelAlias: copied}
	cfg.SanitizeOAuthModelAlias()
	if len(cfg.OAuthModelAlias) == 0 {
		return nil
	}
	return cfg.OAuthModelAlias
}

func dropRetiredGeminiCLIConfigKey[T any](entries map[string]T) {
	for key := range entries {
		if strings.EqualFold(strings.TrimSpace(key), "gemini-cli") {
			delete(entries, key)
		}
	}
}
