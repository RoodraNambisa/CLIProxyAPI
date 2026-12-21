package management

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/credentialedit"
)

// codex-api-key: []CodexKey
func (h ProviderKeysEndpoints) GetCodexKeys(c *gin.Context) {
	c.JSON(200, gin.H{"codex-api-key": h.providerList(c).codexKeysWithAuthIndex()})
}
func (h ProviderKeysEndpoints) PutCodexKeys(c *gin.Context) {
	data, err := c.GetRawData()
	if err != nil {
		c.JSON(400, gin.H{"error": "failed to read body"})
		return
	}
	var arr []config.CodexKey
	if err = json.Unmarshal(data, &arr); err != nil {
		var obj struct {
			Items []config.CodexKey `json:"items"`
		}
		if err2 := json.Unmarshal(data, &obj); err2 != nil || len(obj.Items) == 0 {
			c.JSON(400, gin.H{"error": "invalid body"})
			return
		}
		arr = obj.Items
	}
	// Filter out codex entries with empty base-url (treat as removed)
	filtered := make([]config.CodexKey, 0, len(arr))
	for i := range arr {
		entry := arr[i]
		if errValidate := validateUserAgentHeader(entry.Headers); errValidate != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": errValidate.Error()})
			return
		}
		normalizeCodexKey(&entry)
		if entry.BaseURL == "" {
			continue
		}
		filtered = append(filtered, entry)
	}
	h.change(c, func(candidate *config.Config) bool {
		if errRestore := restoreMaskedProxyURLs(filtered, candidate.CodexKey,
			func(entry config.CodexKey) string { return entry.APIKey + "\x00" + entry.BaseURL },
			func(entry *config.CodexKey) *string { return &entry.ProxyURL }, replaceMaskedProxyRequested(c)); errRestore != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": errRestore.Error()})
			return false
		}
		candidate.CodexKey = filtered
		candidate.SanitizeCodexKeys()
		return true
	})
}
func (h ProviderKeysEndpoints) PatchCodexKey(c *gin.Context) {
	type codexKeyPatch struct {
		tierPatch
		Weight                 credentialWeightPatch       `json:"weight"`
		RequestRetry           credentialRequestRetryPatch `json:"request-retry"`
		RequestScopedErrors    requestScopedErrorsPatch    `json:"request-scoped-errors"`
		APIKey                 *string                     `json:"api-key"`
		Prefix                 *string                     `json:"prefix"`
		BaseURL                *string                     `json:"base-url"`
		ProxyRegion            *config.ProxyRegionConfig   `json:"proxy-region"`
		ProxyURL               *string                     `json:"proxy-url"`
		Models                 *[]config.CodexModel        `json:"models"`
		DisableImageGeneration codexImageGenerationPatch   `json:"disable-image-generation"`
		AlphaSearch            *bool                       `json:"alpha-search"`
		Headers                *map[string]string          `json:"headers"`
		ExcludedModels         *[]string                   `json:"excluded-models"`
	}
	var body struct {
		Index *int           `json:"index"`
		Match *string        `json:"match"`
		Value *codexKeyPatch `json:"value"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || body.Value == nil {
		c.JSON(400, gin.H{"error": "invalid body"})
		return
	}

	h.change(c, func(candidate *config.Config) bool {
		targetIndex := -1
		if body.Index != nil && *body.Index >= 0 && *body.Index < len(candidate.CodexKey) {
			targetIndex = *body.Index
		}
		if targetIndex == -1 && body.Match != nil {
			match := strings.TrimSpace(*body.Match)
			matchCount := 0
			for i := range candidate.CodexKey {
				if candidate.CodexKey[i].APIKey == match {
					matchCount++
					targetIndex = i
				}
			}
			if matchCount > 1 {
				c.JSON(http.StatusBadRequest, gin.H{"error": "multiple items match api-key; index is required"})
				return false
			}
		}
		if targetIndex == -1 {
			c.JSON(404, gin.H{"error": "item not found"})
			return false
		}

		entry := candidate.CodexKey[targetIndex]
		if err := body.Value.tierPatch.merge(&entry.ServiceTierSettings); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return false
		}
		if body.Value.Weight.set {
			entry.Weight = body.Value.Weight.value
		}
		if body.Value.RequestRetry.set {
			entry.RequestRetry = body.Value.RequestRetry.value
		}
		if body.Value.RequestScopedErrors.set {
			entry.RequestScopedErrors = body.Value.RequestScopedErrors.value
		}
		if body.Value.APIKey != nil {
			entry.APIKey = strings.TrimSpace(*body.Value.APIKey)
		}
		if body.Value.Prefix != nil {
			entry.Prefix = strings.TrimSpace(*body.Value.Prefix)
		}
		if body.Value.BaseURL != nil {
			trimmed := strings.TrimSpace(*body.Value.BaseURL)
			if trimmed == "" {
				candidate.CodexKey = append(candidate.CodexKey[:targetIndex], candidate.CodexKey[targetIndex+1:]...)
				candidate.SanitizeCodexKeys()
				return true
			}
			entry.BaseURL = trimmed
		}
		if body.Value.ProxyRegion != nil {
			if err := body.Value.ProxyRegion.Validate(); err != nil {
				c.JSON(400, gin.H{"error": err.Error()})
				return false
			}
			entry.ProxyRegion = *body.Value.ProxyRegion
		}
		if body.Value.ProxyURL != nil {
			proxyURL, errProxy := applyProxyURLPatch(entry.ProxyURL, body.Value.ProxyURL, replaceMaskedProxyRequested(c))
			if errProxy != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": errProxy.Error()})
				return false
			}
			entry.ProxyURL = proxyURL
		}
		if body.Value.Models != nil {
			entry.Models = append([]config.CodexModel(nil), (*body.Value.Models)...)
		}
		if body.Value.DisableImageGeneration.set {
			entry.DisableImageGeneration = body.Value.DisableImageGeneration.value
		}
		if body.Value.AlphaSearch != nil {
			entry.AlphaSearch = *body.Value.AlphaSearch
		}
		if body.Value.Headers != nil {
			if errValidate := validateUserAgentHeader(*body.Value.Headers); errValidate != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": errValidate.Error()})
				return false
			}
			entry.Headers = config.NormalizeHeaders(*body.Value.Headers)
		}
		if body.Value.ExcludedModels != nil {
			entry.ExcludedModels = config.NormalizeExcludedModels(*body.Value.ExcludedModels)
		}
		normalizeCodexKey(&entry)
		candidate.CodexKey[targetIndex] = entry
		candidate.SanitizeCodexKeys()
		return true
	})
}

func (h ProviderKeysEndpoints) DeleteCodexKey(c *gin.Context) {
	target := providerKeyTarget(c)
	h.change(c, func(candidate *config.Config) bool {
		err := credentialedit.RemoveKey(&candidate.CodexKey, target, func(item *config.CodexKey) (string, string) { return item.APIKey, item.BaseURL })
		if !allowProviderDelete(c, err, ignoreMissingKey) {
			return false
		}
		candidate.SanitizeCodexKeys()
		return true
	})
}
