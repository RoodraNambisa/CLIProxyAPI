package management

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// codex-api-key: []CodexKey
func (h *Handler) GetCodexKeys(c *gin.Context) {
	c.JSON(200, gin.H{"codex-api-key": h.providerList(c).codexKeysWithAuthIndex()})
}
func (h *Handler) PutCodexKeys(c *gin.Context) {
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
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	if errRestore := restoreMaskedProxyURLs(filtered, h.settings.draft.CodexKey,
		func(entry config.CodexKey) string { return entry.APIKey + "\x00" + entry.BaseURL },
		func(entry *config.CodexKey) *string { return &entry.ProxyURL }, replaceMaskedProxyRequested(c)); errRestore != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errRestore.Error()})
		return
	}
	previous := append([]config.CodexKey(nil), h.settings.draft.CodexKey...)
	h.settings.draft.CodexKey = filtered
	h.settings.draft.SanitizeCodexKeys()
	if !h.persistLocked(c) {
		h.settings.draft.CodexKey = previous
	}
}
func (h *Handler) PatchCodexKey(c *gin.Context) {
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

	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	targetIndex := -1
	if body.Index != nil && *body.Index >= 0 && *body.Index < len(h.settings.draft.CodexKey) {
		targetIndex = *body.Index
	}
	if targetIndex == -1 && body.Match != nil {
		match := strings.TrimSpace(*body.Match)
		matchCount := 0
		for i := range h.settings.draft.CodexKey {
			if h.settings.draft.CodexKey[i].APIKey == match {
				matchCount++
				targetIndex = i
			}
		}
		if matchCount > 1 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "multiple items match api-key; index is required"})
			return
		}
	}
	if targetIndex == -1 {
		c.JSON(404, gin.H{"error": "item not found"})
		return
	}

	previous := append([]config.CodexKey(nil), h.settings.draft.CodexKey...)
	entry := h.settings.draft.CodexKey[targetIndex]
	if err := body.Value.tierPatch.merge(&entry.ServiceTierSettings); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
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
			h.settings.draft.CodexKey = append(h.settings.draft.CodexKey[:targetIndex], h.settings.draft.CodexKey[targetIndex+1:]...)
			h.settings.draft.SanitizeCodexKeys()
			if !h.persistLocked(c) {
				h.settings.draft.CodexKey = previous
			}
			return
		}
		entry.BaseURL = trimmed
	}
	if body.Value.ProxyRegion != nil {
		if err := body.Value.ProxyRegion.Validate(); err != nil {
			c.JSON(400, gin.H{"error": err.Error()})
			return
		}
		entry.ProxyRegion = *body.Value.ProxyRegion
	}
	if body.Value.ProxyURL != nil {
		proxyURL, errProxy := applyProxyURLPatch(entry.ProxyURL, body.Value.ProxyURL, replaceMaskedProxyRequested(c))
		if errProxy != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": errProxy.Error()})
			return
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
			return
		}
		entry.Headers = config.NormalizeHeaders(*body.Value.Headers)
	}
	if body.Value.ExcludedModels != nil {
		entry.ExcludedModels = config.NormalizeExcludedModels(*body.Value.ExcludedModels)
	}
	normalizeCodexKey(&entry)
	h.settings.draft.CodexKey[targetIndex] = entry
	h.settings.draft.SanitizeCodexKeys()
	if !h.persistLocked(c) {
		h.settings.draft.CodexKey = previous
	}
}

func (h *Handler) DeleteCodexKey(c *gin.Context) {
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	previous := append([]config.CodexKey(nil), h.settings.draft.CodexKey...)
	if val := strings.TrimSpace(c.Query("api-key")); val != "" {
		if baseRaw, okBase := c.GetQuery("base-url"); okBase {
			base := strings.TrimSpace(baseRaw)
			out := make([]config.CodexKey, 0, len(h.settings.draft.CodexKey))
			for _, v := range h.settings.draft.CodexKey {
				if strings.TrimSpace(v.APIKey) == val && strings.TrimSpace(v.BaseURL) == base {
					continue
				}
				out = append(out, v)
			}
			h.settings.draft.CodexKey = out
			h.settings.draft.SanitizeCodexKeys()
			if !h.persistLocked(c) {
				h.settings.draft.CodexKey = previous
			}
			return
		}

		matchIndex := -1
		matchCount := 0
		for i := range h.settings.draft.CodexKey {
			if strings.TrimSpace(h.settings.draft.CodexKey[i].APIKey) == val {
				matchCount++
				if matchIndex == -1 {
					matchIndex = i
				}
			}
		}
		if matchCount > 1 {
			c.JSON(400, gin.H{"error": "multiple items match api-key; base-url is required"})
			return
		}
		if matchIndex != -1 {
			h.settings.draft.CodexKey = append(h.settings.draft.CodexKey[:matchIndex], h.settings.draft.CodexKey[matchIndex+1:]...)
		}
		h.settings.draft.SanitizeCodexKeys()
		if !h.persistLocked(c) {
			h.settings.draft.CodexKey = previous
		}
		return
	}
	if idxStr := c.Query("index"); idxStr != "" {
		var idx int
		_, err := fmt.Sscanf(idxStr, "%d", &idx)
		if err == nil && idx >= 0 && idx < len(h.settings.draft.CodexKey) {
			h.settings.draft.CodexKey = append(h.settings.draft.CodexKey[:idx], h.settings.draft.CodexKey[idx+1:]...)
			h.settings.draft.SanitizeCodexKeys()
			if !h.persistLocked(c) {
				h.settings.draft.CodexKey = previous
			}
			return
		}
	}
	c.JSON(400, gin.H{"error": "missing api-key or index"})
}
