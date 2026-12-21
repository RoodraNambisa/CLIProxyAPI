package management

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// openai-compatibility: []OpenAICompatibility
func (h *Handler) GetOpenAICompat(c *gin.Context) {
	c.JSON(200, gin.H{"openai-compatibility": h.providerList(c).openAICompatibilityWithAuthIndex()})
}
func (h *Handler) PutOpenAICompat(c *gin.Context) {
	data, err := c.GetRawData()
	if err != nil {
		c.JSON(400, gin.H{"error": "failed to read body"})
		return
	}
	var arr []config.OpenAICompatibility
	if err = json.Unmarshal(data, &arr); err != nil {
		var obj struct {
			Items []config.OpenAICompatibility `json:"items"`
		}
		if err2 := json.Unmarshal(data, &obj); err2 != nil || len(obj.Items) == 0 {
			c.JSON(400, gin.H{"error": "invalid body"})
			return
		}
		arr = obj.Items
	}
	filtered := make([]config.OpenAICompatibility, 0, len(arr))
	for i := range arr {
		normalizeOpenAICompatibilityEntry(&arr[i])
		if strings.TrimSpace(arr[i].BaseURL) != "" {
			filtered = append(filtered, arr[i])
		}
	}
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	if errRestore := restoreMaskedOpenAICompatibilityProxyURLs(filtered, h.settings.draft.OpenAICompatibility, replaceMaskedProxyRequested(c)); errRestore != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errRestore.Error()})
		return
	}
	previous := cloneOpenAICompatibilityEntries(h.settings.draft.OpenAICompatibility)
	h.settings.draft.OpenAICompatibility = filtered
	h.settings.draft.SanitizeOpenAICompatibility()
	if !h.persistLocked(c) {
		h.settings.draft.OpenAICompatibility = previous
	}
}
func (h *Handler) PatchOpenAICompat(c *gin.Context) {
	type openAICompatPatch struct {
		tierPatch
		RequestRetry        credentialRequestRetryPatch         `json:"request-retry"`
		RequestScopedErrors requestScopedErrorsPatch            `json:"request-scoped-errors"`
		Name                *string                             `json:"name"`
		Prefix              *string                             `json:"prefix"`
		Disabled            *bool                               `json:"disabled"`
		BaseURL             *string                             `json:"base-url"`
		APIKeyEntries       *[]config.OpenAICompatibilityAPIKey `json:"api-key-entries"`
		Models              *[]config.OpenAICompatibilityModel  `json:"models"`
		Headers             *map[string]string                  `json:"headers"`
	}
	var body struct {
		Name  *string            `json:"name"`
		Index *int               `json:"index"`
		Value *openAICompatPatch `json:"value"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || body.Value == nil {
		c.JSON(400, gin.H{"error": "invalid body"})
		return
	}

	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	targetIndex := -1
	if body.Index != nil && *body.Index >= 0 && *body.Index < len(h.settings.draft.OpenAICompatibility) {
		targetIndex = *body.Index
	}
	if targetIndex == -1 && body.Name != nil {
		match := strings.TrimSpace(*body.Name)
		matchCount := 0
		for i := range h.settings.draft.OpenAICompatibility {
			if h.settings.draft.OpenAICompatibility[i].Name == match {
				matchCount++
				targetIndex = i
			}
		}
		if matchCount > 1 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "multiple items match name; index is required"})
			return
		}
	}
	if targetIndex == -1 {
		c.JSON(404, gin.H{"error": "item not found"})
		return
	}

	previous := cloneOpenAICompatibilityEntries(h.settings.draft.OpenAICompatibility)
	entry := h.settings.draft.OpenAICompatibility[targetIndex]
	if err := body.Value.tierPatch.merge(&entry.ServiceTierSettings); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if body.Value.RequestRetry.set {
		entry.RequestRetry = body.Value.RequestRetry.value
	}
	if body.Value.RequestScopedErrors.set {
		entry.RequestScopedErrors = body.Value.RequestScopedErrors.value
	}
	if body.Value.Name != nil {
		entry.Name = strings.TrimSpace(*body.Value.Name)
	}
	if body.Value.Prefix != nil {
		entry.Prefix = strings.TrimSpace(*body.Value.Prefix)
	}
	if body.Value.Disabled != nil {
		entry.Disabled = *body.Value.Disabled
	}
	if body.Value.BaseURL != nil {
		trimmed := strings.TrimSpace(*body.Value.BaseURL)
		if trimmed == "" {
			h.settings.draft.OpenAICompatibility = append(h.settings.draft.OpenAICompatibility[:targetIndex], h.settings.draft.OpenAICompatibility[targetIndex+1:]...)
			h.settings.draft.SanitizeOpenAICompatibility()
			if !h.persistLocked(c) {
				h.settings.draft.OpenAICompatibility = previous
			}
			return
		}
		entry.BaseURL = trimmed
	}
	if body.Value.APIKeyEntries != nil {
		patchedEntries := append([]config.OpenAICompatibilityAPIKey(nil), (*body.Value.APIKeyEntries)...)
		if errRestore := restoreMaskedProxyURLs(
			patchedEntries,
			entry.APIKeyEntries,
			func(key config.OpenAICompatibilityAPIKey) string { return key.APIKey },
			func(key *config.OpenAICompatibilityAPIKey) *string { return &key.ProxyURL },
			replaceMaskedProxyRequested(c),
		); errRestore != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": errRestore.Error()})
			return
		}
		entry.APIKeyEntries = patchedEntries
	}
	if body.Value.Models != nil {
		entry.Models = append([]config.OpenAICompatibilityModel(nil), (*body.Value.Models)...)
	}
	if body.Value.Headers != nil {
		entry.Headers = config.NormalizeHeaders(*body.Value.Headers)
	}
	normalizeOpenAICompatibilityEntry(&entry)
	h.settings.draft.OpenAICompatibility[targetIndex] = entry
	h.settings.draft.SanitizeOpenAICompatibility()
	if !h.persistLocked(c) {
		h.settings.draft.OpenAICompatibility = previous
	}
}

func (h *Handler) DeleteOpenAICompat(c *gin.Context) {
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	previous := cloneOpenAICompatibilityEntries(h.settings.draft.OpenAICompatibility)
	if name := c.Query("name"); name != "" {
		matchCount := 0
		matchIndex := -1
		for index := range h.settings.draft.OpenAICompatibility {
			if h.settings.draft.OpenAICompatibility[index].Name == name {
				matchCount++
				matchIndex = index
			}
		}
		if matchCount == 0 {
			c.JSON(http.StatusNotFound, gin.H{"error": "item not found"})
			return
		}
		if matchCount > 1 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "multiple items match name; index is required"})
			return
		}
		out := make([]config.OpenAICompatibility, 0, len(h.settings.draft.OpenAICompatibility))
		out = append(out, h.settings.draft.OpenAICompatibility[:matchIndex]...)
		out = append(out, h.settings.draft.OpenAICompatibility[matchIndex+1:]...)
		h.settings.draft.OpenAICompatibility = out
		h.settings.draft.SanitizeOpenAICompatibility()
		if !h.persistLocked(c) {
			h.settings.draft.OpenAICompatibility = previous
		}
		return
	}
	if idxStr := c.Query("index"); idxStr != "" {
		var idx int
		_, err := fmt.Sscanf(idxStr, "%d", &idx)
		if err == nil && idx >= 0 && idx < len(h.settings.draft.OpenAICompatibility) {
			h.settings.draft.OpenAICompatibility = append(h.settings.draft.OpenAICompatibility[:idx], h.settings.draft.OpenAICompatibility[idx+1:]...)
			h.settings.draft.SanitizeOpenAICompatibility()
			if !h.persistLocked(c) {
				h.settings.draft.OpenAICompatibility = previous
			}
			return
		}
	}
	c.JSON(400, gin.H{"error": "missing name or index"})
}

// vertex-api-key: []VertexCompatKey
func (h *Handler) GetVertexCompatKeys(c *gin.Context) {
	c.JSON(200, gin.H{"vertex-api-key": h.providerList(c).vertexCompatKeysWithAuthIndex()})
}
func (h *Handler) PutVertexCompatKeys(c *gin.Context) {
	data, err := c.GetRawData()
	if err != nil {
		c.JSON(400, gin.H{"error": "failed to read body"})
		return
	}
	var arr []config.VertexCompatKey
	if err = json.Unmarshal(data, &arr); err != nil {
		var obj struct {
			Items []config.VertexCompatKey `json:"items"`
		}
		if err2 := json.Unmarshal(data, &obj); err2 != nil || len(obj.Items) == 0 {
			c.JSON(400, gin.H{"error": "invalid body"})
			return
		}
		arr = obj.Items
	}
	for i := range arr {
		normalizeVertexCompatKey(&arr[i])
		if arr[i].APIKey == "" {
			c.JSON(400, gin.H{"error": fmt.Sprintf("vertex-api-key[%d].api-key is required", i)})
			return
		}
	}
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	if errRestore := restoreMaskedProxyURLs(arr, h.settings.draft.VertexCompatAPIKey,
		func(entry config.VertexCompatKey) string { return entry.APIKey + "\x00" + entry.BaseURL },
		func(entry *config.VertexCompatKey) *string { return &entry.ProxyURL }, replaceMaskedProxyRequested(c)); errRestore != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errRestore.Error()})
		return
	}
	previous := append([]config.VertexCompatKey(nil), h.settings.draft.VertexCompatAPIKey...)
	h.settings.draft.VertexCompatAPIKey = append([]config.VertexCompatKey(nil), arr...)
	h.settings.draft.SanitizeVertexCompatKeys()
	if !h.persistLocked(c) {
		h.settings.draft.VertexCompatAPIKey = previous
	}
}
func (h *Handler) PatchVertexCompatKey(c *gin.Context) {
	type vertexCompatPatch struct {
		StreamFunctionCallArguments *bool                       `json:"stream-function-call-arguments"`
		Weight                      credentialWeightPatch       `json:"weight"`
		RequestRetry                credentialRequestRetryPatch `json:"request-retry"`
		RequestScopedErrors         requestScopedErrorsPatch    `json:"request-scoped-errors"`
		APIKey                      *string                     `json:"api-key"`
		Prefix                      *string                     `json:"prefix"`
		BaseURL                     *string                     `json:"base-url"`
		ProxyURL                    *string                     `json:"proxy-url"`
		Headers                     *map[string]string          `json:"headers"`
		Models                      *[]config.VertexCompatModel `json:"models"`
		ExcludedModels              *[]string                   `json:"excluded-models"`
	}
	var body struct {
		Index *int               `json:"index"`
		Match *string            `json:"match"`
		Value *vertexCompatPatch `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(400, gin.H{"error": "invalid body"})
		return
	}

	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	targetIndex := -1
	if body.Index != nil && *body.Index >= 0 && *body.Index < len(h.settings.draft.VertexCompatAPIKey) {
		targetIndex = *body.Index
	}
	if targetIndex == -1 && body.Match != nil {
		match := strings.TrimSpace(*body.Match)
		if match != "" {
			matchCount := 0
			for i := range h.settings.draft.VertexCompatAPIKey {
				if h.settings.draft.VertexCompatAPIKey[i].APIKey == match {
					matchCount++
					targetIndex = i
				}
			}
			if matchCount > 1 {
				c.JSON(http.StatusBadRequest, gin.H{"error": "multiple items match api-key; index is required"})
				return
			}
		}
	}
	if targetIndex == -1 {
		c.JSON(404, gin.H{"error": "item not found"})
		return
	}

	previous := append([]config.VertexCompatKey(nil), h.settings.draft.VertexCompatAPIKey...)
	entry := h.settings.draft.VertexCompatAPIKey[targetIndex]
	if body.Value.Weight.set {
		entry.Weight = body.Value.Weight.value
	}
	if body.Value.RequestRetry.set {
		entry.RequestRetry = body.Value.RequestRetry.value
	}
	if body.Value.RequestScopedErrors.set {
		entry.RequestScopedErrors = body.Value.RequestScopedErrors.value
	}
	if body.Value.StreamFunctionCallArguments != nil {
		entry.StreamFunctionCallArguments = *body.Value.StreamFunctionCallArguments
	}
	if body.Value.APIKey != nil {
		trimmed := strings.TrimSpace(*body.Value.APIKey)
		if trimmed == "" {
			h.settings.draft.VertexCompatAPIKey = append(h.settings.draft.VertexCompatAPIKey[:targetIndex], h.settings.draft.VertexCompatAPIKey[targetIndex+1:]...)
			h.settings.draft.SanitizeVertexCompatKeys()
			if !h.persistLocked(c) {
				h.settings.draft.VertexCompatAPIKey = previous
			}
			return
		}
		entry.APIKey = trimmed
	}
	if body.Value.Prefix != nil {
		entry.Prefix = strings.TrimSpace(*body.Value.Prefix)
	}
	if body.Value.BaseURL != nil {
		trimmed := strings.TrimSpace(*body.Value.BaseURL)
		if trimmed == "" {
			h.settings.draft.VertexCompatAPIKey = append(h.settings.draft.VertexCompatAPIKey[:targetIndex], h.settings.draft.VertexCompatAPIKey[targetIndex+1:]...)
			h.settings.draft.SanitizeVertexCompatKeys()
			if !h.persistLocked(c) {
				h.settings.draft.VertexCompatAPIKey = previous
			}
			return
		}
		entry.BaseURL = trimmed
	}
	if body.Value.ProxyURL != nil {
		proxyURL, errProxy := applyProxyURLPatch(entry.ProxyURL, body.Value.ProxyURL, replaceMaskedProxyRequested(c))
		if errProxy != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": errProxy.Error()})
			return
		}
		entry.ProxyURL = proxyURL
	}
	if body.Value.Headers != nil {
		entry.Headers = config.NormalizeHeaders(*body.Value.Headers)
	}
	if body.Value.Models != nil {
		entry.Models = append([]config.VertexCompatModel(nil), (*body.Value.Models)...)
	}
	if body.Value.ExcludedModels != nil {
		entry.ExcludedModels = config.NormalizeExcludedModels(*body.Value.ExcludedModels)
	}
	normalizeVertexCompatKey(&entry)
	h.settings.draft.VertexCompatAPIKey[targetIndex] = entry
	h.settings.draft.SanitizeVertexCompatKeys()
	if !h.persistLocked(c) {
		h.settings.draft.VertexCompatAPIKey = previous
	}
}

func (h *Handler) DeleteVertexCompatKey(c *gin.Context) {
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	previous := append([]config.VertexCompatKey(nil), h.settings.draft.VertexCompatAPIKey...)
	if val := strings.TrimSpace(c.Query("api-key")); val != "" {
		if baseRaw, okBase := c.GetQuery("base-url"); okBase {
			base := strings.TrimSpace(baseRaw)
			out := make([]config.VertexCompatKey, 0, len(h.settings.draft.VertexCompatAPIKey))
			for _, v := range h.settings.draft.VertexCompatAPIKey {
				if strings.TrimSpace(v.APIKey) == val && strings.TrimSpace(v.BaseURL) == base {
					continue
				}
				out = append(out, v)
			}
			h.settings.draft.VertexCompatAPIKey = out
			h.settings.draft.SanitizeVertexCompatKeys()
			if !h.persistLocked(c) {
				h.settings.draft.VertexCompatAPIKey = previous
			}
			return
		}

		matchIndex := -1
		matchCount := 0
		for i := range h.settings.draft.VertexCompatAPIKey {
			if strings.TrimSpace(h.settings.draft.VertexCompatAPIKey[i].APIKey) == val {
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
			h.settings.draft.VertexCompatAPIKey = append(h.settings.draft.VertexCompatAPIKey[:matchIndex], h.settings.draft.VertexCompatAPIKey[matchIndex+1:]...)
		}
		h.settings.draft.SanitizeVertexCompatKeys()
		if !h.persistLocked(c) {
			h.settings.draft.VertexCompatAPIKey = previous
		}
		return
	}
	if idxStr := c.Query("index"); idxStr != "" {
		var idx int
		_, errScan := fmt.Sscanf(idxStr, "%d", &idx)
		if errScan == nil && idx >= 0 && idx < len(h.settings.draft.VertexCompatAPIKey) {
			h.settings.draft.VertexCompatAPIKey = append(h.settings.draft.VertexCompatAPIKey[:idx], h.settings.draft.VertexCompatAPIKey[idx+1:]...)
			h.settings.draft.SanitizeVertexCompatKeys()
			if !h.persistLocked(c) {
				h.settings.draft.VertexCompatAPIKey = previous
			}
			return
		}
	}
	c.JSON(400, gin.H{"error": "missing api-key or index"})
}
