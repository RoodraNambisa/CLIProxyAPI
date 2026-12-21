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
func (h ProviderKeysEndpoints) GetOpenAICompat(c *gin.Context) {
	c.JSON(200, gin.H{"openai-compatibility": h.providerList(c).openAICompatibilityWithAuthIndex()})
}
func (h ProviderKeysEndpoints) PutOpenAICompat(c *gin.Context) {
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
	h.change(c, func(candidate *config.Config) bool {
		if errRestore := restoreMaskedOpenAICompatibilityProxyURLs(filtered, candidate.OpenAICompatibility, replaceMaskedProxyRequested(c)); errRestore != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": errRestore.Error()})
			return false
		}
		candidate.OpenAICompatibility = filtered
		candidate.SanitizeOpenAICompatibility()
		return true
	})
}
func (h ProviderKeysEndpoints) PatchOpenAICompat(c *gin.Context) {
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

	h.change(c, func(candidate *config.Config) bool {
		targetIndex := -1
		if body.Index != nil && *body.Index >= 0 && *body.Index < len(candidate.OpenAICompatibility) {
			targetIndex = *body.Index
		}
		if targetIndex == -1 && body.Name != nil {
			match := strings.TrimSpace(*body.Name)
			matchCount := 0
			for i := range candidate.OpenAICompatibility {
				if candidate.OpenAICompatibility[i].Name == match {
					matchCount++
					targetIndex = i
				}
			}
			if matchCount > 1 {
				c.JSON(http.StatusBadRequest, gin.H{"error": "multiple items match name; index is required"})
				return false
			}
		}
		if targetIndex == -1 {
			c.JSON(404, gin.H{"error": "item not found"})
			return false
		}

		entry := candidate.OpenAICompatibility[targetIndex]
		if err := body.Value.tierPatch.merge(&entry.ServiceTierSettings); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return false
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
				candidate.OpenAICompatibility = append(candidate.OpenAICompatibility[:targetIndex], candidate.OpenAICompatibility[targetIndex+1:]...)
				candidate.SanitizeOpenAICompatibility()
				return true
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
				return false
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
		candidate.OpenAICompatibility[targetIndex] = entry
		candidate.SanitizeOpenAICompatibility()
		return true
	})
}

func (h ProviderKeysEndpoints) DeleteOpenAICompat(c *gin.Context) {
	h.change(c, func(candidate *config.Config) bool {
		if name := c.Query("name"); name != "" {
			matchCount := 0
			matchIndex := -1
			for index := range candidate.OpenAICompatibility {
				if candidate.OpenAICompatibility[index].Name == name {
					matchCount++
					matchIndex = index
				}
			}
			if matchCount == 0 {
				c.JSON(http.StatusNotFound, gin.H{"error": "item not found"})
				return false
			}
			if matchCount > 1 {
				c.JSON(http.StatusBadRequest, gin.H{"error": "multiple items match name; index is required"})
				return false
			}
			out := make([]config.OpenAICompatibility, 0, len(candidate.OpenAICompatibility))
			out = append(out, candidate.OpenAICompatibility[:matchIndex]...)
			out = append(out, candidate.OpenAICompatibility[matchIndex+1:]...)
			candidate.OpenAICompatibility = out
			candidate.SanitizeOpenAICompatibility()
			return true
		}
		if idxStr := c.Query("index"); idxStr != "" {
			var idx int
			_, err := fmt.Sscanf(idxStr, "%d", &idx)
			if err == nil && idx >= 0 && idx < len(candidate.OpenAICompatibility) {
				candidate.OpenAICompatibility = append(candidate.OpenAICompatibility[:idx], candidate.OpenAICompatibility[idx+1:]...)
				candidate.SanitizeOpenAICompatibility()
				return true
			}
		}
		c.JSON(400, gin.H{"error": "missing name or index"})
		return false
	})
}

// vertex-api-key: []VertexCompatKey
func (h ProviderKeysEndpoints) GetVertexCompatKeys(c *gin.Context) {
	c.JSON(200, gin.H{"vertex-api-key": h.providerList(c).vertexCompatKeysWithAuthIndex()})
}
func (h ProviderKeysEndpoints) PutVertexCompatKeys(c *gin.Context) {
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
	h.change(c, func(candidate *config.Config) bool {
		if errRestore := restoreMaskedProxyURLs(arr, candidate.VertexCompatAPIKey,
			func(entry config.VertexCompatKey) string { return entry.APIKey + "\x00" + entry.BaseURL },
			func(entry *config.VertexCompatKey) *string { return &entry.ProxyURL }, replaceMaskedProxyRequested(c)); errRestore != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": errRestore.Error()})
			return false
		}
		candidate.VertexCompatAPIKey = append([]config.VertexCompatKey(nil), arr...)
		candidate.SanitizeVertexCompatKeys()
		return true
	})
}
func (h ProviderKeysEndpoints) PatchVertexCompatKey(c *gin.Context) {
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

	h.change(c, func(candidate *config.Config) bool {
		targetIndex := -1
		if body.Index != nil && *body.Index >= 0 && *body.Index < len(candidate.VertexCompatAPIKey) {
			targetIndex = *body.Index
		}
		if targetIndex == -1 && body.Match != nil {
			match := strings.TrimSpace(*body.Match)
			if match != "" {
				matchCount := 0
				for i := range candidate.VertexCompatAPIKey {
					if candidate.VertexCompatAPIKey[i].APIKey == match {
						matchCount++
						targetIndex = i
					}
				}
				if matchCount > 1 {
					c.JSON(http.StatusBadRequest, gin.H{"error": "multiple items match api-key; index is required"})
					return false
				}
			}
		}
		if targetIndex == -1 {
			c.JSON(404, gin.H{"error": "item not found"})
			return false
		}

		entry := candidate.VertexCompatAPIKey[targetIndex]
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
				candidate.VertexCompatAPIKey = append(candidate.VertexCompatAPIKey[:targetIndex], candidate.VertexCompatAPIKey[targetIndex+1:]...)
				candidate.SanitizeVertexCompatKeys()
				return true
			}
			entry.APIKey = trimmed
		}
		if body.Value.Prefix != nil {
			entry.Prefix = strings.TrimSpace(*body.Value.Prefix)
		}
		if body.Value.BaseURL != nil {
			trimmed := strings.TrimSpace(*body.Value.BaseURL)
			if trimmed == "" {
				candidate.VertexCompatAPIKey = append(candidate.VertexCompatAPIKey[:targetIndex], candidate.VertexCompatAPIKey[targetIndex+1:]...)
				candidate.SanitizeVertexCompatKeys()
				return true
			}
			entry.BaseURL = trimmed
		}
		if body.Value.ProxyURL != nil {
			proxyURL, errProxy := applyProxyURLPatch(entry.ProxyURL, body.Value.ProxyURL, replaceMaskedProxyRequested(c))
			if errProxy != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": errProxy.Error()})
				return false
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
		candidate.VertexCompatAPIKey[targetIndex] = entry
		candidate.SanitizeVertexCompatKeys()
		return true
	})
}

func (h ProviderKeysEndpoints) DeleteVertexCompatKey(c *gin.Context) {
	h.change(c, func(candidate *config.Config) bool {
		if val := strings.TrimSpace(c.Query("api-key")); val != "" {
			if baseRaw, okBase := c.GetQuery("base-url"); okBase {
				base := strings.TrimSpace(baseRaw)
				out := make([]config.VertexCompatKey, 0, len(candidate.VertexCompatAPIKey))
				for _, v := range candidate.VertexCompatAPIKey {
					if strings.TrimSpace(v.APIKey) == val && strings.TrimSpace(v.BaseURL) == base {
						continue
					}
					out = append(out, v)
				}
				candidate.VertexCompatAPIKey = out
				candidate.SanitizeVertexCompatKeys()
				return true
			}

			matchIndex := -1
			matchCount := 0
			for i := range candidate.VertexCompatAPIKey {
				if strings.TrimSpace(candidate.VertexCompatAPIKey[i].APIKey) == val {
					matchCount++
					if matchIndex == -1 {
						matchIndex = i
					}
				}
			}
			if matchCount > 1 {
				c.JSON(400, gin.H{"error": "multiple items match api-key; base-url is required"})
				return false
			}
			if matchIndex != -1 {
				candidate.VertexCompatAPIKey = append(candidate.VertexCompatAPIKey[:matchIndex], candidate.VertexCompatAPIKey[matchIndex+1:]...)
			}
			candidate.SanitizeVertexCompatKeys()
			return true
		}
		if idxStr := c.Query("index"); idxStr != "" {
			var idx int
			_, errScan := fmt.Sscanf(idxStr, "%d", &idx)
			if errScan == nil && idx >= 0 && idx < len(candidate.VertexCompatAPIKey) {
				candidate.VertexCompatAPIKey = append(candidate.VertexCompatAPIKey[:idx], candidate.VertexCompatAPIKey[idx+1:]...)
				candidate.SanitizeVertexCompatKeys()
				return true
			}
		}
		c.JSON(400, gin.H{"error": "missing api-key or index"})
		return false
	})
}
