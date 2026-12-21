package management

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// gemini-api-key: []GeminiKey
func (h ProviderKeysEndpoints) GetGeminiKeys(c *gin.Context) {
	c.JSON(200, gin.H{"gemini-api-key": h.providerList(c).geminiKeysWithAuthIndex()})
}
func (h ProviderKeysEndpoints) PutGeminiKeys(c *gin.Context) {
	data, err := c.GetRawData()
	if err != nil {
		c.JSON(400, gin.H{"error": "failed to read body"})
		return
	}
	var arr []config.GeminiKey
	if err = json.Unmarshal(data, &arr); err != nil {
		var obj struct {
			Items []config.GeminiKey `json:"items"`
		}
		if err2 := json.Unmarshal(data, &obj); err2 != nil || len(obj.Items) == 0 {
			c.JSON(400, gin.H{"error": "invalid body"})
			return
		}
		arr = obj.Items
	}
	h.change(c, func(candidate *config.Config) bool {
		if errRestore := restoreMaskedProxyURLs(arr, candidate.GeminiKey,
			func(entry config.GeminiKey) string { return entry.APIKey + "\x00" + entry.BaseURL },
			func(entry *config.GeminiKey) *string { return &entry.ProxyURL }, replaceMaskedProxyRequested(c)); errRestore != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": errRestore.Error()})
			return false
		}
		candidate.GeminiKey = append([]config.GeminiKey(nil), arr...)
		candidate.SanitizeGeminiKeys()
		return true
	})
}
func (h ProviderKeysEndpoints) PatchGeminiKey(c *gin.Context) {
	type geminiKeyPatch struct {
		Weight              credentialWeightPatch       `json:"weight"`
		RequestRetry        credentialRequestRetryPatch `json:"request-retry"`
		RequestScopedErrors requestScopedErrorsPatch    `json:"request-scoped-errors"`
		APIKey              *string                     `json:"api-key"`
		Prefix              *string                     `json:"prefix"`
		BaseURL             *string                     `json:"base-url"`
		ProxyURL            *string                     `json:"proxy-url"`
		Headers             *map[string]string          `json:"headers"`
		Models              *[]config.GeminiModel       `json:"models"`
		ExcludedModels      *[]string                   `json:"excluded-models"`
	}
	var body struct {
		Index *int            `json:"index"`
		Match *string         `json:"match"`
		Value *geminiKeyPatch `json:"value"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || body.Value == nil {
		c.JSON(400, gin.H{"error": "invalid body"})
		return
	}

	h.change(c, func(candidate *config.Config) bool {
		targetIndex := -1
		if body.Index != nil && *body.Index >= 0 && *body.Index < len(candidate.GeminiKey) {
			targetIndex = *body.Index
		}
		if targetIndex == -1 && body.Match != nil {
			match := strings.TrimSpace(*body.Match)
			if match != "" {
				matchCount := 0
				for i := range candidate.GeminiKey {
					if candidate.GeminiKey[i].APIKey == match {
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

		entry := candidate.GeminiKey[targetIndex]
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
			trimmed := strings.TrimSpace(*body.Value.APIKey)
			if trimmed == "" {
				candidate.GeminiKey = append(candidate.GeminiKey[:targetIndex], candidate.GeminiKey[targetIndex+1:]...)
				candidate.SanitizeGeminiKeys()
				return true
			}
			entry.APIKey = trimmed
		}
		if body.Value.Prefix != nil {
			entry.Prefix = strings.TrimSpace(*body.Value.Prefix)
		}
		if body.Value.BaseURL != nil {
			entry.BaseURL = strings.TrimSpace(*body.Value.BaseURL)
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
		if body.Value.ExcludedModels != nil {
			entry.ExcludedModels = config.NormalizeExcludedModels(*body.Value.ExcludedModels)
		}
		if body.Value.Models != nil {
			entry.Models = append([]config.GeminiModel(nil), (*body.Value.Models)...)
		}
		candidate.GeminiKey[targetIndex] = entry
		candidate.SanitizeGeminiKeys()
		return true
	})
}

func (h ProviderKeysEndpoints) DeleteGeminiKey(c *gin.Context) {
	h.change(c, func(candidate *config.Config) bool {
		if val := strings.TrimSpace(c.Query("api-key")); val != "" {
			if baseRaw, okBase := c.GetQuery("base-url"); okBase {
				base := strings.TrimSpace(baseRaw)
				out := make([]config.GeminiKey, 0, len(candidate.GeminiKey))
				for _, v := range candidate.GeminiKey {
					if strings.TrimSpace(v.APIKey) == val && strings.TrimSpace(v.BaseURL) == base {
						continue
					}
					out = append(out, v)
				}
				if len(out) != len(candidate.GeminiKey) {
					candidate.GeminiKey = out
					candidate.SanitizeGeminiKeys()
					return true
				} else {
					c.JSON(404, gin.H{"error": "item not found"})
				}
				return false
			}

			matchIndex := -1
			matchCount := 0
			for i := range candidate.GeminiKey {
				if strings.TrimSpace(candidate.GeminiKey[i].APIKey) == val {
					matchCount++
					if matchIndex == -1 {
						matchIndex = i
					}
				}
			}
			if matchCount == 0 {
				c.JSON(404, gin.H{"error": "item not found"})
				return false
			}
			if matchCount > 1 {
				c.JSON(400, gin.H{"error": "multiple items match api-key; base-url is required"})
				return false
			}
			candidate.GeminiKey = append(candidate.GeminiKey[:matchIndex], candidate.GeminiKey[matchIndex+1:]...)
			candidate.SanitizeGeminiKeys()
			return true
		}
		if idxStr := c.Query("index"); idxStr != "" {
			var idx int
			if _, err := fmt.Sscanf(idxStr, "%d", &idx); err == nil && idx >= 0 && idx < len(candidate.GeminiKey) {
				candidate.GeminiKey = append(candidate.GeminiKey[:idx], candidate.GeminiKey[idx+1:]...)
				candidate.SanitizeGeminiKeys()
				return true
			}
		}
		c.JSON(400, gin.H{"error": "missing api-key or index"})
		return false
	})
}

// interactions-api-key: []GeminiKey
func (h ProviderKeysEndpoints) GetInteractionsKeys(c *gin.Context) {
	c.JSON(200, gin.H{"interactions-api-key": h.providerList(c).interactionsKeysWithAuthIndex()})
}

func (h ProviderKeysEndpoints) PutInteractionsKeys(c *gin.Context) {
	data, errRead := c.GetRawData()
	if errRead != nil {
		c.JSON(400, gin.H{"error": "failed to read body"})
		return
	}
	var arr []config.GeminiKey
	if errUnmarshal := json.Unmarshal(data, &arr); errUnmarshal != nil {
		var obj struct {
			Items *[]config.GeminiKey `json:"items"`
		}
		if errObjUnmarshal := json.Unmarshal(data, &obj); errObjUnmarshal != nil || obj.Items == nil {
			c.JSON(400, gin.H{"error": "invalid body"})
			return
		}
		arr = append([]config.GeminiKey(nil), (*obj.Items)...)
	}
	h.change(c, func(candidate *config.Config) bool {
		if errRestore := restoreMaskedProxyURLs(arr, candidate.InteractionsKey,
			func(entry config.GeminiKey) string { return entry.APIKey + "\x00" + entry.BaseURL },
			func(entry *config.GeminiKey) *string { return &entry.ProxyURL }, replaceMaskedProxyRequested(c)); errRestore != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": errRestore.Error()})
			return false
		}
		candidate.InteractionsKey = append([]config.GeminiKey(nil), arr...)
		candidate.SanitizeInteractionsKeys()
		return true
	})
}

func (h ProviderKeysEndpoints) PatchInteractionsKey(c *gin.Context) {
	type geminiKeyPatch struct {
		Weight              credentialWeightPatch       `json:"weight"`
		RequestRetry        credentialRequestRetryPatch `json:"request-retry"`
		RequestScopedErrors requestScopedErrorsPatch    `json:"request-scoped-errors"`
		APIKey              *string                     `json:"api-key"`
		Priority            *int                        `json:"priority"`
		Prefix              *string                     `json:"prefix"`
		BaseURL             *string                     `json:"base-url"`
		ProxyURL            *string                     `json:"proxy-url"`
		Models              *[]config.GeminiModel       `json:"models"`
		Headers             *map[string]string          `json:"headers"`
		ExcludedModels      *[]string                   `json:"excluded-models"`
	}
	var body struct {
		Index *int            `json:"index"`
		Match *string         `json:"match"`
		Value *geminiKeyPatch `json:"value"`
	}
	if errBind := c.ShouldBindJSON(&body); errBind != nil || body.Value == nil {
		c.JSON(400, gin.H{"error": "invalid body"})
		return
	}

	h.change(c, func(candidate *config.Config) bool {
		targetIndex := -1
		if body.Index != nil && *body.Index >= 0 && *body.Index < len(candidate.InteractionsKey) {
			targetIndex = *body.Index
		}
		if targetIndex == -1 && body.Match != nil {
			match := strings.TrimSpace(*body.Match)
			if match != "" {
				matchCount := 0
				for i := range candidate.InteractionsKey {
					if candidate.InteractionsKey[i].APIKey == match {
						matchCount++
						targetIndex = i
					}
				}
				if matchCount > 1 {
					c.JSON(400, gin.H{"error": "multiple items match api-key; index is required"})
					return false
				}
			}
		}
		if targetIndex == -1 {
			c.JSON(404, gin.H{"error": "item not found"})
			return false
		}

		entry := candidate.InteractionsKey[targetIndex]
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
			trimmed := strings.TrimSpace(*body.Value.APIKey)
			if trimmed == "" {
				candidate.InteractionsKey = append(candidate.InteractionsKey[:targetIndex], candidate.InteractionsKey[targetIndex+1:]...)
				candidate.SanitizeInteractionsKeys()
				return true
			}
			entry.APIKey = trimmed
		}
		if body.Value.Prefix != nil {
			entry.Prefix = strings.TrimSpace(*body.Value.Prefix)
		}
		if body.Value.Priority != nil {
			entry.Priority = *body.Value.Priority
		}
		if body.Value.BaseURL != nil {
			entry.BaseURL = strings.TrimSpace(*body.Value.BaseURL)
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
			entry.Models = append([]config.GeminiModel(nil), (*body.Value.Models)...)
		}
		if body.Value.Headers != nil {
			entry.Headers = config.NormalizeHeaders(*body.Value.Headers)
		}
		if body.Value.ExcludedModels != nil {
			entry.ExcludedModels = config.NormalizeExcludedModels(*body.Value.ExcludedModels)
		}
		candidate.InteractionsKey[targetIndex] = entry
		candidate.SanitizeInteractionsKeys()
		return true
	})
}

func (h ProviderKeysEndpoints) DeleteInteractionsKey(c *gin.Context) {
	h.change(c, func(candidate *config.Config) bool {
		if val := strings.TrimSpace(c.Query("api-key")); val != "" {
			if baseRaw, okBase := c.GetQuery("base-url"); okBase {
				base := strings.TrimSpace(baseRaw)
				out := make([]config.GeminiKey, 0, len(candidate.InteractionsKey))
				for _, entry := range candidate.InteractionsKey {
					if strings.TrimSpace(entry.APIKey) == val && strings.TrimSpace(entry.BaseURL) == base {
						continue
					}
					out = append(out, entry)
				}
				if len(out) != len(candidate.InteractionsKey) {
					candidate.InteractionsKey = out
					candidate.SanitizeInteractionsKeys()
					return true
				} else {
					c.JSON(404, gin.H{"error": "item not found"})
				}
				return false
			}

			matchIndex := -1
			matchCount := 0
			for i := range candidate.InteractionsKey {
				if strings.TrimSpace(candidate.InteractionsKey[i].APIKey) == val {
					matchCount++
					if matchIndex == -1 {
						matchIndex = i
					}
				}
			}
			if matchCount == 0 {
				c.JSON(404, gin.H{"error": "item not found"})
				return false
			}
			if matchCount > 1 {
				c.JSON(400, gin.H{"error": "multiple items match api-key; base-url is required"})
				return false
			}
			candidate.InteractionsKey = append(candidate.InteractionsKey[:matchIndex], candidate.InteractionsKey[matchIndex+1:]...)
			candidate.SanitizeInteractionsKeys()
			return true
		}
		if idxStr := c.Query("index"); idxStr != "" {
			var idx int
			if _, errScan := fmt.Sscanf(idxStr, "%d", &idx); errScan == nil && idx >= 0 && idx < len(candidate.InteractionsKey) {
				candidate.InteractionsKey = append(candidate.InteractionsKey[:idx], candidate.InteractionsKey[idx+1:]...)
				candidate.SanitizeInteractionsKeys()
				return true
			}
		}
		c.JSON(400, gin.H{"error": "missing api-key or index"})
		return false
	})
}

// claude-api-key: []ClaudeKey
func (h ProviderKeysEndpoints) GetClaudeKeys(c *gin.Context) {
	c.JSON(200, gin.H{"claude-api-key": h.providerList(c).claudeKeysWithAuthIndex()})
}
func (h ProviderKeysEndpoints) PutClaudeKeys(c *gin.Context) {
	data, err := c.GetRawData()
	if err != nil {
		c.JSON(400, gin.H{"error": "failed to read body"})
		return
	}
	var arr []config.ClaudeKey
	if err = json.Unmarshal(data, &arr); err != nil {
		var obj struct {
			Items []config.ClaudeKey `json:"items"`
		}
		if err2 := json.Unmarshal(data, &obj); err2 != nil || len(obj.Items) == 0 {
			c.JSON(400, gin.H{"error": "invalid body"})
			return
		}
		arr = obj.Items
	}
	for i := range arr {
		normalizeClaudeKey(&arr[i])
	}
	h.change(c, func(candidate *config.Config) bool {
		if errRestore := restoreMaskedProxyURLs(arr, candidate.ClaudeKey,
			func(entry config.ClaudeKey) string { return entry.APIKey + "\x00" + entry.BaseURL },
			func(entry *config.ClaudeKey) *string { return &entry.ProxyURL }, replaceMaskedProxyRequested(c)); errRestore != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": errRestore.Error()})
			return false
		}
		candidate.ClaudeKey = arr
		candidate.SanitizeClaudeKeys()
		return true
	})
}
func (h ProviderKeysEndpoints) PatchClaudeKey(c *gin.Context) {
	type claudeKeyPatch struct {
		Weight              credentialWeightPatch       `json:"weight"`
		RequestRetry        credentialRequestRetryPatch `json:"request-retry"`
		RequestScopedErrors requestScopedErrorsPatch    `json:"request-scoped-errors"`
		APIKey              *string                     `json:"api-key"`
		Prefix              *string                     `json:"prefix"`
		BaseURL             *string                     `json:"base-url"`
		ProxyURL            *string                     `json:"proxy-url"`
		Models              *[]config.ClaudeModel       `json:"models"`
		Headers             *map[string]string          `json:"headers"`
		ExcludedModels      *[]string                   `json:"excluded-models"`
	}
	var body struct {
		Index *int            `json:"index"`
		Match *string         `json:"match"`
		Value *claudeKeyPatch `json:"value"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || body.Value == nil {
		c.JSON(400, gin.H{"error": "invalid body"})
		return
	}

	h.change(c, func(candidate *config.Config) bool {
		targetIndex := -1
		if body.Index != nil && *body.Index >= 0 && *body.Index < len(candidate.ClaudeKey) {
			targetIndex = *body.Index
		}
		if targetIndex == -1 && body.Match != nil {
			match := strings.TrimSpace(*body.Match)
			matchCount := 0
			for i := range candidate.ClaudeKey {
				if candidate.ClaudeKey[i].APIKey == match {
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

		entry := candidate.ClaudeKey[targetIndex]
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
			entry.BaseURL = strings.TrimSpace(*body.Value.BaseURL)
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
			entry.Models = append([]config.ClaudeModel(nil), (*body.Value.Models)...)
		}
		if body.Value.Headers != nil {
			entry.Headers = config.NormalizeHeaders(*body.Value.Headers)
		}
		if body.Value.ExcludedModels != nil {
			entry.ExcludedModels = config.NormalizeExcludedModels(*body.Value.ExcludedModels)
		}
		normalizeClaudeKey(&entry)
		candidate.ClaudeKey[targetIndex] = entry
		candidate.SanitizeClaudeKeys()
		return true
	})
}

func (h ProviderKeysEndpoints) DeleteClaudeKey(c *gin.Context) {
	h.change(c, func(candidate *config.Config) bool {
		if val := strings.TrimSpace(c.Query("api-key")); val != "" {
			if baseRaw, okBase := c.GetQuery("base-url"); okBase {
				base := strings.TrimSpace(baseRaw)
				out := make([]config.ClaudeKey, 0, len(candidate.ClaudeKey))
				for _, v := range candidate.ClaudeKey {
					if strings.TrimSpace(v.APIKey) == val && strings.TrimSpace(v.BaseURL) == base {
						continue
					}
					out = append(out, v)
				}
				candidate.ClaudeKey = out
				candidate.SanitizeClaudeKeys()
				return true
			}

			matchIndex := -1
			matchCount := 0
			for i := range candidate.ClaudeKey {
				if strings.TrimSpace(candidate.ClaudeKey[i].APIKey) == val {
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
				candidate.ClaudeKey = append(candidate.ClaudeKey[:matchIndex], candidate.ClaudeKey[matchIndex+1:]...)
			}
			candidate.SanitizeClaudeKeys()
			return true
		}
		if idxStr := c.Query("index"); idxStr != "" {
			var idx int
			_, err := fmt.Sscanf(idxStr, "%d", &idx)
			if err == nil && idx >= 0 && idx < len(candidate.ClaudeKey) {
				candidate.ClaudeKey = append(candidate.ClaudeKey[:idx], candidate.ClaudeKey[idx+1:]...)
				candidate.SanitizeClaudeKeys()
				return true
			}
		}
		c.JSON(400, gin.H{"error": "missing api-key or index"})
		return false
	})
}
