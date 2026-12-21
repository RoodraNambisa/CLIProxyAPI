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
func (h *Handler) GetGeminiKeys(c *gin.Context) {
	c.JSON(200, gin.H{"gemini-api-key": h.providerList(c).geminiKeysWithAuthIndex()})
}
func (h *Handler) PutGeminiKeys(c *gin.Context) {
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
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	if errRestore := restoreMaskedProxyURLs(arr, h.settings.draft.GeminiKey,
		func(entry config.GeminiKey) string { return entry.APIKey + "\x00" + entry.BaseURL },
		func(entry *config.GeminiKey) *string { return &entry.ProxyURL }, replaceMaskedProxyRequested(c)); errRestore != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errRestore.Error()})
		return
	}
	previous := append([]config.GeminiKey(nil), h.settings.draft.GeminiKey...)
	h.settings.draft.GeminiKey = append([]config.GeminiKey(nil), arr...)
	h.settings.draft.SanitizeGeminiKeys()
	if !h.persistLocked(c) {
		h.settings.draft.GeminiKey = previous
	}
}
func (h *Handler) PatchGeminiKey(c *gin.Context) {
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

	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	targetIndex := -1
	if body.Index != nil && *body.Index >= 0 && *body.Index < len(h.settings.draft.GeminiKey) {
		targetIndex = *body.Index
	}
	if targetIndex == -1 && body.Match != nil {
		match := strings.TrimSpace(*body.Match)
		if match != "" {
			matchCount := 0
			for i := range h.settings.draft.GeminiKey {
				if h.settings.draft.GeminiKey[i].APIKey == match {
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

	previous := append([]config.GeminiKey(nil), h.settings.draft.GeminiKey...)
	entry := h.settings.draft.GeminiKey[targetIndex]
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
			h.settings.draft.GeminiKey = append(h.settings.draft.GeminiKey[:targetIndex], h.settings.draft.GeminiKey[targetIndex+1:]...)
			h.settings.draft.SanitizeGeminiKeys()
			if !h.persistLocked(c) {
				h.settings.draft.GeminiKey = previous
			}
			return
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
			return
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
	h.settings.draft.GeminiKey[targetIndex] = entry
	h.settings.draft.SanitizeGeminiKeys()
	if !h.persistLocked(c) {
		h.settings.draft.GeminiKey = previous
	}
}

func (h *Handler) DeleteGeminiKey(c *gin.Context) {
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	previous := append([]config.GeminiKey(nil), h.settings.draft.GeminiKey...)
	if val := strings.TrimSpace(c.Query("api-key")); val != "" {
		if baseRaw, okBase := c.GetQuery("base-url"); okBase {
			base := strings.TrimSpace(baseRaw)
			out := make([]config.GeminiKey, 0, len(h.settings.draft.GeminiKey))
			for _, v := range h.settings.draft.GeminiKey {
				if strings.TrimSpace(v.APIKey) == val && strings.TrimSpace(v.BaseURL) == base {
					continue
				}
				out = append(out, v)
			}
			if len(out) != len(h.settings.draft.GeminiKey) {
				h.settings.draft.GeminiKey = out
				h.settings.draft.SanitizeGeminiKeys()
				if !h.persistLocked(c) {
					h.settings.draft.GeminiKey = previous
				}
			} else {
				c.JSON(404, gin.H{"error": "item not found"})
			}
			return
		}

		matchIndex := -1
		matchCount := 0
		for i := range h.settings.draft.GeminiKey {
			if strings.TrimSpace(h.settings.draft.GeminiKey[i].APIKey) == val {
				matchCount++
				if matchIndex == -1 {
					matchIndex = i
				}
			}
		}
		if matchCount == 0 {
			c.JSON(404, gin.H{"error": "item not found"})
			return
		}
		if matchCount > 1 {
			c.JSON(400, gin.H{"error": "multiple items match api-key; base-url is required"})
			return
		}
		h.settings.draft.GeminiKey = append(h.settings.draft.GeminiKey[:matchIndex], h.settings.draft.GeminiKey[matchIndex+1:]...)
		h.settings.draft.SanitizeGeminiKeys()
		if !h.persistLocked(c) {
			h.settings.draft.GeminiKey = previous
		}
		return
	}
	if idxStr := c.Query("index"); idxStr != "" {
		var idx int
		if _, err := fmt.Sscanf(idxStr, "%d", &idx); err == nil && idx >= 0 && idx < len(h.settings.draft.GeminiKey) {
			h.settings.draft.GeminiKey = append(h.settings.draft.GeminiKey[:idx], h.settings.draft.GeminiKey[idx+1:]...)
			h.settings.draft.SanitizeGeminiKeys()
			if !h.persistLocked(c) {
				h.settings.draft.GeminiKey = previous
			}
			return
		}
	}
	c.JSON(400, gin.H{"error": "missing api-key or index"})
}

// interactions-api-key: []GeminiKey
func (h *Handler) GetInteractionsKeys(c *gin.Context) {
	c.JSON(200, gin.H{"interactions-api-key": h.providerList(c).interactionsKeysWithAuthIndex()})
}

func (h *Handler) PutInteractionsKeys(c *gin.Context) {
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
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	if errRestore := restoreMaskedProxyURLs(arr, h.settings.draft.InteractionsKey,
		func(entry config.GeminiKey) string { return entry.APIKey + "\x00" + entry.BaseURL },
		func(entry *config.GeminiKey) *string { return &entry.ProxyURL }, replaceMaskedProxyRequested(c)); errRestore != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errRestore.Error()})
		return
	}
	previous := append([]config.GeminiKey(nil), h.settings.draft.InteractionsKey...)
	h.settings.draft.InteractionsKey = append([]config.GeminiKey(nil), arr...)
	h.settings.draft.SanitizeInteractionsKeys()
	if !h.persistLocked(c) {
		h.settings.draft.InteractionsKey = previous
	}
}

func (h *Handler) PatchInteractionsKey(c *gin.Context) {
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

	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	targetIndex := -1
	if body.Index != nil && *body.Index >= 0 && *body.Index < len(h.settings.draft.InteractionsKey) {
		targetIndex = *body.Index
	}
	if targetIndex == -1 && body.Match != nil {
		match := strings.TrimSpace(*body.Match)
		if match != "" {
			matchCount := 0
			for i := range h.settings.draft.InteractionsKey {
				if h.settings.draft.InteractionsKey[i].APIKey == match {
					matchCount++
					targetIndex = i
				}
			}
			if matchCount > 1 {
				c.JSON(400, gin.H{"error": "multiple items match api-key; index is required"})
				return
			}
		}
	}
	if targetIndex == -1 {
		c.JSON(404, gin.H{"error": "item not found"})
		return
	}

	previous := append([]config.GeminiKey(nil), h.settings.draft.InteractionsKey...)
	entry := h.settings.draft.InteractionsKey[targetIndex]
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
			h.settings.draft.InteractionsKey = append(h.settings.draft.InteractionsKey[:targetIndex], h.settings.draft.InteractionsKey[targetIndex+1:]...)
			h.settings.draft.SanitizeInteractionsKeys()
			if !h.persistLocked(c) {
				h.settings.draft.InteractionsKey = previous
			}
			return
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
			return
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
	h.settings.draft.InteractionsKey[targetIndex] = entry
	h.settings.draft.SanitizeInteractionsKeys()
	if !h.persistLocked(c) {
		h.settings.draft.InteractionsKey = previous
	}
}

func (h *Handler) DeleteInteractionsKey(c *gin.Context) {
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	previous := append([]config.GeminiKey(nil), h.settings.draft.InteractionsKey...)
	if val := strings.TrimSpace(c.Query("api-key")); val != "" {
		if baseRaw, okBase := c.GetQuery("base-url"); okBase {
			base := strings.TrimSpace(baseRaw)
			out := make([]config.GeminiKey, 0, len(h.settings.draft.InteractionsKey))
			for _, entry := range h.settings.draft.InteractionsKey {
				if strings.TrimSpace(entry.APIKey) == val && strings.TrimSpace(entry.BaseURL) == base {
					continue
				}
				out = append(out, entry)
			}
			if len(out) != len(h.settings.draft.InteractionsKey) {
				h.settings.draft.InteractionsKey = out
				h.settings.draft.SanitizeInteractionsKeys()
				if !h.persistLocked(c) {
					h.settings.draft.InteractionsKey = previous
				}
			} else {
				c.JSON(404, gin.H{"error": "item not found"})
			}
			return
		}

		matchIndex := -1
		matchCount := 0
		for i := range h.settings.draft.InteractionsKey {
			if strings.TrimSpace(h.settings.draft.InteractionsKey[i].APIKey) == val {
				matchCount++
				if matchIndex == -1 {
					matchIndex = i
				}
			}
		}
		if matchCount == 0 {
			c.JSON(404, gin.H{"error": "item not found"})
			return
		}
		if matchCount > 1 {
			c.JSON(400, gin.H{"error": "multiple items match api-key; base-url is required"})
			return
		}
		h.settings.draft.InteractionsKey = append(h.settings.draft.InteractionsKey[:matchIndex], h.settings.draft.InteractionsKey[matchIndex+1:]...)
		h.settings.draft.SanitizeInteractionsKeys()
		if !h.persistLocked(c) {
			h.settings.draft.InteractionsKey = previous
		}
		return
	}
	if idxStr := c.Query("index"); idxStr != "" {
		var idx int
		if _, errScan := fmt.Sscanf(idxStr, "%d", &idx); errScan == nil && idx >= 0 && idx < len(h.settings.draft.InteractionsKey) {
			h.settings.draft.InteractionsKey = append(h.settings.draft.InteractionsKey[:idx], h.settings.draft.InteractionsKey[idx+1:]...)
			h.settings.draft.SanitizeInteractionsKeys()
			if !h.persistLocked(c) {
				h.settings.draft.InteractionsKey = previous
			}
			return
		}
	}
	c.JSON(400, gin.H{"error": "missing api-key or index"})
}

// claude-api-key: []ClaudeKey
func (h *Handler) GetClaudeKeys(c *gin.Context) {
	c.JSON(200, gin.H{"claude-api-key": h.providerList(c).claudeKeysWithAuthIndex()})
}
func (h *Handler) PutClaudeKeys(c *gin.Context) {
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
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	if errRestore := restoreMaskedProxyURLs(arr, h.settings.draft.ClaudeKey,
		func(entry config.ClaudeKey) string { return entry.APIKey + "\x00" + entry.BaseURL },
		func(entry *config.ClaudeKey) *string { return &entry.ProxyURL }, replaceMaskedProxyRequested(c)); errRestore != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errRestore.Error()})
		return
	}
	previous := append([]config.ClaudeKey(nil), h.settings.draft.ClaudeKey...)
	h.settings.draft.ClaudeKey = arr
	h.settings.draft.SanitizeClaudeKeys()
	if !h.persistLocked(c) {
		h.settings.draft.ClaudeKey = previous
	}
}
func (h *Handler) PatchClaudeKey(c *gin.Context) {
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

	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	targetIndex := -1
	if body.Index != nil && *body.Index >= 0 && *body.Index < len(h.settings.draft.ClaudeKey) {
		targetIndex = *body.Index
	}
	if targetIndex == -1 && body.Match != nil {
		match := strings.TrimSpace(*body.Match)
		matchCount := 0
		for i := range h.settings.draft.ClaudeKey {
			if h.settings.draft.ClaudeKey[i].APIKey == match {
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

	previous := append([]config.ClaudeKey(nil), h.settings.draft.ClaudeKey...)
	entry := h.settings.draft.ClaudeKey[targetIndex]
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
			return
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
	h.settings.draft.ClaudeKey[targetIndex] = entry
	h.settings.draft.SanitizeClaudeKeys()
	if !h.persistLocked(c) {
		h.settings.draft.ClaudeKey = previous
	}
}

func (h *Handler) DeleteClaudeKey(c *gin.Context) {
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	previous := append([]config.ClaudeKey(nil), h.settings.draft.ClaudeKey...)
	if val := strings.TrimSpace(c.Query("api-key")); val != "" {
		if baseRaw, okBase := c.GetQuery("base-url"); okBase {
			base := strings.TrimSpace(baseRaw)
			out := make([]config.ClaudeKey, 0, len(h.settings.draft.ClaudeKey))
			for _, v := range h.settings.draft.ClaudeKey {
				if strings.TrimSpace(v.APIKey) == val && strings.TrimSpace(v.BaseURL) == base {
					continue
				}
				out = append(out, v)
			}
			h.settings.draft.ClaudeKey = out
			h.settings.draft.SanitizeClaudeKeys()
			if !h.persistLocked(c) {
				h.settings.draft.ClaudeKey = previous
			}
			return
		}

		matchIndex := -1
		matchCount := 0
		for i := range h.settings.draft.ClaudeKey {
			if strings.TrimSpace(h.settings.draft.ClaudeKey[i].APIKey) == val {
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
			h.settings.draft.ClaudeKey = append(h.settings.draft.ClaudeKey[:matchIndex], h.settings.draft.ClaudeKey[matchIndex+1:]...)
		}
		h.settings.draft.SanitizeClaudeKeys()
		if !h.persistLocked(c) {
			h.settings.draft.ClaudeKey = previous
		}
		return
	}
	if idxStr := c.Query("index"); idxStr != "" {
		var idx int
		_, err := fmt.Sscanf(idxStr, "%d", &idx)
		if err == nil && idx >= 0 && idx < len(h.settings.draft.ClaudeKey) {
			h.settings.draft.ClaudeKey = append(h.settings.draft.ClaudeKey[:idx], h.settings.draft.ClaudeKey[idx+1:]...)
			h.settings.draft.SanitizeClaudeKeys()
			if !h.persistLocked(c) {
				h.settings.draft.ClaudeKey = previous
			}
			return
		}
	}
	c.JSON(400, gin.H{"error": "missing api-key or index"})
}
