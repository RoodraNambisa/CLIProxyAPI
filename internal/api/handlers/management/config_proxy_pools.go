package management

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
)

// GetProxyPools returns complete structured proxy pools to authenticated management clients.
func (h *Handler) GetProxyPools(c *gin.Context) {
	var pools []config.ProxyPoolConfig
	if cfg := h.currentConfig(); cfg != nil {
		pools = cloneProxyPools(cfg.ProxyPools)
	}
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, gin.H{"proxy-pools": pools})
}

// PostProxyPool creates one structured proxy pool.
func (h *Handler) PostProxyPool(c *gin.Context) {
	pool, ok := parseProxyPoolBody(c)
	if !ok {
		return
	}
	if containsMaskedProxySecret(pool) && !replaceMaskedProxyRequested(c) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "url-template must contain the complete proxy credential"})
		return
	}

	h.settings.mu.Lock()
	previousPools := h.settings.draft.ProxyPools
	previousRules := h.settings.draft.ProxyRules
	for _, existing := range h.settings.draft.ProxyPools {
		if strings.EqualFold(strings.TrimSpace(existing.Name), strings.TrimSpace(pool.Name)) {
			h.settings.mu.Unlock()
			c.JSON(http.StatusConflict, gin.H{"error": "proxy pool already exists"})
			return
		}
	}
	pools := append(cloneProxyPools(h.settings.draft.ProxyPools), pool)
	normalizedPools, normalizedRules, errNormalize := config.NormalizeProxyConfiguration(pools, h.settings.draft.ProxyRules)
	if errNormalize != nil {
		h.settings.mu.Unlock()
		c.JSON(http.StatusBadRequest, gin.H{"error": errNormalize.Error()})
		return
	}
	h.settings.draft.ProxyPools = normalizedPools
	h.settings.draft.ProxyRules = normalizedRules
	if !h.persistLocked(c) {
		h.settings.draft.ProxyPools = previousPools
		h.settings.draft.ProxyRules = previousRules
	}
	h.settings.mu.Unlock()
}

// PatchProxyPool updates one structured proxy pool.
func (h *Handler) PatchProxyPool(c *gin.Context) {
	type entryPatch struct {
		ID          string  `json:"id"`
		URLTemplate *string `json:"url-template"`
		Ports       *string `json:"ports"`
	}
	var body struct {
		Name                 *string                   `json:"name"`
		PlaceholderCharset   *string                   `json:"placeholder-charset"`
		Region               *config.ProxyRegionConfig `json:"region"`
		CheckIntervalSeconds *int                      `json:"check-interval-seconds"`
		BindAttempts         *int                      `json:"bind-attempts"`
		SpreadBindings       *bool                     `json:"spread-bindings"`
		Entries              *[]entryPatch             `json:"entries"`
		DeleteEntryIDs       []string                  `json:"delete-entry-ids"`
	}
	if errBind := c.ShouldBindJSON(&body); errBind != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}

	h.settings.mu.Lock()
	pools := cloneProxyPools(h.settings.draft.ProxyPools)
	index := findProxyPool(pools, c.Param("name"))
	if index < 0 {
		h.settings.mu.Unlock()
		c.JSON(http.StatusNotFound, gin.H{"error": "proxy pool not found"})
		return
	}
	oldName := pools[index].Name
	if body.Name != nil {
		for otherIndex := range pools {
			if otherIndex != index && strings.EqualFold(strings.TrimSpace(pools[otherIndex].Name), strings.TrimSpace(*body.Name)) {
				h.settings.mu.Unlock()
				c.JSON(http.StatusConflict, gin.H{"error": "proxy pool already exists"})
				return
			}
		}
		pools[index].Name = *body.Name
	}
	if body.PlaceholderCharset != nil {
		pools[index].PlaceholderCharset = *body.PlaceholderCharset
	}
	if body.Region != nil {
		pools[index].Region = *body.Region
	}
	if body.CheckIntervalSeconds != nil {
		pools[index].CheckIntervalSeconds = *body.CheckIntervalSeconds
	}
	if body.BindAttempts != nil {
		pools[index].BindAttempts = *body.BindAttempts
	}
	if body.SpreadBindings != nil {
		pools[index].SpreadBindings = *body.SpreadBindings
	}
	if body.Entries != nil {
		entries := append([]config.ProxyPoolEntryConfig(nil), pools[index].Entries...)
		for _, patch := range *body.Entries {
			existingIndex := findProxyPoolEntry(entries, patch.ID)
			entry := config.ProxyPoolEntryConfig{ID: patch.ID}
			if existingIndex >= 0 {
				entry = entries[existingIndex]
			}
			if patch.URLTemplate != nil {
				candidate := strings.TrimSpace(*patch.URLTemplate)
				if isMaskedProxyURL(candidate) && !replaceMaskedProxyRequested(c) {
					if existingIndex < 0 || !proxyutil.MaskedProxyURLMatches(candidate, entry.URLTemplate) {
						h.settings.mu.Unlock()
						c.JSON(http.StatusBadRequest, gin.H{"error": "url-template must contain the complete proxy credential"})
						return
					}
				} else {
					entry.URLTemplate = candidate
				}
			}
			if patch.Ports != nil {
				entry.Ports = *patch.Ports
			}
			if existingIndex >= 0 {
				entries[existingIndex] = entry
			} else {
				entries = append(entries, entry)
			}
		}
		pools[index].Entries = entries
	}
	for _, entryID := range body.DeleteEntryIDs {
		if entryIndex := findProxyPoolEntry(pools[index].Entries, entryID); entryIndex >= 0 {
			pools[index].Entries = append(pools[index].Entries[:entryIndex], pools[index].Entries[entryIndex+1:]...)
		}
	}
	rules := cloneProxyRules(h.settings.draft.ProxyRules)
	if body.Name != nil && !strings.EqualFold(strings.TrimSpace(oldName), strings.TrimSpace(*body.Name)) {
		for ruleIndex := range rules {
			for targetIndex := range rules[ruleIndex].Targets {
				if strings.EqualFold(strings.TrimSpace(rules[ruleIndex].Targets[targetIndex].Pool), strings.TrimSpace(oldName)) {
					rules[ruleIndex].Targets[targetIndex].Pool = *body.Name
				}
			}
			if strings.EqualFold(strings.TrimSpace(rules[ruleIndex].Pool), strings.TrimSpace(oldName)) {
				rules[ruleIndex].Pool = *body.Name
			}
		}
	}
	normalizedPools, normalizedRules, errNormalize := config.NormalizeProxyConfiguration(pools, rules)
	if errNormalize != nil {
		h.settings.mu.Unlock()
		c.JSON(http.StatusBadRequest, gin.H{"error": errNormalize.Error()})
		return
	}
	previousPools := h.settings.draft.ProxyPools
	previousRules := h.settings.draft.ProxyRules
	h.settings.draft.ProxyPools = normalizedPools
	h.settings.draft.ProxyRules = normalizedRules
	renamed := body.Name != nil && !strings.EqualFold(strings.TrimSpace(oldName), strings.TrimSpace(*body.Name))
	var saved bool
	if manager := h.proxyPoolRuntimeManager(); renamed && manager != nil {
		saved = h.persistConfigDraftLocked(c, &configPoolRename{
			update: manager.UpdateConfigWithPoolRename, from: oldName, to: *body.Name,
		})
	} else {
		saved = h.persistLocked(c)
	}
	if !saved {
		h.settings.draft.ProxyPools = previousPools
		h.settings.draft.ProxyRules = previousRules
	}
	h.settings.mu.Unlock()
}

// Keep the same manager and binding names for both sides of a transaction.
type configPoolRename struct {
	update   func(*config.Config, string, string) error
	from, to string
}

// DeleteProxyPool removes an unreferenced structured proxy pool.
func (h *Handler) DeleteProxyPool(c *gin.Context) {
	h.settings.mu.Lock()
	index := findProxyPool(h.settings.draft.ProxyPools, c.Param("name"))
	if index < 0 {
		h.settings.mu.Unlock()
		c.JSON(http.StatusNotFound, gin.H{"error": "proxy pool not found"})
		return
	}
	poolName := h.settings.draft.ProxyPools[index].Name
	for _, rule := range h.settings.draft.ProxyRules {
		if proxyRuleReferencesPool(rule, poolName) {
			h.settings.mu.Unlock()
			c.JSON(http.StatusConflict, gin.H{"error": "proxy pool is referenced by a proxy rule"})
			return
		}
	}
	previousPools := cloneProxyPools(h.settings.draft.ProxyPools)
	h.settings.draft.ProxyPools = append(h.settings.draft.ProxyPools[:index], h.settings.draft.ProxyPools[index+1:]...)
	if !h.persistLocked(c) {
		h.settings.draft.ProxyPools = previousPools
	}
	h.settings.mu.Unlock()
}

// GetProxyRules returns ordered proxy routing rules.
func (h *Handler) GetProxyRules(c *gin.Context) {
	var rules []config.ProxyRuleConfig
	if cfg := h.currentConfig(); cfg != nil {
		rules = cloneProxyRules(cfg.ProxyRules)
	}
	c.JSON(http.StatusOK, gin.H{"schema_version": 2, "proxy-rules": rules})
}

// PutProxyRules replaces the complete ordered proxy rule list.
func (h *Handler) PutProxyRules(c *gin.Context) {
	rules, ok := parseProxyRulesBody(c)
	if !ok {
		return
	}
	h.settings.mu.Lock()
	normalizedPools, normalizedRules, errNormalize := config.NormalizeProxyConfiguration(h.settings.draft.ProxyPools, rules)
	if errNormalize != nil {
		h.settings.mu.Unlock()
		c.JSON(http.StatusBadRequest, gin.H{"error": errNormalize.Error()})
		return
	}
	previousPools := h.settings.draft.ProxyPools
	previousRules := h.settings.draft.ProxyRules
	h.settings.draft.ProxyPools = normalizedPools
	h.settings.draft.ProxyRules = normalizedRules
	c.Set(managementResponseFieldsKey, gin.H{
		"schema_version": 2,
		"proxy-rules":    cloneProxyRules(normalizedRules),
	})
	if !h.persistLocked(c) {
		h.settings.draft.ProxyPools = previousPools
		h.settings.draft.ProxyRules = previousRules
	}
	h.settings.mu.Unlock()
}

func parseProxyPoolBody(c *gin.Context) (config.ProxyPoolConfig, bool) {
	data, errRead := c.GetRawData()
	if errRead != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "failed to read body"})
		return config.ProxyPoolConfig{}, false
	}
	var pool config.ProxyPoolConfig
	if errDirect := json.Unmarshal(data, &pool); errDirect == nil && strings.TrimSpace(pool.Name) != "" {
		return pool, true
	}
	var wrapped struct {
		Value *config.ProxyPoolConfig `json:"value"`
	}
	if errWrapped := json.Unmarshal(data, &wrapped); errWrapped != nil || wrapped.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return config.ProxyPoolConfig{}, false
	}
	return *wrapped.Value, true
}

func parseProxyRulesBody(c *gin.Context) ([]config.ProxyRuleConfig, bool) {
	data, errRead := c.GetRawData()
	if errRead != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "failed to read body"})
		return nil, false
	}
	var rules []config.ProxyRuleConfig
	if errArray := json.Unmarshal(data, &rules); errArray == nil && rules != nil {
		return rules, true
	}
	var wrapped struct {
		SchemaVersion *int                     `json:"schema_version"`
		Items         []config.ProxyRuleConfig `json:"items"`
		Value         []config.ProxyRuleConfig `json:"value"`
		ProxyRules    []config.ProxyRuleConfig `json:"proxy-rules"`
	}
	if errWrapped := json.Unmarshal(data, &wrapped); errWrapped != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return nil, false
	}
	if wrapped.SchemaVersion != nil && *wrapped.SchemaVersion != 2 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "unsupported proxy rule schema version"})
		return nil, false
	}
	switch {
	case wrapped.ProxyRules != nil:
		return wrapped.ProxyRules, true
	case wrapped.Items != nil:
		return wrapped.Items, true
	case wrapped.Value != nil:
		return wrapped.Value, true
	default:
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return nil, false
	}
}

func cloneProxyPools(input []config.ProxyPoolConfig) []config.ProxyPoolConfig {
	out := make([]config.ProxyPoolConfig, len(input))
	for index := range input {
		out[index] = input[index]
		out[index].Entries = append([]config.ProxyPoolEntryConfig(nil), input[index].Entries...)
	}
	return out
}

func proxyRuleReferencesPool(rule config.ProxyRuleConfig, poolName string) bool {
	if strings.EqualFold(strings.TrimSpace(rule.Pool), strings.TrimSpace(poolName)) {
		return true
	}
	for _, target := range rule.Targets {
		if strings.EqualFold(strings.TrimSpace(target.Pool), strings.TrimSpace(poolName)) {
			return true
		}
	}
	return false
}

func cloneProxyRules(input []config.ProxyRuleConfig) []config.ProxyRuleConfig {
	out := make([]config.ProxyRuleConfig, len(input))
	for index := range input {
		out[index] = input[index]
		out[index].Targets = append([]config.ProxyRuleTargetConfig(nil), input[index].Targets...)
		out[index].Providers = append([]string(nil), input[index].Providers...)
		out[index].Priorities = append([]int(nil), input[index].Priorities...)
	}
	return out
}

func maskProxyPools(input []config.ProxyPoolConfig) []config.ProxyPoolConfig {
	pools := cloneProxyPools(input)
	for poolIndex := range pools {
		for entryIndex := range pools[poolIndex].Entries {
			pools[poolIndex].Entries[entryIndex].URLTemplate = proxyutil.MaskProxyURL(pools[poolIndex].Entries[entryIndex].URLTemplate)
		}
	}
	return pools
}

func cloneConfigWithMaskedProxyURLs(input *config.Config) (config.Config, error) {
	data, errMarshal := json.Marshal(input)
	if errMarshal != nil {
		return config.Config{}, errMarshal
	}
	var snapshot config.Config
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if errUnmarshal := decoder.Decode(&snapshot); errUnmarshal != nil {
		return config.Config{}, errUnmarshal
	}
	snapshot.ProxyURL = proxyutil.MaskProxyURL(snapshot.ProxyURL)
	snapshot.Codex.StateOverride.ProxyURL = proxyutil.MaskProxyURL(snapshot.Codex.StateOverride.ProxyURL)
	snapshot.ProxyPools = maskProxyPools(snapshot.ProxyPools)
	snapshot.GeminiKey = append([]config.GeminiKey(nil), snapshot.GeminiKey...)
	for index := range snapshot.GeminiKey {
		snapshot.GeminiKey[index].ProxyURL = proxyutil.MaskProxyURL(snapshot.GeminiKey[index].ProxyURL)
	}
	snapshot.InteractionsKey = append([]config.GeminiKey(nil), snapshot.InteractionsKey...)
	for index := range snapshot.InteractionsKey {
		snapshot.InteractionsKey[index].ProxyURL = proxyutil.MaskProxyURL(snapshot.InteractionsKey[index].ProxyURL)
	}
	snapshot.CodexKey = append([]config.CodexKey(nil), snapshot.CodexKey...)
	for index := range snapshot.CodexKey {
		snapshot.CodexKey[index].ProxyURL = proxyutil.MaskProxyURL(snapshot.CodexKey[index].ProxyURL)
	}
	snapshot.ClaudeKey = append([]config.ClaudeKey(nil), snapshot.ClaudeKey...)
	for index := range snapshot.ClaudeKey {
		snapshot.ClaudeKey[index].ProxyURL = proxyutil.MaskProxyURL(snapshot.ClaudeKey[index].ProxyURL)
	}
	snapshot.VertexCompatAPIKey = append([]config.VertexCompatKey(nil), snapshot.VertexCompatAPIKey...)
	for index := range snapshot.VertexCompatAPIKey {
		snapshot.VertexCompatAPIKey[index].ProxyURL = proxyutil.MaskProxyURL(snapshot.VertexCompatAPIKey[index].ProxyURL)
	}
	snapshot.OpenAICompatibility = append([]config.OpenAICompatibility(nil), snapshot.OpenAICompatibility...)
	for providerIndex := range snapshot.OpenAICompatibility {
		entries := append([]config.OpenAICompatibilityAPIKey(nil), snapshot.OpenAICompatibility[providerIndex].APIKeyEntries...)
		for entryIndex := range entries {
			entries[entryIndex].ProxyURL = proxyutil.MaskProxyURL(entries[entryIndex].ProxyURL)
		}
		snapshot.OpenAICompatibility[providerIndex].APIKeyEntries = entries
	}
	return snapshot, nil
}

func isMaskedProxyURL(raw string) bool {
	return proxyutil.IsMaskedProxyURL(raw)
}

func containsMaskedProxySecret(pool config.ProxyPoolConfig) bool {
	for _, entry := range pool.Entries {
		if isMaskedProxyURL(entry.URLTemplate) {
			return true
		}
	}
	return false
}

func findProxyPool(pools []config.ProxyPoolConfig, name string) int {
	for index := range pools {
		if strings.EqualFold(strings.TrimSpace(pools[index].Name), strings.TrimSpace(name)) {
			return index
		}
	}
	return -1
}

func findProxyPoolEntry(entries []config.ProxyPoolEntryConfig, id string) int {
	for index := range entries {
		if strings.EqualFold(strings.TrimSpace(entries[index].ID), strings.TrimSpace(id)) {
			return index
		}
	}
	return -1
}
