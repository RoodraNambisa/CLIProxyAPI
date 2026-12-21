package management

import (
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// GetAPIKeys returns configured client API keys.
func (h *Handler) GetAPIKeys(c *gin.Context) {
	var keys []string
	if cfg := h.currentConfig(); cfg != nil {
		keys = append([]string(nil), cfg.APIKeys...)
	}
	ids := make(map[string]string, len(keys))
	for _, key := range keys {
		ids[key] = admission.KeyID(key)
	}
	var lastUsed map[string]string
	if read := h.credentialHooks().keyLastUsed; read != nil {
		lastUsed = read(keys)
	}
	if lastUsed == nil {
		lastUsed = map[string]string{}
	}
	c.JSON(http.StatusOK, gin.H{"traffic-supported": true, "admission-supported": true, "key-ids": ids, "api-keys": keys, "last-used": lastUsed})
}

// PutAPIKeys replaces client API keys and removes group mappings for deleted keys.
func (h *Handler) PutAPIKeys(c *gin.Context) {
	keys, ok := parseAPIKeyListBody(c)
	if !ok {
		return
	}
	keys, errNormalizeKeys := normalizeAPIKeys(keys)
	if errNormalizeKeys != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errNormalizeKeys.Error()})
		return
	}

	h.settings.mu.Lock()
	groups, errNormalize := config.PruneAPIKeyGroups(h.settings.draft.APIKeyGroups, keys)
	if errNormalize != nil {
		h.settings.mu.Unlock()
		c.JSON(http.StatusBadRequest, gin.H{"error": errNormalize.Error()})
		return
	}
	h.persistAPIKeyAccessLocked(c, keys, groups)
	h.settings.mu.Unlock()
}

// PatchAPIKeys updates one client API key and migrates its provider group mapping.
func (h *Handler) PatchAPIKeys(c *gin.Context) {
	var body struct {
		Old   *string `json:"old"`
		New   *string `json:"new"`
		Index *int    `json:"index"`
		Value *string `json:"value"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}

	h.settings.mu.Lock()
	keys := append([]string(nil), h.settings.draft.APIKeys...)
	groups := cloneAPIKeyGroups(h.settings.draft.APIKeyGroups)
	oldKey := ""
	newKey := ""
	replacementIndex := -1
	switch {
	case body.Index != nil && body.Value != nil && *body.Index >= 0 && *body.Index < len(keys):
		replacementIndex = *body.Index
		oldKey = keys[replacementIndex]
		newKey = strings.TrimSpace(*body.Value)
	case body.Old != nil && body.New != nil:
		lookupKey := strings.TrimSpace(*body.Old)
		newKey = strings.TrimSpace(*body.New)
		if lookupKey == "" || newKey == "" {
			h.settings.mu.Unlock()
			c.JSON(http.StatusBadRequest, gin.H{"error": "api key cannot be empty"})
			return
		}
		for index := range keys {
			if strings.TrimSpace(keys[index]) != lookupKey {
				continue
			}
			replacementIndex = index
			oldKey = keys[index]
			break
		}
		if replacementIndex == -1 {
			h.settings.mu.Unlock()
			c.JSON(http.StatusNotFound, gin.H{"error": "api key not found"})
			return
		}
	default:
		h.settings.mu.Unlock()
		c.JSON(http.StatusBadRequest, gin.H{"error": "missing fields"})
		return
	}
	if newKey == "" {
		h.settings.mu.Unlock()
		c.JSON(http.StatusBadRequest, gin.H{"error": "api key cannot be empty"})
		return
	}
	if containsAPIKeyExcept(keys, newKey, replacementIndex) {
		h.settings.mu.Unlock()
		c.JSON(http.StatusBadRequest, gin.H{"error": "api key already exists"})
		return
	}
	keys[replacementIndex] = newKey
	if oldKey != "" {
		var errMigrate error
		if containsAPIKey(keys, strings.TrimSpace(oldKey)) {
			groups = copyAPIKeyGroup(groups, oldKey, newKey)
		} else {
			groups, errMigrate = migrateAPIKeyGroup(groups, oldKey, newKey)
		}
		if errMigrate != nil {
			h.settings.mu.Unlock()
			c.JSON(http.StatusConflict, gin.H{"error": "api key group already exists for the replacement key"})
			return
		}
	}
	groups, errNormalize := config.PruneAPIKeyGroups(groups, keys)
	if errNormalize != nil {
		h.settings.mu.Unlock()
		c.JSON(http.StatusBadRequest, gin.H{"error": errNormalize.Error()})
		return
	}
	h.persistAPIKeyAccessLocked(c, keys, groups)
	h.settings.mu.Unlock()
}

// DeleteAPIKeys removes client API keys and their orphaned provider group mappings.
func (h *Handler) DeleteAPIKeys(c *gin.Context) {
	h.settings.mu.Lock()
	keys := append([]string(nil), h.settings.draft.APIKeys...)
	deleted := false
	if indexText := c.Query("index"); indexText != "" {
		if index, errIndex := strconv.Atoi(indexText); errIndex == nil && index >= 0 && index < len(keys) {
			keys = append(keys[:index], keys[index+1:]...)
			deleted = true
		}
	}
	if !deleted {
		if value := strings.TrimSpace(c.Query("value")); value != "" {
			filtered := make([]string, 0, len(keys))
			for _, key := range keys {
				if strings.TrimSpace(key) == value {
					deleted = true
					continue
				}
				filtered = append(filtered, key)
			}
			keys = filtered
		}
	}
	if !deleted {
		h.settings.mu.Unlock()
		c.JSON(http.StatusBadRequest, gin.H{"error": "missing index or value"})
		return
	}
	groups, errNormalize := config.PruneAPIKeyGroups(h.settings.draft.APIKeyGroups, keys)
	if errNormalize != nil {
		h.settings.mu.Unlock()
		c.JSON(http.StatusBadRequest, gin.H{"error": errNormalize.Error()})
		return
	}
	h.persistAPIKeyAccessLocked(c, keys, groups)
	h.settings.mu.Unlock()
}

// GetAPIKeyGroups returns access restrictions and known credential priorities.
func (h *Handler) GetAPIKeyGroups(c *gin.Context) {
	var groups []config.APIKeyGroup
	if cfg := h.currentConfig(); cfg != nil {
		groups = cloneAPIKeyGroups(cfg.APIKeyGroups)
	}
	priorities := []int{0}
	manager := h.coreAuthRuntimeManager()
	if manager != nil {
		priorities = manager.ClientAPIKeyPriorityChoices()
	}
	for _, group := range groups {
		priorities = append(priorities, group.AllowedPriorities...)
		priorities = append(priorities, group.ExcludedPriorities...)
	}
	slices.Sort(priorities)
	c.JSON(http.StatusOK, gin.H{"admission-supported": true, "api-key-groups": groups, "available-priorities": slices.Compact(priorities), "names-supported": true, "credential-targeting-supported": true, "credential-target-options-supported": true, "credential-response-guard-supported": true})
}

// PutAPIKeyGroups replaces all client API key access restrictions.
func (h *Handler) PutAPIKeyGroups(c *gin.Context) {
	groups, ok := parseAPIKeyGroupsBody(c)
	if !ok {
		return
	}
	h.settings.mu.Lock()
	normalized, errNormalize := config.NormalizeAPIKeyGroups(groups, h.settings.draft.APIKeys)
	if errNormalize != nil {
		h.settings.mu.Unlock()
		c.JSON(http.StatusBadRequest, gin.H{"error": errNormalize.Error()})
		return
	}
	h.persistAPIKeyAccessLocked(c, h.settings.draft.APIKeys, normalized)
	h.settings.mu.Unlock()
}

// PatchAPIKeyGroups updates only the supplied access restriction fields.
func (h *Handler) PatchAPIKeyGroups(c *gin.Context) {
	var patch struct {
		Concurrency   json.RawMessage `json:"concurrency-limit"`
		RPM           json.RawMessage `json:"rpm-limit"`
		Queue         json.RawMessage `json:"queue"`
		APIKey        string          `json:"api-key"`
		Name          json.RawMessage `json:"name"`
		Providers     json.RawMessage `json:"providers"`
		Allowed       json.RawMessage `json:"allowed-priorities"`
		Excluded      json.RawMessage `json:"excluded-priorities"`
		Targeting     json.RawMessage `json:"allow-credential-targeting"`
		RespectState  json.RawMessage `json:"credential-target-respect-state-policy"`
		RespectLimit  json.RawMessage `json:"credential-target-respect-request-limit"`
		ResponseGuard json.RawMessage `json:"credential-target-response-guard"`
		RewriteModel  json.RawMessage `json:"credential-target-response-model-rewrite"`
	}
	if err := c.ShouldBindJSON(&patch); err != nil || strings.TrimSpace(patch.APIKey) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}

	h.settings.mu.Lock()
	key := strings.TrimSpace(patch.APIKey)
	if !containsAPIKey(h.settings.draft.APIKeys, key) {
		h.settings.mu.Unlock()
		c.JSON(http.StatusNotFound, gin.H{"error": "api key not found"})
		return
	}
	group := config.APIKeyGroup{APIKey: key}
	for _, existing := range cloneAPIKeyGroups(h.settings.draft.APIKeyGroups) {
		if strings.TrimSpace(existing.APIKey) == key {
			group = existing
			break
		}
	}
	if string(patch.Concurrency) == "null" {
		group.ConcurrencyLimit = 0
	}
	if string(patch.RPM) == "null" {
		group.RPMLimit = 0
	}
	if string(patch.Queue) == "null" {
		group.Queue = config.AdmissionQueue{}
	}
	if patch.Name != nil {
		group.Name = ""
		if err := json.Unmarshal(patch.Name, &group.Name); err != nil {
			h.settings.mu.Unlock()
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid API key name"})
			return
		}
	}
	for _, field := range []struct {
		raw    json.RawMessage
		target *bool
	}{
		{patch.Targeting, &group.AllowCredentialTargeting},
		{patch.RespectState, &group.CredentialTargetRespectStatePolicy},
		{patch.RespectLimit, &group.CredentialTargetRespectRequestLimit},
		{patch.RewriteModel, &group.CredentialTargetResponseModelRewrite},
		{patch.ResponseGuard, &group.CredentialTargetResponseGuard},
	} {
		if string(field.raw) == "null" {
			*field.target = false
		}
	}
	for _, field := range []struct {
		raw    json.RawMessage
		target any
	}{
		{patch.Concurrency, &group.ConcurrencyLimit}, {patch.RPM, &group.RPMLimit}, {patch.Queue, &group.Queue},
		{patch.Providers, &group.Providers}, {patch.Allowed, &group.AllowedPriorities}, {patch.Excluded, &group.ExcludedPriorities},
		{patch.Targeting, &group.AllowCredentialTargeting},
		{patch.RespectState, &group.CredentialTargetRespectStatePolicy},
		{patch.RespectLimit, &group.CredentialTargetRespectRequestLimit},
		{patch.RewriteModel, &group.CredentialTargetResponseModelRewrite},
		{patch.ResponseGuard, &group.CredentialTargetResponseGuard},
	} {
		if field.raw != nil {
			if err := json.Unmarshal(field.raw, field.target); err != nil {
				h.settings.mu.Unlock()
				c.JSON(http.StatusBadRequest, gin.H{"error": "invalid API key restriction: " + err.Error()})
				return
			}
		}
	}
	normalized, errNormalize := config.NormalizeAPIKeyGroups([]config.APIKeyGroup{group}, h.settings.draft.APIKeys)
	if errNormalize != nil {
		h.settings.mu.Unlock()
		c.JSON(http.StatusBadRequest, gin.H{"error": errNormalize.Error()})
		return
	}
	groups := deleteAPIKeyGroup(h.settings.draft.APIKeyGroups, key)
	if len(normalized) > 0 {
		groups = append(groups, normalized[0])
	}
	h.persistAPIKeyAccessLocked(c, h.settings.draft.APIKeys, groups)
	h.settings.mu.Unlock()
}

// DeleteAPIKeyGroups clears one client API key's access restrictions.
func (h *Handler) DeleteAPIKeyGroups(c *gin.Context) {
	key := strings.TrimSpace(c.Query("api-key"))
	if key == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "api-key is required"})
		return
	}
	h.settings.mu.Lock()
	h.persistAPIKeyAccessLocked(c, h.settings.draft.APIKeys, deleteAPIKeyGroup(h.settings.draft.APIKeyGroups, key))
	h.settings.mu.Unlock()
}

// persistAPIKeyAccessLocked prevents rejected changes from leaking into a later save.
// The caller holds h.settings.mu; management middleware serializes complete mutations.
func (h *Handler) persistAPIKeyAccessLocked(c *gin.Context, keys []string, groups []config.APIKeyGroup) {
	previousKeys := slices.Clone(h.settings.draft.APIKeys)
	previousGroups := cloneAPIKeyGroups(h.settings.draft.APIKeyGroups)
	h.settings.draft.APIKeys = slices.Clone(keys)
	h.settings.draft.APIKeyGroups = cloneAPIKeyGroups(groups)
	if !h.persistLocked(c) {
		h.settings.draft.APIKeys = previousKeys
		h.settings.draft.APIKeyGroups = previousGroups
	}
}

func parseAPIKeyListBody(c *gin.Context) ([]string, bool) {
	data, errRead := c.GetRawData()
	if errRead != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "failed to read body"})
		return nil, false
	}
	var keys []string
	if errArray := json.Unmarshal(data, &keys); errArray == nil && keys != nil {
		return keys, true
	}
	var object struct {
		Items []string `json:"items"`
	}
	if errObject := json.Unmarshal(data, &object); errObject != nil || object.Items == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return nil, false
	}
	return object.Items, true
}

func parseAPIKeyGroupsBody(c *gin.Context) ([]config.APIKeyGroup, bool) {
	data, errRead := c.GetRawData()
	if errRead != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "failed to read body"})
		return nil, false
	}
	var groups []config.APIKeyGroup
	if errArray := json.Unmarshal(data, &groups); errArray == nil && groups != nil {
		return groups, true
	}
	var object struct {
		Items []config.APIKeyGroup `json:"items"`
	}
	if errObject := json.Unmarshal(data, &object); errObject != nil || object.Items == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return nil, false
	}
	return object.Items, true
}

func normalizeAPIKeys(keys []string) ([]string, error) {
	normalized := make([]string, len(keys))
	seen := make(map[string]struct{}, len(keys))
	for index, rawKey := range keys {
		key := strings.TrimSpace(rawKey)
		if key == "" {
			return nil, errAPIKeyEmpty
		}
		if _, exists := seen[key]; exists {
			return nil, errAPIKeyDuplicate
		}
		seen[key] = struct{}{}
		normalized[index] = key
	}
	return normalized, nil
}

func cloneAPIKeyGroups(groups []config.APIKeyGroup) []config.APIKeyGroup {
	if len(groups) == 0 {
		return nil
	}
	cloned := make([]config.APIKeyGroup, len(groups))
	for index, group := range groups {
		cloned[index] = group
		cloned[index].Providers = slices.Clone(group.Providers)
		cloned[index].AllowedPriorities = slices.Clone(group.AllowedPriorities)
		cloned[index].ExcludedPriorities = slices.Clone(group.ExcludedPriorities)
	}
	return cloned
}

func migrateAPIKeyGroup(groups []config.APIKeyGroup, oldKey, newKey string) ([]config.APIKeyGroup, error) {
	oldKey = strings.TrimSpace(oldKey)
	newKey = strings.TrimSpace(newKey)
	if oldKey == "" || oldKey == newKey {
		return groups, nil
	}
	oldIndex := -1
	newIndex := -1
	for index := range groups {
		switch strings.TrimSpace(groups[index].APIKey) {
		case oldKey:
			oldIndex = index
		case newKey:
			newIndex = index
		}
	}
	if oldIndex == -1 {
		return groups, nil
	}
	if newKey == "" {
		return deleteAPIKeyGroup(groups, oldKey), nil
	}
	if newKey != "" && newIndex != -1 {
		return nil, errAPIKeyGroupConflict
	}
	groups[oldIndex].APIKey = newKey
	return groups, nil
}

func copyAPIKeyGroup(groups []config.APIKeyGroup, oldKey, newKey string) []config.APIKeyGroup {
	oldKey = strings.TrimSpace(oldKey)
	newKey = strings.TrimSpace(newKey)
	if oldKey == "" || newKey == "" || oldKey == newKey {
		return groups
	}
	oldIndex := -1
	for index := range groups {
		key := strings.TrimSpace(groups[index].APIKey)
		if key == newKey {
			return groups
		}
		if key == oldKey {
			oldIndex = index
		}
	}
	if oldIndex == -1 {
		return groups
	}
	copied := cloneAPIKeyGroups(groups[oldIndex : oldIndex+1])[0]
	copied.APIKey = newKey
	return append(groups, copied)
}

func containsAPIKey(keys []string, target string) bool {
	for _, key := range keys {
		if strings.TrimSpace(key) == target {
			return true
		}
	}
	return false
}

func containsAPIKeyExcept(keys []string, target string, excludedIndex int) bool {
	for index, key := range keys {
		if index != excludedIndex && strings.TrimSpace(key) == target {
			return true
		}
	}
	return false
}

func deleteAPIKeyGroup(groups []config.APIKeyGroup, key string) []config.APIKeyGroup {
	key = strings.TrimSpace(key)
	filtered := make([]config.APIKeyGroup, 0, len(groups))
	for _, group := range groups {
		if strings.TrimSpace(group.APIKey) == key {
			continue
		}
		filtered = append(filtered, group)
	}
	if len(filtered) == 0 {
		return nil
	}
	return filtered
}

var (
	errAPIKeyEmpty         = errors.New("api key cannot be empty")
	errAPIKeyDuplicate     = errors.New("api key already exists")
	errAPIKeyGroupConflict = errors.New("api key group conflict")
)
