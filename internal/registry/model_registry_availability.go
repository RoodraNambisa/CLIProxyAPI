package registry

import (
	"fmt"
	"sort"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
)

// ClientSupportsModel reports whether the client registered support for modelID.
func (r *ModelRegistry) ClientSupportsModel(clientID, modelID string) bool {
	clientID = strings.TrimSpace(clientID)
	modelID = strings.TrimSpace(modelID)
	if clientID == "" || modelID == "" {
		return false
	}

	r.mutex.RLock()
	defer r.mutex.RUnlock()

	models, exists := r.clientModels[clientID]
	if !exists || len(models) == 0 {
		return false
	}

	// Use the existing exact index before falling back to case-insensitive
	// legacy IDs. Clients may advertise hundreds of model aliases.
	if _, ok := r.clientModelInfos[clientID][modelID]; ok {
		return true
	}
	for _, id := range models {
		if strings.EqualFold(strings.TrimSpace(id), modelID) {
			return true
		}
	}

	return false
}

// GetAvailableModels returns all models that have at least one available client
// Parameters:
//   - handlerType: The handler type to filter models for (e.g., "openai", "claude", "gemini")
//
// Returns:
//   - []map[string]any: List of available models in the requested format
func (r *ModelRegistry) GetAvailableModels(handlerType string) []map[string]any {
	now := time.Now()

	r.mutex.RLock()
	if len(r.availabilityLocked()) > 0 {
		models, _ := r.buildAvailableModelsLocked(handlerType, now, nil)
		r.mutex.RUnlock()
		return cloneModelMaps(models)
	}
	if cache, ok := r.availableModelsCache[handlerType]; ok && (cache.expiresAt.IsZero() || now.Before(cache.expiresAt)) {
		models := cloneModelMaps(cache.models)
		r.mutex.RUnlock()
		return models
	}
	r.mutex.RUnlock()

	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.ensureAvailableModelsCacheLocked()

	if len(r.availabilityLocked()) > 0 {
		models, _ := r.buildAvailableModelsLocked(handlerType, now, nil)
		return cloneModelMaps(models)
	}
	if cache, ok := r.availableModelsCache[handlerType]; ok && (cache.expiresAt.IsZero() || now.Before(cache.expiresAt)) {
		return cloneModelMaps(cache.models)
	}

	models, expiresAt := r.buildAvailableModelsLocked(handlerType, now, nil)
	r.availableModelsCache[handlerType] = availableModelsCacheEntry{
		models:    cloneModelMaps(models),
		expiresAt: expiresAt,
	}

	return models
}

func (r *ModelRegistry) buildAvailableModelsLocked(handlerType string, now time.Time, catalog *ModelCatalogSnapshot) ([]map[string]any, time.Time) {
	models := make([]map[string]any, 0, len(r.models))
	var expiresAt time.Time

	availability := r.availabilityLocked()
	for id, registration := range r.models {
		registration = r.availableRegistrationLocked(id, registration, availability, now)
		availableClients := registration.Count

		expiredClients := 0
		for _, quotaTime := range registration.QuotaExceededClients {
			if quotaTime == nil {
				continue
			}
			recoveryAt := quotaTime.Add(modelQuotaExceededWindow)
			if now.Before(recoveryAt) {
				expiredClients++
				if expiresAt.IsZero() || recoveryAt.Before(expiresAt) {
					expiresAt = recoveryAt
				}
			}
		}

		cooldownSuspended := 0
		otherSuspended := 0
		hasNotFoundCooldown := false
		if registration.SuspendedClients != nil {
			for _, reason := range registration.SuspendedClients {
				hasNotFoundCooldown = hasNotFoundCooldown || modelSuspensionIsNotFound(reason)
				if strings.EqualFold(reason, "quota") {
					cooldownSuspended++
					continue
				}
				otherSuspended++
			}
		}

		effectiveClients := availableClients - expiredClients - otherSuspended
		if effectiveClients < 0 {
			effectiveClients = 0
		}

		if effectiveClients > 0 || (availableClients > 0 && hasNotFoundCooldown) || (availableClients > 0 && (expiredClients > 0 || cooldownSuspended > 0) && otherSuspended == 0) {
			info := registration.Info
			if catalog != nil {
				providers := r.providersForRegistrationLocked(registration, now)
				info = r.catalogModelLocked(registration, info, providers, availability, now)
				catalog.Metadata[id], catalog.Providers[id] = info, providers
			}
			model := r.convertModelToMap(info, handlerType)
			if model != nil {
				models = append(models, model)
			}
		}
	}

	return models, expiresAt
}

func cloneModelMaps(models []map[string]any) []map[string]any {
	cloned := make([]map[string]any, 0, len(models))
	for _, model := range models {
		if model == nil {
			cloned = append(cloned, nil)
			continue
		}
		copyModel := make(map[string]any, len(model))
		for key, value := range model {
			copyModel[key] = cloneModelMapValue(value)
		}
		cloned = append(cloned, copyModel)
	}
	return cloned
}

func cloneModelMapValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		copyMap := make(map[string]any, len(typed))
		for key, entry := range typed {
			copyMap[key] = cloneModelMapValue(entry)
		}
		return copyMap
	case []any:
		copySlice := make([]any, len(typed))
		for i, entry := range typed {
			copySlice[i] = cloneModelMapValue(entry)
		}
		return copySlice
	case []string:
		return append([]string(nil), typed...)
	default:
		return value
	}
}

// GetAvailableModelsByProvider returns models available for the given provider identifier.
// Parameters:
//   - provider: Provider identifier (e.g., "codex", "gemini", "antigravity")
//
// Returns:
//   - []*ModelInfo: List of available models for the provider
func (r *ModelRegistry) GetAvailableModelsByProvider(provider string) []*ModelInfo {
	provider = strings.ToLower(strings.TrimSpace(provider))
	if provider == "" {
		return nil
	}

	r.mutex.RLock()
	defer r.mutex.RUnlock()

	// Registration already indexes providers by model. Reading clientModels
	// here would scan the whole pool and select metadata in random map order.
	now, availability := time.Now(), r.availabilityLocked()
	var result []*ModelInfo
	for id, reg := range r.models {
		if reg == nil || reg.Providers[provider] == 0 {
			continue
		}
		// Keep a known but unavailable provider distinct from an unknown one.
		if result == nil {
			result = []*ModelInfo{}
		}
		reg = r.availableRegistrationLocked(id, reg, availability, now)
		if !providerHasCatalogAvailability(reg, provider, reg.Providers[provider], r.clientProviders, now) {
			continue
		}
		if info := reg.InfoByProvider[provider]; info != nil {
			result = append(result, r.catalogModelLocked(reg, info, []string{provider}, availability, now))
		}
	}
	return result
}

// GetModelCount returns the number of available clients for a specific model
// Parameters:
//   - modelID: The model ID to check
//
// Returns:
//   - int: Number of available clients for the model
func (r *ModelRegistry) GetModelCount(modelID string) int {
	r.mutex.RLock()
	defer r.mutex.RUnlock()

	if registration, exists := r.models[modelID]; exists {
		now := time.Now()
		registration = r.availableRegistrationLocked(modelID, registration, r.availabilityLocked(), now)

		// Count clients that have exceeded quota but haven't recovered yet
		expiredClients := 0
		for _, quotaTime := range registration.QuotaExceededClients {
			if quotaTime != nil && now.Sub(*quotaTime) < modelQuotaExceededWindow {
				expiredClients++
			}
		}
		suspendedClients := 0
		if registration.SuspendedClients != nil {
			suspendedClients = len(registration.SuspendedClients)
		}
		result := registration.Count - expiredClients - suspendedClients
		if result < 0 {
			return 0
		}
		return result
	}
	return 0
}

// GetModelProviders returns provider identifiers that currently supply the given model
// Parameters:
//   - modelID: The model ID to check
//
// Returns:
//   - []string: Provider identifiers ordered by availability count (descending)
func (r *ModelRegistry) GetModelProviders(modelID string) []string {
	r.mutex.RLock()
	defer r.mutex.RUnlock()
	return r.modelProvidersLocked(modelID, time.Now())
}

func (r *ModelRegistry) modelProvidersLocked(modelID string, now time.Time) []string {
	return r.modelProvidersWithAvailabilityLocked(modelID, now, r.availabilityLocked())
}

func (r *ModelRegistry) modelProvidersWithAvailabilityLocked(modelID string, now time.Time, availability ClientModelAvailability) []string {
	registration, exists := r.models[modelID]
	if !exists || registration == nil || len(registration.Providers) == 0 {
		return nil
	}
	return r.providersForRegistrationLocked(r.availableRegistrationLocked(modelID, registration, availability, now), now)
}

func (r *ModelRegistry) providersForRegistrationLocked(registration *ModelRegistration, now time.Time) []string {
	type providerCount struct {
		name  string
		count int
	}
	providers := make([]providerCount, 0, len(registration.Providers))
	for name, count := range registration.Providers {
		if !providerHasCatalogAvailability(registration, name, count, r.clientProviders, now) {
			continue
		}
		providers = append(providers, providerCount{name: name, count: count})
	}
	if len(providers) == 0 {
		return nil
	}

	sort.Slice(providers, func(i, j int) bool {
		if providers[i].count == providers[j].count {
			return providers[i].name < providers[j].name
		}
		return providers[i].count > providers[j].count
	})

	result := make([]string, 0, len(providers))
	for _, item := range providers {
		result = append(result, item.name)
	}
	return result
}

func providerHasCatalogAvailability(
	registration *ModelRegistration,
	provider string,
	availableClients int,
	clientProviders map[string]string,
	now time.Time,
) bool {
	if registration == nil || availableClients <= 0 {
		return false
	}
	unavailableClients := make(map[string]struct{})
	hasQuotaUnavailable := false
	for clientID, quotaTime := range registration.QuotaExceededClients {
		if clientProviders[clientID] != provider {
			continue
		}
		if quotaTime != nil && now.Sub(*quotaTime) < modelQuotaExceededWindow {
			unavailableClients[clientID] = struct{}{}
			hasQuotaUnavailable = true
		}
	}
	hasOtherUnavailable := false
	hasNotFoundCooldown := false
	for clientID, reason := range registration.SuspendedClients {
		if clientProviders[clientID] != provider {
			continue
		}
		hasNotFoundCooldown = hasNotFoundCooldown || modelSuspensionIsNotFound(reason)
		if modelSuspensionIsQuotaOnly(reason) {
			unavailableClients[clientID] = struct{}{}
			hasQuotaUnavailable = true
			continue
		}
		unavailableClients[clientID] = struct{}{}
		hasOtherUnavailable = true
	}
	effectiveClients := availableClients - len(unavailableClients)
	if effectiveClients < 0 {
		effectiveClients = 0
	}
	return effectiveClients > 0 || hasNotFoundCooldown ||
		(availableClients > 0 && hasQuotaUnavailable && !hasOtherUnavailable)
}

// Timed model-not-found failures retain catalog routes so the auth manager can
// enforce the cooldown and retry the model after its deadline without a restart.
func modelSuspensionIsNotFound(reason string) bool {
	switch strings.ToLower(strings.TrimSpace(reason)) {
	case "not_found", "model_not_found":
		return true
	default:
		return false
	}
}

func modelSuspensionIsQuotaOnly(reason string) bool {
	switch strings.ToLower(strings.TrimSpace(reason)) {
	case "quota", "chatgpt_web_image_quota":
		return true
	default:
		return false
	}
}

// GetModelInfo returns ModelInfo, prioritizing provider-specific definition if available.
func (r *ModelRegistry) GetModelInfo(modelID, provider string) *ModelInfo {
	r.mutex.RLock()
	defer r.mutex.RUnlock()
	if reg, ok := r.models[modelID]; ok && reg != nil {
		// Try provider specific definition first
		if provider != "" && reg.InfoByProvider != nil {
			if reg.Providers != nil {
				if count, ok := reg.Providers[provider]; ok && count > 0 {
					if info, ok := reg.InfoByProvider[provider]; ok && info != nil {
						return cloneModelInfo(info)
					}
				}
			}
		}
		// Shared metadata is not a declaration for another provider.
		info := cloneModelInfo(reg.Info)
		if provider != "" && info != nil {
			info.SupportConfigurationUpdate = false
		}
		return info
	}
	return nil
}

// convertModelToMap converts ModelInfo to the appropriate format for different handler types
func (r *ModelRegistry) convertModelToMap(model *ModelInfo, handlerType string) map[string]any {
	if model == nil {
		return nil
	}

	switch handlerType {
	case "openai":
		result := map[string]any{
			"id":       model.ID,
			"object":   "model",
			"owned_by": model.OwnedBy,
		}
		if model.Created > 0 {
			result["created"] = model.Created
		}
		if model.Type != "" {
			result["type"] = model.Type
		}
		if model.DisplayName != "" {
			result["display_name"] = model.DisplayName
		}
		if model.Version != "" {
			result["version"] = model.Version
		}
		if model.Description != "" {
			result["description"] = model.Description
		}
		contextLength := model.ContextLength
		if contextLength <= 0 {
			contextLength = model.InputTokenLimit
		}
		if contextLength > 0 {
			result["context_length"] = contextLength
		}
		if model.MaxContextLength > 0 {
			result["max_context_length"] = model.MaxContextLength
		}
		maxCompletionTokens := model.MaxCompletionTokens
		if maxCompletionTokens <= 0 {
			maxCompletionTokens = model.OutputTokenLimit
		}
		if maxCompletionTokens > 0 {
			result["max_completion_tokens"] = maxCompletionTokens
		}
		if len(model.SupportedParameters) > 0 {
			result["supported_parameters"] = append([]string(nil), model.SupportedParameters...)
		}
		return result

	case "claude":
		result := map[string]any{
			"id":       model.ID,
			"object":   "model",
			"owned_by": model.OwnedBy,
		}
		if model.Created > 0 {
			result["created_at"] = model.Created
		}
		if model.Type != "" {
			result["type"] = "model"
		}
		if model.DisplayName != "" {
			result["display_name"] = model.DisplayName
		}
		return result

	case "gemini":
		result := map[string]any{}
		if model.Name != "" {
			result["name"] = model.Name
		} else {
			result["name"] = model.ID
		}
		if model.Version != "" {
			result["version"] = model.Version
		}
		if model.DisplayName != "" {
			result["displayName"] = model.DisplayName
		}
		if model.Description != "" {
			result["description"] = model.Description
		}
		if model.InputTokenLimit > 0 {
			result["inputTokenLimit"] = model.InputTokenLimit
		}
		if model.OutputTokenLimit > 0 {
			result["outputTokenLimit"] = model.OutputTokenLimit
		}
		if len(model.SupportedGenerationMethods) > 0 {
			result["supportedGenerationMethods"] = append([]string(nil), model.SupportedGenerationMethods...)
		}
		if len(model.SupportedInputModalities) > 0 {
			result["supportedInputModalities"] = append([]string(nil), model.SupportedInputModalities...)
		}
		if len(model.SupportedOutputModalities) > 0 {
			result["supportedOutputModalities"] = append([]string(nil), model.SupportedOutputModalities...)
		}
		return result

	default:
		// Generic format
		result := map[string]any{
			"id":     model.ID,
			"object": "model",
		}
		if model.OwnedBy != "" {
			result["owned_by"] = model.OwnedBy
		}
		if model.Type != "" {
			result["type"] = model.Type
		}
		if model.Created != 0 {
			result["created"] = model.Created
		}
		return result
	}
}

// CleanupExpiredQuotas removes expired quota tracking entries
func (r *ModelRegistry) CleanupExpiredQuotas() {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	now := time.Now()
	invalidated := false

	for modelID, registration := range r.models {
		for clientID, quotaTime := range registration.QuotaExceededClients {
			if quotaTime != nil && now.Sub(*quotaTime) >= modelQuotaExceededWindow {
				delete(registration.QuotaExceededClients, clientID)
				invalidated = true
				log.Debugf("Cleaned up expired quota tracking for model %s, client %s", modelID, clientID)
			}
		}
	}
	if invalidated {
		r.invalidateAvailableModelsCacheLocked()
	}
}

// GetFirstAvailableModel returns the first available model for the given handler type.
// It prioritizes models by their creation timestamp (newest first) and checks if they have
// available clients that are not suspended or over quota.
//
// Parameters:
//   - handlerType: The API handler type (e.g., "openai", "claude", "gemini")
//
// Returns:
//   - string: The model ID of the first available model, or empty string if none available
//   - error: An error if no models are available
func (r *ModelRegistry) GetFirstAvailableModel(handlerType string) (string, error) {

	// Get all available models for this handler type
	models := r.GetAvailableModels(handlerType)
	if len(models) == 0 {
		return "", fmt.Errorf("no models available for handler type: %s", handlerType)
	}

	// Sort models by creation timestamp (newest first)
	sort.Slice(models, func(i, j int) bool {
		// Extract created timestamps from map
		createdI, okI := models[i]["created"].(int64)
		createdJ, okJ := models[j]["created"].(int64)
		if !okI || !okJ {
			return false
		}
		return createdI > createdJ
	})

	// Find the first model with available clients
	for _, model := range models {
		if modelID, ok := model["id"].(string); ok {
			if audioOnly, _, _ := r.RealtimeRoute(modelID); audioOnly {
				continue
			}
			if count := r.GetModelCount(modelID); count > 0 {
				return modelID, nil
			}
		}
	}

	return "", fmt.Errorf("no available clients for any model in handler type: %s", handlerType)
}

// ClientModelCount reads the registered model total without copying model metadata.
func (r *ModelRegistry) ClientModelCount(clientID string) (int, bool) {
	r.mutex.RLock()
	defer r.mutex.RUnlock()
	models, ok := r.clientModels[clientID]
	return len(models), ok
}

// GetModelsForClient returns the models registered for a specific client.
// Parameters:
//   - clientID: The client identifier (typically auth file name or auth ID)
//
// Returns:
//   - []*ModelInfo: List of models registered for this client, nil if client not found
func (r *ModelRegistry) GetModelsForClient(clientID string) []*ModelInfo {
	r.mutex.RLock()
	defer r.mutex.RUnlock()
	return r.modelsForClientLocked(clientID)
}

func (r *ModelRegistry) modelsForClientLocked(clientID string) []*ModelInfo {
	modelIDs, exists := r.clientModels[clientID]
	if !exists || len(modelIDs) == 0 {
		return nil
	}

	// Try to use client-specific model infos first
	clientInfos := r.clientModelInfos[clientID]

	seen := make(map[string]struct{})
	result := make([]*ModelInfo, 0, len(modelIDs))
	for _, modelID := range modelIDs {
		if _, dup := seen[modelID]; dup {
			continue
		}
		seen[modelID] = struct{}{}

		// Prefer client's own model info to preserve original type/owned_by
		if clientInfos != nil {
			if info, ok := clientInfos[modelID]; ok && info != nil {
				result = append(result, cloneModelInfo(info))
				continue
			}
		}
		// Fallback to global registry (for backwards compatibility)
		if reg, ok := r.models[modelID]; ok && reg.Info != nil {
			result = append(result, cloneModelInfo(reg.Info))
		}
	}
	return result
}

// GetProviderForClient returns the provider currently registered for one client.
func (r *ModelRegistry) GetProviderForClient(clientID string) string {
	if r == nil || strings.TrimSpace(clientID) == "" {
		return ""
	}
	r.mutex.RLock()
	defer r.mutex.RUnlock()
	return r.clientProviders[clientID]
}
