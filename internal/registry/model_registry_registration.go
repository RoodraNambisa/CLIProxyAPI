package registry

import (
	"slices"
	"sort"
	"strings"
	"time"

	misc "github.com/router-for-me/CLIProxyAPI/v6/internal/misc"
	log "github.com/sirupsen/logrus"
)

// RegisterClient registers a client and its supported models
// Parameters:
//   - clientID: Unique identifier for the client
//   - clientProvider: Provider name (e.g., "gemini", "claude", "openai")
//   - models: List of models that this client can provide
func (r *ModelRegistry) RegisterClient(clientID, clientProvider string, models []*ModelInfo) {
	r.registerClient(clientID, clientProvider, models, true, nil)
}

// RegisterClientPreservingState updates a client's model catalog while retaining
// cooldown and suspension state for model IDs that remain registered.
func (r *ModelRegistry) RegisterClientPreservingState(clientID, clientProvider string, models []*ModelInfo) {
	r.registerClient(clientID, clientProvider, models, false, nil)
}

func (r *ModelRegistry) registerClient(clientID, clientProvider string, models []*ModelInfo, resetTransientState bool, hidden []FilteredRoute) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.ensureAvailableModelsCacheLocked()

	if len(hidden) > 0 {
		if r.filteredRoutes == nil {
			r.filteredRoutes = make(map[string][]FilteredRoute)
		}
		r.filteredRoutes[clientID] = hidden
	} else {
		delete(r.filteredRoutes, clientID)
	}
	provider := strings.ToLower(clientProvider)
	uniqueModelIDs := make([]string, 0, len(models))
	newModels := make(map[string]*ModelInfo, len(models))
	newCounts := make(map[string]int, len(models))
	for _, model := range models {
		if model == nil || model.ID == "" {
			continue
		}
		if previous, exists := newModels[model.ID]; exists {
			// A compatibility alias can rotate across multiple sources. Keep
			// the text route visible whenever one of its sources is text.
			if provider != "codex" && model.Type == "openai-compatibility" &&
				realtimeSource(previous).ID != "" && realtimeSource(model).ID == "" {
				newModels[model.ID] = model
			}
			continue
		}
		if model.codexUltraExcluded != 0 || provider != "codex" && model.SupportConfigurationUpdate {
			// A republished catalog record starts a new route declaration.
			declaration := *model
			declaration.codexUltraExcluded = 0
			if provider != "codex" {
				declaration.SupportConfigurationUpdate = false
			}
			model = &declaration
		}
		newModels[model.ID] = model
		newCounts[model.ID] = 1
		uniqueModelIDs = append(uniqueModelIDs, model.ID)
	}

	if len(uniqueModelIDs) == 0 {
		// No models supplied; unregister existing client state if present.
		r.unregisterClientInternal(clientID)
		delete(r.clientModels, clientID)
		delete(r.clientModelInfos, clientID)
		delete(r.clientProviders, clientID)
		r.invalidateAvailableModelsCacheLocked()
		misc.LogCredentialSeparator()
		return
	}

	now := time.Now()

	oldModels, hadExisting := r.clientModels[clientID]
	oldProvider := r.clientProviders[clientID]
	providerChanged := oldProvider != provider
	if providerChanged || !slices.Equal(oldModels, uniqueModelIDs) {
		r.routes.add(clientID)
	}
	if !hadExisting {
		// Pure addition path.
		for _, modelID := range uniqueModelIDs {
			model := newModels[modelID]
			r.addModelRegistration(clientID, modelID, provider, model, now)
		}
		r.clientModels[clientID] = append([]string(nil), uniqueModelIDs...)
		r.replaceClientModelInfosLocked(clientID, provider, newModels)
		if provider != "" {
			r.clientProviders[clientID] = provider
		} else {
			delete(r.clientProviders, clientID)
		}
		r.invalidateAvailableModelsCacheLocked()
		r.triggerModelsRegistered(provider, clientID)
		log.Debugf("Registered client %s from provider %s with %d models", clientID, clientProvider, len(uniqueModelIDs))
		misc.LogCredentialSeparator()
		return
	}

	oldCounts := make(map[string]int, len(oldModels))
	for _, id := range oldModels {
		oldCounts[id]++
	}

	added := make([]string, 0)
	for _, id := range uniqueModelIDs {
		if oldCounts[id] == 0 {
			added = append(added, id)
		}
	}

	removed := make([]string, 0)
	for id := range oldCounts {
		if newCounts[id] == 0 {
			removed = append(removed, id)
		}
	}

	// Handle provider change for overlapping models before modifications.
	if providerChanged && oldProvider != "" {
		for id, newCount := range newCounts {
			if newCount == 0 {
				continue
			}
			oldCount := oldCounts[id]
			if oldCount == 0 {
				continue
			}
			toRemove := newCount
			if oldCount < toRemove {
				toRemove = oldCount
			}
			if reg, ok := r.models[id]; ok && reg.Providers != nil {
				if count, okProv := reg.Providers[oldProvider]; okProv {
					if count <= toRemove {
						delete(reg.Providers, oldProvider)
						if reg.InfoByProvider != nil {
							delete(reg.InfoByProvider, oldProvider)
						}
						if reg.infoClientByProvider != nil {
							delete(reg.infoClientByProvider, oldProvider)
						}
					} else {
						reg.Providers[oldProvider] = count - toRemove
					}
				}
			}
		}
	}

	// Apply removals first to keep counters accurate.
	for _, id := range removed {
		oldCount := oldCounts[id]
		for i := 0; i < oldCount; i++ {
			r.removeModelRegistration(clientID, id, oldProvider, now, true)
		}
	}

	for id, oldCount := range oldCounts {
		newCount := newCounts[id]
		if newCount == 0 || oldCount <= newCount {
			continue
		}
		overage := oldCount - newCount
		for i := 0; i < overage; i++ {
			r.removeModelRegistration(clientID, id, oldProvider, now, false)
		}
	}

	// Apply additions.
	for id, newCount := range newCounts {
		oldCount := oldCounts[id]
		if newCount <= oldCount {
			continue
		}
		model := newModels[id]
		diff := newCount - oldCount
		for i := 0; i < diff; i++ {
			r.addModelRegistration(clientID, id, provider, model, now)
		}
	}

	// Update metadata for models that remain associated with the client.
	addedSet := make(map[string]struct{}, len(added))
	for _, id := range added {
		addedSet[id] = struct{}{}
	}
	for _, id := range uniqueModelIDs {
		model := newModels[id]
		if reg, ok := r.models[id]; ok {
			reg.Info = cloneModelInfo(model)
			reg.infoClientID = clientID
			if provider != "" {
				if reg.InfoByProvider == nil {
					reg.InfoByProvider = make(map[string]*ModelInfo)
				}
				if reg.infoClientByProvider == nil {
					reg.infoClientByProvider = make(map[string]string)
				}
				reg.InfoByProvider[provider] = cloneModelInfo(model)
				reg.infoClientByProvider[provider] = clientID
			}
			reg.LastUpdated = now
			if resetTransientState || providerChanged {
				// Re-registering an existing client/model binding starts a fresh registry
				// snapshot for that binding. Cooldown and suspension are transient
				// scheduling state and must not survive this reconciliation step.
				if reg.QuotaExceededClients != nil {
					delete(reg.QuotaExceededClients, clientID)
				}
				if reg.SuspendedClients != nil {
					delete(reg.SuspendedClients, clientID)
				}
			}
			if providerChanged && provider != "" {
				if _, newlyAdded := addedSet[id]; newlyAdded {
					continue
				}
				overlapCount := newCounts[id]
				if oldCount := oldCounts[id]; oldCount < overlapCount {
					overlapCount = oldCount
				}
				if overlapCount <= 0 {
					continue
				}
				if reg.Providers == nil {
					reg.Providers = make(map[string]int)
				}
				reg.Providers[provider] += overlapCount
			}
		}
	}

	// Update client bookkeeping.
	if len(uniqueModelIDs) > 0 {
		r.clientModels[clientID] = append([]string(nil), uniqueModelIDs...)
	} else {
		delete(r.clientModels, clientID)
	}
	r.replaceClientModelInfosLocked(clientID, provider, newModels)
	if provider != "" {
		r.clientProviders[clientID] = provider
	} else {
		delete(r.clientProviders, clientID)
	}
	affectedModels := make(map[string]struct{}, len(oldCounts)+len(newCounts))
	for id := range oldCounts {
		affectedModels[id] = struct{}{}
	}
	for id := range newCounts {
		affectedModels[id] = struct{}{}
	}
	for id := range affectedModels {
		r.rebindModelInfoOwnersLocked(id)
	}

	r.invalidateAvailableModelsCacheLocked()
	r.triggerModelsRegistered(provider, clientID)
	if len(added) == 0 && len(removed) == 0 && !providerChanged {
		// Only metadata (e.g., display name) changed; skip separator when no log output.
		return
	}

	log.Debugf("Reconciled client %s (provider %s) models: +%d, -%d", clientID, provider, len(added), len(removed))
	misc.LogCredentialSeparator()
}

// replaceClientModelInfosLocked updates ownership before clientProviders changes.
// The old and new sets are both deduplicated by public model ID.
func (r *ModelRegistry) replaceClientModelInfosLocked(clientID, provider string, models map[string]*ModelInfo) {
	wasCodex := r.clientProviders[clientID] == "codex"
	for id, old := range r.clientModelInfos[clientID] {
		if models[id] == nil {
			r.replaceRealtimeLocked(id, old, nil)
		}
		if reg := r.models[id]; wasCodex && reg != nil {
			reg.codexCapabilities.add(old, -1)
			if provider != "codex" || models[id] == nil {
				if i := slices.Index(reg.codexClients, clientID); i >= 0 {
					reg.codexClients = slices.Delete(reg.codexClients, i, i+1)
				}
			}
		}
	}
	if len(models) == 0 {
		delete(r.clientModelInfos, clientID)
		return
	}
	infos := make(map[string]*ModelInfo, len(models))
	for id, model := range models {
		infos[id] = cloneModelInfo(model)
		r.replaceRealtimeLocked(id, r.clientModelInfos[clientID][id], model)
		if provider == "codex" {
			reg := r.models[id]
			reg.codexCapabilities.add(model, 1)
			if !wasCodex || r.clientModelInfos[clientID][id] == nil {
				reg.codexClients = append(reg.codexClients, clientID)
			}
		}
	}
	r.clientModelInfos[clientID] = infos
}

func (r *ModelRegistry) addModelRegistration(clientID, modelID, provider string, model *ModelInfo, now time.Time) {
	if model == nil || modelID == "" {
		return
	}
	if existing, exists := r.models[modelID]; exists {
		existing.Count++
		existing.LastUpdated = now
		existing.Info = cloneModelInfo(model)
		existing.infoClientID = clientID
		if existing.SuspendedClients == nil {
			existing.SuspendedClients = make(map[string]string)
		}
		if existing.InfoByProvider == nil {
			existing.InfoByProvider = make(map[string]*ModelInfo)
		}
		if existing.infoClientByProvider == nil {
			existing.infoClientByProvider = make(map[string]string)
		}
		if provider != "" {
			if existing.Providers == nil {
				existing.Providers = make(map[string]int)
			}
			existing.Providers[provider]++
			existing.InfoByProvider[provider] = cloneModelInfo(model)
			existing.infoClientByProvider[provider] = clientID
		}
		log.Debugf("Incremented count for model %s, now %d clients", modelID, existing.Count)
		return
	}

	registration := &ModelRegistration{
		Info:                 cloneModelInfo(model),
		InfoByProvider:       make(map[string]*ModelInfo),
		infoClientID:         clientID,
		infoClientByProvider: make(map[string]string),
		Count:                1,
		LastUpdated:          now,
		QuotaExceededClients: make(map[string]*time.Time),
		SuspendedClients:     make(map[string]string),
	}
	if provider != "" {
		registration.Providers = map[string]int{provider: 1}
		registration.InfoByProvider[provider] = cloneModelInfo(model)
		registration.infoClientByProvider[provider] = clientID
	}
	r.models[modelID] = registration
	log.Debugf("Registered new model %s from provider %s", modelID, provider)
}

func (r *ModelRegistry) removeModelRegistration(clientID, modelID, provider string, now time.Time, clearClientState bool) {
	registration, exists := r.models[modelID]
	if !exists {
		return
	}
	registration.Count--
	registration.LastUpdated = now
	if clearClientState && registration.QuotaExceededClients != nil {
		delete(registration.QuotaExceededClients, clientID)
	}
	if clearClientState && registration.SuspendedClients != nil {
		delete(registration.SuspendedClients, clientID)
	}
	if registration.Count < 0 {
		registration.Count = 0
	}
	if provider != "" && registration.Providers != nil {
		if count, ok := registration.Providers[provider]; ok {
			if count <= 1 {
				delete(registration.Providers, provider)
				if registration.InfoByProvider != nil {
					delete(registration.InfoByProvider, provider)
				}
				if registration.infoClientByProvider != nil {
					delete(registration.infoClientByProvider, provider)
				}
			} else {
				registration.Providers[provider] = count - 1
			}
		}
	}
	log.Debugf("Decremented count for model %s, now %d clients", modelID, registration.Count)
	if registration.Count <= 0 {
		delete(r.models, modelID)
		log.Debugf("Removed model %s as no clients remain", modelID)
	}
}

func cloneModelInfo(model *ModelInfo) *ModelInfo {
	if model == nil {
		return nil
	}
	copyModel := *model
	if len(model.ChatGPTWebThinkingEfforts) > 0 {
		copyModel.ChatGPTWebThinkingEfforts = append([]string(nil), model.ChatGPTWebThinkingEfforts...)
	}
	if len(model.SupportedGenerationMethods) > 0 {
		copyModel.SupportedGenerationMethods = append([]string(nil), model.SupportedGenerationMethods...)
	}
	if len(model.SupportedParameters) > 0 {
		copyModel.SupportedParameters = append([]string(nil), model.SupportedParameters...)
	}
	if len(model.SupportedInputModalities) > 0 {
		copyModel.SupportedInputModalities = append([]string(nil), model.SupportedInputModalities...)
	}
	if len(model.SupportedOutputModalities) > 0 {
		copyModel.SupportedOutputModalities = append([]string(nil), model.SupportedOutputModalities...)
	}
	if model.Thinking != nil {
		copyThinking := *model.Thinking
		copyThinking.Modes = append([]string(nil), model.Thinking.Modes...)
		if len(model.Thinking.Levels) > 0 {
			copyThinking.Levels = append([]string(nil), model.Thinking.Levels...)
		}
		copyModel.Thinking = &copyThinking
	}
	return &copyModel
}

// UnregisterClient removes a client and decrements counts for its models
// Parameters:
//   - clientID: Unique identifier for the client to remove
func (r *ModelRegistry) UnregisterClient(clientID string) {
	r.mutex.Lock()
	delete(r.filteredRoutes, clientID)
	defer r.mutex.Unlock()
	r.unregisterClientInternal(clientID)
	r.invalidateAvailableModelsCacheLocked()
}

// unregisterClientInternal performs the actual client unregistration (internal, no locking)
func (r *ModelRegistry) unregisterClientInternal(clientID string) {
	models, exists := r.clientModels[clientID]
	provider, hasProvider := r.clientProviders[clientID]
	if !exists {
		if hasProvider {
			delete(r.clientProviders, clientID)
		}
		return
	}

	r.routes.add(clientID)
	affectedModels := make(map[string]struct{}, len(models))
	now := time.Now()
	for _, modelID := range models {
		affectedModels[modelID] = struct{}{}
		if registration, isExists := r.models[modelID]; isExists {
			registration.Count--
			registration.LastUpdated = now

			// Remove quota tracking for this client
			delete(registration.QuotaExceededClients, clientID)
			if registration.SuspendedClients != nil {
				delete(registration.SuspendedClients, clientID)
			}

			if hasProvider && registration.Providers != nil {
				if count, ok := registration.Providers[provider]; ok {
					if count <= 1 {
						delete(registration.Providers, provider)
						if registration.InfoByProvider != nil {
							delete(registration.InfoByProvider, provider)
						}
						if registration.infoClientByProvider != nil {
							delete(registration.infoClientByProvider, provider)
						}
					} else {
						registration.Providers[provider] = count - 1
					}
				}
			}

			log.Debugf("Decremented count for model %s, now %d clients", modelID, registration.Count)

			// Remove model if no clients remain
			if registration.Count <= 0 {
				delete(r.models, modelID)
				log.Debugf("Removed model %s as no clients remain", modelID)
			}
		}
	}

	delete(r.clientModels, clientID)
	r.replaceClientModelInfosLocked(clientID, "", nil)
	if hasProvider {
		delete(r.clientProviders, clientID)
	}
	for modelID := range affectedModels {
		r.rebindModelInfoOwnersLocked(modelID)
	}
	log.Debugf("Unregistered client %s", clientID)
	// Separator line after completing client unregistration (after the summary line)
	misc.LogCredentialSeparator()
	r.triggerModelsUnregistered(provider, clientID)
}

func (r *ModelRegistry) rebindModelInfoOwnersLocked(modelID string) {
	registration := r.models[modelID]
	if registration == nil {
		return
	}
	clientIDs := make([]string, 0, len(r.clientModelInfos))
	for clientID := range r.clientModelInfos {
		clientIDs = append(clientIDs, clientID)
	}
	sort.Strings(clientIDs)

	clientModelInfo := func(clientID string) *ModelInfo {
		if clientID == "" {
			return nil
		}
		return r.clientModelInfos[clientID][modelID]
	}
	if clientModelInfo(registration.infoClientID) == nil {
		registration.Info = nil
		registration.infoClientID = ""
		for _, clientID := range clientIDs {
			if info := clientModelInfo(clientID); info != nil {
				registration.Info = cloneModelInfo(info)
				registration.infoClientID = clientID
				break
			}
		}
	}

	if registration.InfoByProvider == nil {
		registration.InfoByProvider = make(map[string]*ModelInfo)
	}
	if registration.infoClientByProvider == nil {
		registration.infoClientByProvider = make(map[string]string)
	}
	for provider := range registration.InfoByProvider {
		if registration.Providers == nil || registration.Providers[provider] <= 0 {
			delete(registration.InfoByProvider, provider)
			delete(registration.infoClientByProvider, provider)
		}
	}
	for provider, count := range registration.Providers {
		if count <= 0 {
			continue
		}
		owner := registration.infoClientByProvider[provider]
		if info := clientModelInfo(owner); info != nil && r.clientProviders[owner] == provider {
			continue
		}
		delete(registration.InfoByProvider, provider)
		delete(registration.infoClientByProvider, provider)
		for _, clientID := range clientIDs {
			if r.clientProviders[clientID] != provider {
				continue
			}
			if info := clientModelInfo(clientID); info != nil {
				registration.InfoByProvider[provider] = cloneModelInfo(info)
				registration.infoClientByProvider[provider] = clientID
				break
			}
		}
	}
}

// SetModelQuotaExceeded marks a model as quota exceeded for a specific client
// Parameters:
//   - clientID: The client that exceeded quota
//   - modelID: The model that exceeded quota
func (r *ModelRegistry) SetModelQuotaExceeded(clientID, modelID string) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.ensureAvailableModelsCacheLocked()

	if registration, exists := r.models[modelID]; exists {
		now := time.Now()
		registration.QuotaExceededClients[clientID] = &now
		r.invalidateAvailableModelsCacheLocked()
		log.Debugf("Marked model %s as quota exceeded for client %s", modelID, clientID)
	}
}

// ClearModelQuotaExceeded removes quota exceeded status for a model and client
// Parameters:
//   - clientID: The client to clear quota status for
//   - modelID: The model to clear quota status for
func (r *ModelRegistry) ClearModelQuotaExceeded(clientID, modelID string) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.ensureAvailableModelsCacheLocked()

	if registration, exists := r.models[modelID]; exists {
		delete(registration.QuotaExceededClients, clientID)
		r.invalidateAvailableModelsCacheLocked()
		// log.Debugf("Cleared quota exceeded status for model %s and client %s", modelID, clientID)
	}
}

// SuspendClientModel marks a client's model as temporarily unavailable until explicitly resumed.
// Parameters:
//   - clientID: The client to suspend
//   - modelID: The model affected by the suspension
//   - reason: Current suspension reason, replacing any previous reason
func (r *ModelRegistry) SuspendClientModel(clientID, modelID, reason string) {
	if clientID == "" || modelID == "" {
		return
	}
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.ensureAvailableModelsCacheLocked()

	registration, exists := r.models[modelID]
	if !exists || registration == nil {
		return
	}
	if registration.SuspendedClients == nil {
		registration.SuspendedClients = make(map[string]string)
	}
	if previous, already := registration.SuspendedClients[clientID]; already && previous == reason {
		return
	}
	registration.SuspendedClients[clientID] = reason
	registration.LastUpdated = time.Now()
	r.invalidateAvailableModelsCacheLocked()
	if reason != "" {
		log.Debugf("Suspended client %s for model %s: %s", clientID, modelID, reason)
	} else {
		log.Debugf("Suspended client %s for model %s", clientID, modelID)
	}
}

// ResumeClientModel clears a previous suspension so the client counts toward availability again.
// Parameters:
//   - clientID: The client to resume
//   - modelID: The model being resumed
func (r *ModelRegistry) ResumeClientModel(clientID, modelID string) {
	if clientID == "" || modelID == "" {
		return
	}
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.ensureAvailableModelsCacheLocked()

	registration, exists := r.models[modelID]
	if !exists || registration == nil || registration.SuspendedClients == nil {
		return
	}
	if _, ok := registration.SuspendedClients[clientID]; !ok {
		return
	}
	delete(registration.SuspendedClients, clientID)
	registration.LastUpdated = time.Now()
	r.invalidateAvailableModelsCacheLocked()
	log.Debugf("Resumed client %s for model %s", clientID, modelID)
}
