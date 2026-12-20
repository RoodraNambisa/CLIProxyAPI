package registry

import (
	"slices"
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

	next := collectModelDeclarations(provider, models)
	if len(next.ids) == 0 {
		r.unregisterClientInternal(clientID)
		r.invalidateAvailableModelsCacheLocked()
		return
	}
	previous, existing := r.clientModels[clientID]
	oldProvider := r.clientProviders[clientID]
	if oldProvider != provider || !slices.Equal(previous, next.ids) {
		r.routes.add(clientID)
	}
	added, removed := r.reconcileModelsLocked(clientID, provider, next, resetTransientState)
	r.invalidateAvailableModelsCacheLocked()
	r.triggerModelsRegistered(provider, clientID)
	if !existing {
		log.Debugf("Registered client %s from provider %s with %d models", clientID, clientProvider, len(next.ids))
	} else if added != 0 || removed != 0 || oldProvider != provider {
		log.Debugf("Reconciled client %s (provider %s) models: +%d, -%d", clientID, provider, added, removed)
	} else {
		return
	}
	misc.LogCredentialSeparator()
}

// IDs preserve the advertised order. A client contributes at most one
// registration per public name, even if an alias has several upstream models.
type modelDeclarations struct {
	ids  []string
	info map[string]*ModelInfo
}

func collectModelDeclarations(provider string, models []*ModelInfo) modelDeclarations {
	out := modelDeclarations{ids: make([]string, 0, len(models)), info: make(map[string]*ModelInfo, len(models))}
	for _, model := range models {
		if model == nil || model.ID == "" {
			continue
		}
		if first, found := out.info[model.ID]; found {
			// Compatibility aliases prefer a textual source over a live-only one.
			if provider == "codex" || model.Type != "openai-compatibility" || realtimeSource(first).ID == "" || realtimeSource(model).ID != "" {
				continue
			}
		} else {
			out.ids = append(out.ids, model.ID)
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

		out.info[model.ID] = model
	}
	return out
}

func (r *ModelRegistry) reconcileModelsLocked(clientID, provider string, next modelDeclarations, reset bool) (added, removed int) {
	previous := r.clientModelInfos[clientID]
	oldProvider := r.clientProviders[clientID]
	changed := provider != oldProvider
	now := time.Now()
	for id := range previous {
		if next.info[id] == nil {
			r.removeModelRegistration(clientID, id, oldProvider, now)
			removed++
		}
	}
	for _, id := range next.ids {
		model := next.info[id]
		reg := r.models[id]
		if previous[id] == nil || reg == nil {
			r.addModelRegistration(clientID, id, provider, model, now)
			added++
			continue
		}
		if changed {
			reg.removeProvider(oldProvider)
			reg.addProvider(provider)
		}
		reg.publishInfo(clientID, provider, model, now)
		if reset || changed {
			reg.clearSchedulingState(clientID)
		}
	}
	r.clientModels[clientID] = next.ids
	r.replaceClientModelInfosLocked(clientID, provider, next.info)
	if provider != "" {
		r.clientProviders[clientID] = provider
	} else {
		delete(r.clientProviders, clientID)
	}
	// New and retained bindings already own fresh metadata. Rebind only
	// removed models and models that may have lost a provider's owner.
	if removed != 0 || changed {
		for id := range previous {
			if changed || next.info[id] == nil {
				r.rebindModelInfoOwnersLocked(id)
			}
		}
	}
	return added, removed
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

func (reg *ModelRegistration) removeProvider(provider string) {
	if provider == "" {
		return
	}
	if reg.Providers[provider] > 1 {
		reg.Providers[provider]--
		return
	}
	delete(reg.Providers, provider)
	delete(reg.InfoByProvider, provider)
	delete(reg.infoClientByProvider, provider)
}

func (reg *ModelRegistration) addProvider(provider string) {
	if provider == "" {
		return
	}
	if reg.Providers == nil {
		reg.Providers = make(map[string]int)
	}
	reg.Providers[provider]++
}

func (reg *ModelRegistration) clearSchedulingState(clientID string) {
	delete(reg.QuotaExceededClients, clientID)
	delete(reg.SuspendedClients, clientID)
}

func (reg *ModelRegistration) publishInfo(clientID, provider string, model *ModelInfo, now time.Time) {
	reg.Info = cloneModelInfo(model)
	reg.infoClientID = clientID
	reg.LastUpdated = now
	if provider == "" {
		return
	}
	if reg.InfoByProvider == nil {
		reg.InfoByProvider = make(map[string]*ModelInfo)
	}
	if reg.infoClientByProvider == nil {
		reg.infoClientByProvider = make(map[string]string)
	}
	reg.InfoByProvider[provider] = cloneModelInfo(model)
	reg.infoClientByProvider[provider] = clientID
}

func (r *ModelRegistry) addModelRegistration(clientID, modelID, provider string, model *ModelInfo, now time.Time) {
	reg := r.models[modelID]
	if reg == nil {
		reg = &ModelRegistration{QuotaExceededClients: make(map[string]*time.Time), SuspendedClients: make(map[string]string), InfoByProvider: make(map[string]*ModelInfo), infoClientByProvider: make(map[string]string)}
		r.models[modelID] = reg
	}
	reg.Count++
	reg.addProvider(provider)
	reg.publishInfo(clientID, provider, model, now)
	if reg.Count == 1 {
		log.Debugf("Registered new model %s from provider %s", modelID, provider)
	} else {
		log.Debugf("Incremented count for model %s, now %d clients", modelID, reg.Count)
	}
}

func (r *ModelRegistry) removeModelRegistration(clientID, modelID, provider string, now time.Time) {
	registration := r.models[modelID]
	if registration == nil {
		return
	}
	registration.Count--
	registration.LastUpdated = now
	registration.clearSchedulingState(clientID)
	registration.removeProvider(provider)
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

	now := time.Now()
	for _, id := range models {
		r.removeModelRegistration(clientID, id, provider, now)
	}
	delete(r.clientModels, clientID)
	r.replaceClientModelInfosLocked(clientID, "", nil)
	if hasProvider {
		delete(r.clientProviders, clientID)
	}

	for _, modelID := range models {
		r.rebindModelInfoOwnersLocked(modelID)
	}
	log.Debugf("Unregistered client %s", clientID)
	// Separator line after completing client unregistration (after the summary line)
	misc.LogCredentialSeparator()
	r.triggerModelsUnregistered(provider, clientID)
}

// Find the lexicographically first surviving owner only when an owner has
// departed. Avoid sorting every client for every model during a hot reload.
func (r *ModelRegistry) modelInfoOwnerLocked(modelID, provider string) (string, *ModelInfo) {
	var owner string
	var selected *ModelInfo
	for clientID, models := range r.clientModelInfos {
		if provider != "" && r.clientProviders[clientID] != provider {
			continue
		}
		if candidate := models[modelID]; candidate != nil && (selected == nil || clientID < owner) {
			owner, selected = clientID, candidate
		}
	}
	return owner, cloneModelInfo(selected)
}

func (r *ModelRegistry) rebindModelInfoOwnersLocked(modelID string) {
	reg := r.models[modelID]
	if reg == nil {
		return
	}
	if r.clientModelInfos[reg.infoClientID][modelID] == nil {
		reg.infoClientID, reg.Info = r.modelInfoOwnerLocked(modelID, "")
	}
	for provider := range reg.Providers {
		owner := reg.infoClientByProvider[provider]
		if r.clientProviders[owner] == provider && r.clientModelInfos[owner][modelID] != nil {
			continue
		}
		replacement, info := r.modelInfoOwnerLocked(modelID, provider)
		if info == nil {
			delete(reg.InfoByProvider, provider)
			delete(reg.infoClientByProvider, provider)
			continue
		}
		reg.InfoByProvider[provider] = info
		reg.infoClientByProvider[provider] = replacement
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
