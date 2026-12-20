// Package registry provides centralized model management for all AI service providers.
// It implements a dynamic model registry with reference counting to track active clients
// and automatically hide models when no clients are available or when quota is exceeded.
package registry

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	misc "github.com/router-for-me/CLIProxyAPI/v6/internal/misc"
	log "github.com/sirupsen/logrus"
)

// OpenAIImageModelType marks models that are callable through OpenAI-compatible image endpoints.
const OpenAIImageModelType = "openai-image"

// ModelInfo represents information about an available model
type ModelInfo struct {
	// ID is the unique identifier for the model
	ID string `json:"id"`
	// UpstreamID preserves the provider model ID before aliases and prefixes.
	UpstreamID string `json:"-"`
	// IsCompat is a local API-key model policy, never a public catalog capability.
	IsCompat bool `json:"-"`
	// SupportConfigurationUpdate preserves ordered reasoning changes on capable routes.
	SupportConfigurationUpdate bool `json:"support_configuration_update,omitempty"`
	// Fixed declarations survive client template changes, including explicit opt-outs.
	codexEffortFixed bool
	// Only catalog copies restrict Ultra fallbacks. Ordinary levels and per-route
	// declarations remain independent of other clients sharing the public ID.
	codexUltraExcluded uint8
	// Object type for the model (typically "model")
	Object string `json:"object"`
	// Created timestamp when the model was created
	Created int64 `json:"created"`
	// OwnedBy indicates the organization that owns the model
	OwnedBy string `json:"owned_by"`
	// Type indicates the model type (e.g., "claude", "gemini", "openai")
	Type string `json:"type"`
	// DisplayName is the human-readable name for the model
	DisplayName string `json:"display_name,omitempty"`
	// Name is used for Gemini-style model names
	Name string `json:"name,omitempty"`
	// Version is the model version
	Version string `json:"version,omitempty"`
	// Description provides detailed information about the model
	Description string `json:"description,omitempty"`
	// InputTokenLimit is the maximum input token limit
	InputTokenLimit int `json:"inputTokenLimit,omitempty"`
	// OutputTokenLimit is the maximum output token limit
	OutputTokenLimit int `json:"outputTokenLimit,omitempty"`
	// SupportedGenerationMethods lists supported generation methods
	SupportedGenerationMethods []string `json:"supportedGenerationMethods,omitempty"`
	// ContextLength is the context window size
	ContextLength int `json:"context_length,omitempty"`
	// MaxContextLength carries an explicit configuration override for client catalogs.
	MaxContextLength int `json:"-"`
	// MaxCompletionTokens is the maximum completion tokens
	MaxCompletionTokens int `json:"max_completion_tokens,omitempty"`
	// SupportedParameters lists supported parameters
	SupportedParameters []string `json:"supported_parameters,omitempty"`
	// SupportedInputModalities lists supported input modalities (e.g., TEXT, IMAGE, VIDEO, AUDIO)
	SupportedInputModalities []string `json:"supportedInputModalities,omitempty"`
	// SupportedOutputModalities lists supported output modalities (e.g., TEXT, IMAGE)
	SupportedOutputModalities []string `json:"supportedOutputModalities,omitempty"`
	// SupportsDecisions is set only on routes verified by live account discovery.
	SupportsDecisions bool `json:"-"`
	// SupportsWebSearch indicates this Antigravity model is listed by
	// fetchAvailableModels.webSearchModelIds and can execute native googleSearch.
	SupportsWebSearch bool `json:"supports_web_search,omitempty"`
	// ChatGPTWebInstant marks the credential's cached Instant carrier category.
	ChatGPTWebInstant         bool     `json:"-"`
	ChatGPTWebThinkingDefault bool     `json:"-"`
	ChatGPTWebThinkingEfforts []string `json:"-"`

	// Thinking holds provider-specific reasoning/thinking budget capabilities.
	// This is optional and currently used for Gemini thinking budget normalization.
	Thinking *ThinkingSupport `json:"thinking,omitempty"`

	// UserDefined indicates this model was defined through config file's models[]
	// array (e.g., openai-compatibility.*.models[], *-api-key.models[]).
	// UserDefined models have thinking configuration passed through without validation.
	UserDefined bool `json:"-"`
}

// ClientSupportsWebSearch reports whether one registered client supports
// native Antigravity web search for the resolved upstream model.
func (r *ModelRegistry) ClientSupportsWebSearch(clientID, modelID string) bool {
	clientID = strings.TrimSpace(clientID)
	modelID = normalizeRegistryCapabilityModelID(modelID)
	if clientID == "" || modelID == "" {
		return false
	}

	r.mutex.RLock()
	defer r.mutex.RUnlock()
	for _, info := range r.clientModelInfos[clientID] {
		if info == nil || !info.SupportsWebSearch {
			continue
		}
		upstreamID := info.UpstreamID
		if strings.TrimSpace(upstreamID) == "" {
			upstreamID = info.ID
		}
		if normalizeRegistryCapabilityModelID(upstreamID) == modelID {
			return true
		}
	}
	return false
}

// ChatGPTWebInstantModelForClient reads only the selected client's cached models.
// It does not fetch a catalog or scan other credentials.
func (r *ModelRegistry) ChatGPTWebInstantModelForClient(clientID string) string {
	r.mutex.RLock()
	defer r.mutex.RUnlock()
	selected := ""
	for _, info := range r.clientModelInfos[clientID] {
		if info == nil || !info.ChatGPTWebInstant {
			continue
		}
		model := strings.TrimSpace(info.UpstreamID)
		if model == "" {
			model = strings.TrimSpace(info.ID)
		}
		if model != "" && (selected == "" || model < selected) {
			selected = model
		}
	}
	return selected
}

func normalizeRegistryCapabilityModelID(modelID string) string {
	modelID = strings.ToLower(strings.TrimSpace(modelID))
	if open := strings.LastIndex(modelID, "("); open >= 0 && strings.HasSuffix(modelID, ")") {
		modelID = strings.TrimSpace(modelID[:open])
	}
	return modelID
}

type availableModelsCacheEntry struct {
	models    []map[string]any
	expiresAt time.Time
}

// ThinkingSupport describes a model family's supported internal reasoning budget range.
// Values are interpreted in provider-native token units.
type ThinkingSupport struct {
	// Min is the minimum allowed thinking budget (inclusive).
	Min int `json:"min,omitempty" yaml:"min,omitempty"`
	// Max is the maximum allowed thinking budget (inclusive).
	Max int `json:"max,omitempty" yaml:"max,omitempty"`
	// ZeroAllowed indicates whether 0 is a valid value (to disable thinking).
	ZeroAllowed bool `json:"zero_allowed,omitempty" yaml:"zero-allowed,omitempty"`
	// DynamicAllowed indicates whether -1 is a valid value (dynamic thinking budget).
	DynamicAllowed bool `json:"dynamic_allowed,omitempty" yaml:"dynamic-allowed,omitempty"`
	// Levels defines discrete reasoning effort levels (e.g., "low", "medium", "high").
	// When set, the model uses level-based reasoning instead of token budgets.
	Levels []string `json:"levels,omitempty" yaml:"levels,omitempty"`
	// Modes are picker options independent of the ordered reasoning levels.
	Modes []string `json:"modes,omitempty" yaml:"modes,omitempty"`
}

// ModelRegistration tracks a model's availability
type ModelRegistration struct {
	// Info contains the model metadata
	Info *ModelInfo
	// InfoByProvider maps provider identifiers to specific ModelInfo to support differing capabilities.
	InfoByProvider map[string]*ModelInfo
	// infoClientID and infoClientByProvider retain metadata ownership so a
	// departing client can hand it back to another active registration.
	infoClientID         string
	infoClientByProvider map[string]string
	// Maintained on registration changes so public catalogs need no client scan.
	codexCapabilities codexCatalogCapabilities
	// Model-local fallback order when the metadata owner is gated or suspended.
	codexClients []string
	// Count is the number of active clients that can provide this model
	Count int
	// LastUpdated tracks when this registration was last modified
	LastUpdated time.Time
	// QuotaExceededClients tracks which clients have exceeded quota for this model
	QuotaExceededClients map[string]*time.Time
	// Providers tracks available clients grouped by provider identifier
	Providers map[string]int
	// SuspendedClients tracks temporarily disabled clients keyed by client ID
	SuspendedClients map[string]string
}

// ModelRegistryHook provides optional callbacks for external integrations to track model list changes.
// Hook implementations must be non-blocking and resilient; calls are executed asynchronously and panics are recovered.
type ModelRegistryHook interface {
	OnModelsRegistered(ctx context.Context, provider, clientID string, models []*ModelInfo)
	OnModelsUnregistered(ctx context.Context, provider, clientID string)
}

// ModelRegistry manages the global registry of available models
type ModelRegistry struct {
	routes   membershipChanges
	realtime sync.Map // public model ID -> realtimeRoutes, only for audio models
	// This private projection contains names removed by credential rules only.
	// It never participates in discovery, authorization, or live selection.
	filteredRoutes map[string][]FilteredRoute
	// models maps model ID to registration information
	models map[string]*ModelRegistration
	// clientModels maps client ID to the models it provides
	clientModels map[string][]string
	// clientModelInfos maps client ID to a map of model ID -> ModelInfo
	// This preserves the original model info provided by each client
	clientModelInfos map[string]map[string]*ModelInfo
	// clientProviders maps client ID to its provider identifier
	clientProviders map[string]string
	// mutex ensures thread-safe access to the registry
	mutex *sync.RWMutex
	// availableModelsCache stores per-handler snapshots for GetAvailableModels.
	availableModelsCache    map[string]availableModelsCacheEntry
	clientModelAvailability func() ClientModelAvailability
	// hook is an optional callback sink for model registration changes
	hook ModelRegistryHook
}

// Global model registry instance
var globalRegistry *ModelRegistry
var registryOnce sync.Once

// GetGlobalRegistry returns the global model registry instance
func GetGlobalRegistry() *ModelRegistry {
	registryOnce.Do(func() {
		globalRegistry = &ModelRegistry{
			models:               make(map[string]*ModelRegistration),
			clientModels:         make(map[string][]string),
			clientModelInfos:     make(map[string]map[string]*ModelInfo),
			clientProviders:      make(map[string]string),
			availableModelsCache: make(map[string]availableModelsCacheEntry),
			mutex:                &sync.RWMutex{},
		}
	})
	return globalRegistry
}
func (r *ModelRegistry) ensureAvailableModelsCacheLocked() {
	if r.availableModelsCache == nil {
		r.availableModelsCache = make(map[string]availableModelsCacheEntry)
	}
}

func (r *ModelRegistry) invalidateAvailableModelsCacheLocked() {
	if len(r.availableModelsCache) == 0 {
		return
	}
	clear(r.availableModelsCache)
}

// LookupModelInfo searches dynamic registry (provider-specific > global) then static definitions.
func LookupModelInfo(modelID string, provider ...string) *ModelInfo {
	modelID = strings.TrimSpace(modelID)
	if modelID == "" {
		return nil
	}

	p := ""
	if len(provider) > 0 {
		p = strings.ToLower(strings.TrimSpace(provider[0]))
	}

	if info := GetGlobalRegistry().GetModelInfo(modelID, p); info != nil {
		return info
	}
	info := LookupStaticModelInfo(modelID)
	if info != nil && p != "" && p != "codex" {
		info.SupportConfigurationUpdate = false
	}
	return info
}

// SetHook sets an optional hook for observing model registration changes.
func (r *ModelRegistry) SetHook(hook ModelRegistryHook) {
	if r == nil {
		return
	}
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.hook = hook
}

const defaultModelRegistryHookTimeout = 5 * time.Second
const modelQuotaExceededWindow = 5 * time.Minute

func (r *ModelRegistry) triggerModelsRegistered(provider, clientID string) {
	hook := r.hook
	if hook == nil {
		return
	}
	// Hooks receive the same provider-scoped declarations as the stored routes.
	modelsCopy := r.modelsForClientLocked(clientID)
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				log.Errorf("model registry hook OnModelsRegistered panic: %v", recovered)
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), defaultModelRegistryHookTimeout)
		defer cancel()
		hook.OnModelsRegistered(ctx, provider, clientID, modelsCopy)
	}()
}

func (r *ModelRegistry) triggerModelsUnregistered(provider, clientID string) {
	hook := r.hook
	if hook == nil {
		return
	}
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				log.Errorf("model registry hook OnModelsUnregistered panic: %v", recovered)
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), defaultModelRegistryHookTimeout)
		defer cancel()
		hook.OnModelsUnregistered(ctx, provider, clientID)
	}()
}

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
