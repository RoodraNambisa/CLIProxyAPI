// Package registry provides centralized model management for all AI service providers.
// It implements a dynamic model registry with reference counting to track active clients
// and automatically hide models when no clients are available or when quota is exceeded.
package registry

import (
	"context"
	"strings"
	"sync"
	"time"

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

// NewModelRegistry creates independent membership, availability and cooldown state.
// A fresh registry shares no registrations, hooks or snapshots with the default.
func NewModelRegistry() *ModelRegistry {
	return &ModelRegistry{
		models:               make(map[string]*ModelRegistration),
		clientModels:         make(map[string][]string),
		clientModelInfos:     make(map[string]map[string]*ModelInfo),
		clientProviders:      make(map[string]string),
		availableModelsCache: make(map[string]availableModelsCacheEntry),
		mutex:                &sync.RWMutex{},
	}
}

// GetGlobalRegistry returns the global model registry instance
func GetGlobalRegistry() *ModelRegistry {
	registryOnce.Do(func() {
		globalRegistry = NewModelRegistry()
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
	return GetGlobalRegistry().LookupModelInfo(modelID, provider...)
}

// LookupModelInfo prioritizes this directory's routes before static definitions.
func (r *ModelRegistry) LookupModelInfo(modelID string, provider ...string) *ModelInfo {
	modelID = strings.TrimSpace(modelID)
	if modelID == "" {
		return nil
	}

	p := ""
	if len(provider) > 0 {
		p = strings.ToLower(strings.TrimSpace(provider[0]))
	}

	if info := r.GetModelInfo(modelID, p); info != nil {
		return info
	}
	info := LookupStaticModelInfoForProvider(modelID, p)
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
