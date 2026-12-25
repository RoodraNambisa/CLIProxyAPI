package cliproxy

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// ModelInfo re-exports the registry model info structure.
type ModelInfo = registry.ModelInfo

// WithCustomProviderModels declares the models of an SDK executor for
// initial loading and subsequent credential changes. Register the executor
// on the supplied core manager before startup. Built-in and configured
// compatibility catalogs retain precedence. An empty list clears the option.
func (b *Builder) WithCustomProviderModels(provider string, models []*ModelInfo) *Builder {
	key := strings.ToLower(strings.TrimSpace(provider))
	if key == "" {
		return b
	}
	snapshot := registry.SnapshotCustomModels(models)
	if len(snapshot) == 0 {
		delete(b.customModels, key)
		return b
	}
	if b.customModels == nil {
		b.customModels = make(map[string][]*ModelInfo)
	}
	b.customModels[key] = snapshot
	return b
}

// ModelRegistryHook re-exports the registry hook interface for external integrations.
type ModelRegistryHook = registry.ModelRegistryHook

// ModelRegistry describes registry operations consumed by external callers.
type ModelRegistry interface {
	RegisterClient(clientID, clientProvider string, models []*ModelInfo)
	UnregisterClient(clientID string)
	SetModelQuotaExceeded(clientID, modelID string)
	ClearModelQuotaExceeded(clientID, modelID string)
	ClientSupportsModel(clientID, modelID string) bool
	GetAvailableModels(handlerType string) []map[string]any
	GetAvailableModelsByProvider(provider string) []*ModelInfo
}

// Bind registration, filtering and removal to the manager used for selection.
func (s *Service) modelDirectory() *coreauth.ModelDirectory {
	if s == nil {
		return registry.GetGlobalRegistry()
	}
	return s.coreManager.ModelDirectory()
}

// ModelRegistry returns this service's registration target. Isolated
// builders keep registration, lookup and removal local to this directory.
func (s *Service) ModelRegistry() ModelRegistry { return s.modelDirectory() }

// GlobalModelRegistry returns the shared registry instance.
func GlobalModelRegistry() ModelRegistry {
	return registry.GetGlobalRegistry()
}

// SetGlobalModelRegistryHook registers an optional hook on the shared global registry instance.
func SetGlobalModelRegistryHook(hook ModelRegistryHook) {
	registry.GetGlobalRegistry().SetHook(hook)
}
