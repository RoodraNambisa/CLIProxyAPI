package auth

import "github.com/router-for-me/CLIProxyAPI/v6/internal/registry"

// The SDK default is chosen once at construction. No selector or result
// handler looks up the process-wide registry during an attempt.
func defaultModelRegistry() managerRegistry {
	return registry.GetGlobalRegistry()
}

// Keep provider shard invalidation read-only. Its cursor belongs to the
// registry that supplied the shard's initial membership.
type modelMembership interface {
	ClientSupportsModel(client, model string) bool
	ClientModelChanges(cursor uint64) (next uint64, clients []string, reset bool)
}

type clientModels interface {
	GetModelsForClient(client string) []*registry.ModelInfo
}

type protocolModels interface {
	ClientModelCount(client string) (int, bool)
	ClientRoute(client, model string) (source string, decisions bool)
	ClientUsesRealtime(client, model string) bool
	ClientRealtimeModel(client, model string) registry.CodexRealtimeCapability
}

type schedulingModels interface {
	modelMembership
	clientModels
	protocolModels
	ClientModelAvailable(client, model string) bool
	ModelHasAvailabilityGate(model string) bool
}

type attemptCatalog interface {
	CodexCatalogForAttempt(client string) *registry.CodexAttemptCatalog
}

type modelQueries interface {
	schedulingModels
	attemptCatalog
	GetModelProviders(model string) []string
	RoutingAvailability() registry.ClientModelAvailability
	RoutingModelIDs(provider string, limit int) []string
	RoutingModelSource(client, model string) (string, bool)
	ClientDecisionsRoutes(client string) map[string]string
	RealtimeRoute(model string) (onlyRealtime, webRTC, direct bool)
}

// Changes to availability are applied only after validating the current auth
// instance. Selection, preview and alias resolution never receive this role.
type modelUpdates interface {
	UnregisterClient(client string)
	SetModelQuotaExceeded(client, model string)
	ClearModelQuotaExceeded(client, model string)
	ResumeClientModel(client, model string)
	SuspendClientModel(client, model, reason string)
}

// Wire reads and projections to the same registry at the composition root.
type managerRegistry interface {
	modelQueries
	modelUpdates
}

// Standalone SDK helpers accept credentials that have never belonged to a
// manager. A managed credential uses its instance's read-only view instead.
func imageCatalogFor(auth *Auth) clientModels {
	if auth != nil && auth.instanceState != nil && auth.instanceState.imageCatalog != nil {
		return auth.instanceState.imageCatalog
	}
	return defaultModelRegistry()
}
