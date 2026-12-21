package auth

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexstate"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

// The SDK default is chosen once at construction. No selector or result
// handler looks up the process-wide registry during an attempt.
func defaultModelRegistry() *ModelDirectory {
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

// ModelDirectory holds dynamic model registrations and availability state.
// It is constructed with the manager and is never replaced on a configuration reload.
type ModelDirectory = registry.ModelRegistry

// Only the composition root needs the full directory. Selection and result
// projection retain separate capabilities over the same instance.
type modelBindings struct {
	scope       *modelScope
	models      modelQueries
	modelStatus modelUpdates
}

// Clones retain the model namespace without retaining the auth manager.
type modelScope struct {
	directory *ModelDirectory
	isolated  bool
	state     codexstate.Runtime
}

func bindModels(directory *ModelDirectory) modelBindings {
	state := codexstate.SharedRuntime()
	isolated := directory != defaultModelRegistry()
	if isolated {
		state = codexstate.NewRuntime(directory)
	}
	return modelBindings{scope: &modelScope{directory: directory, state: state, isolated: isolated}, models: directory, modelStatus: directory}
}

// ModelDirectory returns the registration target shared by this manager's
// scheduler, service and handlers. Standalone handlers keep the SDK default.
func (m *Manager) ModelDirectory() *ModelDirectory {
	if m == nil || m.scope == nil {
		return defaultModelRegistry()
	}
	return m.scope.directory
}

// CredentialCatalog exposes read-only model capabilities to executors.
// The credential carries its original binding through cloning and retries.
type CredentialCatalog interface {
	clientModels
	ClientModelCount(string) (int, bool)
	ClientSupportsWebSearch(string, string) bool
	ChatGPTWebInstantModelForClient(string) string
	ChatGPTWebImageThinkingModel(string, string, string) (string, string)
	GetModelProviders(string) []string
	GetModelInfo(string, string) *registry.ModelInfo
	LookupModelInfo(string, ...string) *registry.ModelInfo
}

// ModelCatalog returns the provider metadata for this credential's manager.
// Standalone SDK credentials retain the default catalog.
func (a *Auth) ModelCatalog() CredentialCatalog {
	if a != nil && a.instanceState != nil && a.instanceState.scope != nil {
		return a.instanceState.scope.directory
	}
	return defaultModelRegistry()
}

// CodexState returns the stores shared by the service and its credentials.
func (m *Manager) CodexState() codexstate.Runtime {
	if m != nil && m.scope != nil {
		return m.scope.state
	}
	return codexstate.SharedRuntime()
}

// CodexState follows the credential's original directory through an attempt.
func (a *Auth) CodexState() codexstate.Runtime {
	if a != nil && a.instanceState != nil && a.instanceState.scope != nil {
		return a.instanceState.scope.state
	}
	return codexstate.SharedRuntime()
}
