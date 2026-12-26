package auth

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// ProviderExecutor defines the contract required by Manager to execute provider calls.
type ProviderExecutor interface {
	// Identifier returns the provider key handled by this executor.
	Identifier() string
	// Execute handles non-streaming execution and returns the provider response payload.
	Execute(ctx context.Context, auth *Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error)
	// ExecuteStream handles streaming execution and returns a StreamResult containing
	// upstream headers and a channel of provider chunks.
	ExecuteStream(ctx context.Context, auth *Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error)
	// Refresh attempts to refresh provider credentials and returns the updated auth state.
	Refresh(ctx context.Context, auth *Auth) (*Auth, error)
	// CountTokens returns the token count for the given request.
	CountTokens(ctx context.Context, auth *Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error)
	// HttpRequest injects provider credentials into the supplied HTTP request and executes it.
	// Callers must close the response body when non-nil.
	HttpRequest(ctx context.Context, auth *Auth, req *http.Request) (*http.Response, error)
}

// ProviderRequestPreparer performs provider-specific deterministic work before
// auth selection and returns an immutable request-scoped execution plan.
type ProviderRequestPreparer interface {
	PrepareProviderRequest(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, operation cliproxyexecutor.RequestOperation) (any, error)
}

// DeferredAuthRequestCommitter marks executors that commit a selected auth
// request slot immediately before their first model upstream request.
type DeferredAuthRequestCommitter interface {
	DeferAuthRequestCommitUntilUpstream() bool
}

// DurableRefreshExecutor waits for provider-owned credential acquisition to
// finish after it starts, even if the initiating request stops waiting. The
// implementation must keep that acquisition bounded independently of request
// cancellation.
type DurableRefreshExecutor interface {
	RefreshToCompletion(ctx context.Context, auth *Auth) (*Auth, error)
}

// UnauthorizedRequestRefreshValidator validates a refreshed credential against
// an authenticated provider endpoint before it can re-enter request routing.
type UnauthorizedRequestRefreshValidator interface {
	ValidateUnauthorizedRequestRefresh(ctx context.Context, failedAccessToken string, previous, refreshed *Auth) (*Auth, error)
}

// RevokedAccessTokenHandler plans a terminal recovery transition without
// exchanging credentials that the provider has explicitly revoked.
type RevokedAccessTokenHandler interface {
	RejectRevokedAccessToken(auth *Auth) (*Auth, error)
}

type backgroundReloginTrigger interface {
	TriggerBackgroundRelogin(expected *Auth) bool
}

// RequestAuthPreparer lets an executor fill required auth metadata immediately before execution.
type RequestAuthPreparer interface {
	ShouldPrepareRequestAuth(auth *Auth) bool
	PrepareRequestAuth(ctx context.Context, auth *Auth) (*Auth, error)
}

// UnauthorizedAuthRecoverer lets an executor repair narrowly classified
// authentication state before the request falls back to another credential.
type UnauthorizedAuthRecoverer interface {
	ShouldRecoverUnauthorized(auth *Auth, err error) bool
	RecoverUnauthorized(ctx context.Context, auth *Auth) (*Auth, error)
}

// ExecutionSessionCloser allows executors to release per-session runtime resources.
type ExecutionSessionCloser interface {
	CloseExecutionSession(sessionID string)
}

// AuthExecutionSessionCloser allows executors to release runtime resources for one auth.
type AuthExecutionSessionCloser interface {
	CloseAuthExecutionSessions(authID string, reason string)
}

// AuthInstanceExecutionSessionCloser allows executors to release runtime resources for one auth instance.
type AuthInstanceExecutionSessionCloser interface {
	CloseAuthInstanceExecutionSessions(authID string, authInstanceID string, reason string)
}

// PassiveAuthInstanceStateTracker reports auth state created without an execution binding.
type PassiveAuthInstanceStateTracker interface {
	HasPassiveAuthInstanceState(authID string, authInstanceID string) bool
}

const (
	// CloseAllExecutionSessionsID asks an executor to release all active execution sessions.
	// Executors that do not support this marker may ignore it.
	CloseAllExecutionSessionsID = "__all_execution_sessions__"
)

// RefreshEvaluator allows runtime state to override refresh decisions.
type RefreshEvaluator interface {
	ShouldRefresh(now time.Time, auth *Auth) bool
}

const (
	refreshCheckInterval           = 5 * time.Second
	refreshMaxConcurrency          = 16
	refreshPendingBackoff          = time.Minute
	refreshFailureBackoff          = 5 * time.Minute
	refreshShutdownTimeout         = 5 * time.Second
	refreshCommitTimeout           = 10 * time.Second
	refreshCommitAttempts          = 3
	chatGPTWebRefreshFlightTimeout = chatgptwebauth.DefaultAcquisitionTimeout +
		time.Duration(refreshCommitAttempts)*refreshCommitTimeout + 5*time.Second
	// refreshIneffectiveBackoff throttles refresh attempts when an executor returns
	// success but the auth still evaluates as needing refresh (e.g. token expiry
	// wasn't updated). Without this guard, the auto-refresh loop can tight-loop and
	// burn CPU at idle.
	refreshIneffectiveBackoff = 30 * time.Second
	quotaBackoffBase          = time.Second
	quotaBackoffMax           = 30 * time.Minute
)

const (
	cooldownScopeModel = "model"
	cooldownScopeAuth  = "auth"
)

var quotaCooldownDisabled atomic.Bool

// SetQuotaCooldownDisabled sets the legacy default for unconfigured managers.
// Managers with an explicit config use their own DisableCooling value.
func SetQuotaCooldownDisabled(disable bool) {
	quotaCooldownDisabled.Store(disable)
}

func (m *Manager) currentConfig() *internalconfig.Config {
	if m == nil {
		return nil
	}
	cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config)
	return cfg
}

// Selector chooses an auth candidate for execution.
type Selector interface {
	Pick(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*Auth) (*Auth, error)
}

// StoppableSelector is an optional interface for selectors that hold resources.
// Selectors that implement this interface will have Stop called during shutdown.
type StoppableSelector interface {
	Selector
	Stop()
}

// Manager orchestrates auth lifecycle, selection, execution, and persistence.
type Manager struct {
	dispatch     providerDispatch
	usageManager atomic.Pointer[coreusage.Manager]

	modelBindings
	cooldowns            atomic.Pointer[cooldownFiles]
	order                fillOrderState
	admission            *admission.Controller
	outcomes             resultPipeline
	storage              credentialStorage
	executors            executorDirectory
	hooks                lifecycleHooks
	loadMu               sync.Mutex
	mu                   sync.RWMutex
	credentials          credentialDirectory
	publishingSelections atomic.Int64
	scheduler            *authScheduler
	executionMetrics     *cliproxyexecutor.RequestExecutionMetrics
	libraryCleanup       atomic.Pointer[LibraryCleanupManager]

	// Model aliases and capabilities are published as one immutable version.
	modelRoutes atomic.Pointer[modelRoutingSnapshot]

	rotation modelPoolRotation

	// runtimeConfig stores the latest application config for request-time decisions.
	// It is initialized in NewManager; never Load() before first Store().
	runtimeConfig       atomic.Value
	routingPolicy       atomic.Pointer[routingRequestPolicy]
	routingUpdateMu     sync.Mutex
	routingEpoch        atomic.Uint64
	routingPublications atomic.Int32

	transports    authTransports
	proxyResolver atomic.Pointer[resolverBinding]

	refresh                      refreshCoordinatorState
	writes                       persistenceGate
	chatGPTWebDependencyMutation contextMutex
	// persistedSnapshotRefresh serializes authoritative store enumeration. The
	// first waiter refreshes the incremental indexes; later waiters reuse them.
	persistedSnapshotRefresh contextMutex
	routeRepairs             routeRepairCache
	// prioritySelectors stores built-in legacy selectors used by per-priority overrides.
	prioritySelectors prioritySelectorCache
}

// NewManager constructs a manager with optional custom selector and hook.
func NewManager(store Store, selector Selector, hook Hook) *Manager {
	return newManagerWithRegistry(store, selector, hook, defaultModelRegistry())
}

// NewManagerWithIsolatedModels creates a manager with an empty, private model
// directory. Register models on its ModelDirectory instead of the global one.
// Token storage, usage plugins and provider-specific settings are separate concerns.
func NewManagerWithIsolatedModels(store Store, selector Selector, hook Hook) *Manager {
	return newManagerWithRegistry(store, selector, hook, registry.NewModelRegistry())
}

func newManagerWithRegistry(store Store, selector Selector, hook Hook, models *ModelDirectory) *Manager {
	if selector == nil {
		selector = &RoundRobinSelector{}
	}
	if hook == nil {
		hook = NoopHook{}
	}
	manager := &Manager{
		modelBindings: bindModels(models),
		transports:    newAuthTransports(),
		storage:       newCredentialStorage(store, 1),
		credentials:   newCredentialDirectory(),
		refresh:       refreshCoordinatorState{commit: refreshCommitPolicy{attemptTimeout: refreshCommitTimeout, maxAttempts: refreshCommitAttempts}},
	}
	manager.SetHook(hook)
	// atomic.Value requires non-nil initial value.
	manager.runtimeConfig.Store(&internalconfig.Config{})
	manager.routingPolicy.Store(manager.policyForSelector(selector, internalconfig.RoutingConfig{FillFirstRange: fillFirstRangeFromSelector(selector)}))
	manager.modelRoutes.Store(&modelRoutingSnapshot{config: manager.currentConfig()})
	manager.scheduler = newAuthScheduler(models, selector)
	manager.scheduler.owner = manager.routingPolicy.Load().owner
	manager.admission = admission.NewController()
	manager.scheduler.requestLimiter.traffic = manager.admission
	manager.executionMetrics = &cliproxyexecutor.RequestExecutionMetrics{}
	manager.outcomes.models.since = time.Now().UTC()
	manager.refresh.persistence.Store(newRefreshPersistenceCoordinator(store))
	manager.outcomes.writer = newResultPersistenceCoordinator(manager)
	return manager
}

// RequestExecutionMetrics returns process-local model request boundary metrics.
func (m *Manager) RequestExecutionMetrics() cliproxyexecutor.RequestExecutionMetricsSnapshot {
	if m == nil {
		return cliproxyexecutor.RequestExecutionMetricsSnapshot{}
	}
	return m.executionMetrics.Snapshot()
}

func (m *Manager) SetSelector(selector Selector) {
	if m == nil {
		return
	}
	m.routingUpdateMu.Lock()
	defer m.routingUpdateMu.Unlock()
	m.routingEpoch.Add(1)
	defer m.routingEpoch.Add(1)
	if selector == nil {
		selector = &RoundRobinSelector{}
	}
	m.mu.Lock()
	previousSelector := m.selectorForContext()
	cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config)
	routing := internalconfig.RoutingConfig{}
	if cfg != nil {
		routing = cfg.Routing
	}
	routing.FillFirstRange = fillFirstRangeFromSelector(selector)
	m.routingPolicy.Store(m.policyForSelector(selector, routing))
	m.mu.Unlock()
	if m.scheduler != nil {
		m.scheduler.setSelector(selector)
		m.syncScheduler()
	}
	stopReplacedSessionCacheMaintenance(previousSelector, selector)
}

// SetStore swaps the underlying persistence store.
func (m *Manager) SetStore(store Store) {
	unlockBarrier, errBarrier := m.writes.exclusive(context.Background())
	if errBarrier != nil {
		return
	}
	defer unlockBarrier()
	m.mu.Lock()
	previousStorage := m.storage
	m.storage = newCredentialStorage(store, previousStorage.revision+1)
	previousCoordinator := m.refresh.persistence.Swap(newRefreshPersistenceCoordinator(store))
	// Switching the credential store invalidates positive observations, even
	// if the next store loads a byte-for-byte copy. Never unblock a spent grant.
	for _, auth := range m.credentials.all {
		if auth != nil && strings.EqualFold(auth.Provider, "codex") {
			if !auth.codexRefreshBlocked() {
				auth.codexRenewal = nil
			}
			auth.InferenceVerifiedAt = time.Time{}
		}
	}
	m.rebuildAuthIndexesLocked(nil, false)
	m.mu.Unlock()
	if previousStorage.retire != nil {
		previousStorage.retire()
	}
	previousCoordinator.close()
}

// SetRoundTripperProvider register a provider that returns a per-auth RoundTripper.
func (m *Manager) SetRoundTripperProvider(p RoundTripperProvider) {
	m.transports.set(p)
}
