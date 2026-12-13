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
	"github.com/router-for-me/CLIProxyAPI/v6/internal/fillorder"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"golang.org/x/sync/singleflight"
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

// SetQuotaCooldownDisabled toggles quota cooldown scheduling globally.
func SetQuotaCooldownDisabled(disable bool) {
	quotaCooldownDisabled.Store(disable)
}

func quotaCooldownDisabledForAuth(auth *Auth) bool {
	if auth != nil {
		if override, ok := auth.DisableCoolingOverride(); ok {
			return override
		}
	}
	return quotaCooldownDisabled.Load()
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

// Hook captures lifecycle callbacks for observing auth changes.
type Hook interface {
	// OnAuthRegistered fires when a new auth is registered.
	OnAuthRegistered(ctx context.Context, auth *Auth)
	// OnAuthUpdated fires when an existing auth changes state.
	OnAuthUpdated(ctx context.Context, auth *Auth)
	// OnResult fires when execution result is recorded.
	OnResult(ctx context.Context, result Result)
}

// NoopHook provides optional hook defaults.
type NoopHook struct{}

// OnAuthRegistered implements Hook.
func (NoopHook) OnAuthRegistered(context.Context, *Auth) {}

// OnAuthUpdated implements Hook.
func (NoopHook) OnAuthUpdated(context.Context, *Auth) {}

// OnResult implements Hook.
func (NoopHook) OnResult(context.Context, Result) {}

type hookState struct {
	hook Hook
}

// Manager orchestrates auth lifecycle, selection, execution, and persistence.
type Manager struct {
	cooldowns          atomic.Pointer[cooldownFiles]
	fillOrder          *fillorder.Store
	fillOrderReady     atomic.Bool
	fillOrderMutation  sync.Mutex
	fillOrderDeleted   sync.Map
	admission          *admission.Controller
	responseModelStats responseModelStats
	errorHistory       map[string]*authErrorHistory
	store              Store
	executors          map[string]ProviderExecutor
	selector           Selector
	hookValue          atomic.Value
	loadMu             sync.Mutex
	mu                 sync.RWMutex
	auths              map[string]*Auth
	// backingPathAuthIDs indexes runtime auths by their normalized backing path.
	// All fields in this block are protected by mu and are updated atomically
	// with auths through installAuthLocked and removeAuthLocked.
	backingPathAuthIDs         map[string]map[string]struct{}
	backingPathByAuthID        map[string]string
	backingPathAuthDir         string
	providerAuthIDs            map[string]map[string]struct{}
	providerByAuthID           map[string]string
	providerPrefixedAuthIDs    map[string]map[string]struct{}
	providerRetryByAuthID      map[string]providerRequestRetryEntry
	providerRetryAggregates    map[string]*providerRequestRetryAggregate
	chatGPTWebImageBlockedIDs  map[string]string
	chatGPTWebImageQuotaChecks map[string]chatGPTWebImageQuotaCheck
	chatGPTWebImageQuotaHeap   chatGPTWebImageQuotaCheckHeap
	chatGPTWebQuotaGeneration  uint64
	authIndexesByID            map[string]string
	authIDsByIndex             map[string]map[string]struct{}
	credentialTargets          credentialTargetIndex
	managedFileAuthIDs         map[string]map[string]struct{}
	managedFileKeysByAuthID    map[string][]string
	managementAuthCatalog      map[string]*Auth
	usageAuthCatalog           map[string]UsageAuthInfo
	managementCatalogRevision  uint64
	authPlanTypesByID          map[string]string
	dependencyAuthsByID        map[string]*Auth
	dependencySourceIDs        map[string]map[string]struct{}
	dependencyDependentIDs     map[string]map[string]struct{}
	dependencyIndexComplete    bool
	chatGPTWebIdentityIDs      map[string]map[string]struct{}
	chatGPTWebIdentityKeysByID map[string][]string
	persistedAuthsByID         map[string]*Auth
	chatGPTWebIdentityComplete bool
	authIndexRevision          uint64
	publishingSelections       atomic.Int64
	// persistedAuthRevision changes only when the authoritative store view is
	// mutated or invalidated. Runtime-only status updates must not force an
	// expensive full-store refresh of the ChatGPT Web identity index.
	persistedAuthRevision uint64
	storeRevision         uint64
	scheduler             *authScheduler
	executionMetrics      *cliproxyexecutor.RequestExecutionMetrics
	// executorLifecycleMu serializes registry changes with executor shutdown.
	executorLifecycleMu sync.Mutex
	executorCloseCond   *sync.Cond
	executorCloseWG     sync.WaitGroup
	refreshFlightWG     sync.WaitGroup
	executorCloseSealed bool
	executorCloseFinal  bool
	executorSealedClose int
	executorShutdownSet []ProviderExecutor
	executorAsyncErr    error
	executorsClosed     bool
	executorsCloseDone  chan struct{}
	executorsCloseErr   error
	// sessionCleanups quarantines auth IDs while stale executor sessions are being closed.
	sessionCleanups  map[string]int
	maintenanceAuths map[string]*authMaintenanceState
	libraryCleanup   *LibraryCleanupManager
	// sessionCleanupInstances tracks retired instances until their auth ID leaves quarantine.
	sessionCleanupInstances map[string]map[*authInstanceState]struct{}
	// providerOffsets tracks per-model provider rotation state for multi-provider routing.
	providerOffsets map[string]int

	// Retry settings are published together and captured at request entry.
	retryConfig atomic.Pointer[retrySettingsSnapshot]

	// oauthModelAlias stores global OAuth model alias mappings (alias -> upstream name) keyed by channel.
	oauthModelAlias atomic.Value

	// apiKeyModelRouting publishes aliases and capabilities from one config.
	apiKeyModelRouting atomic.Pointer[apiKeyModelRoutingSnapshot]

	// modelPoolOffsets tracks per-auth alias pool rotation state.
	modelPoolOffsets map[string]int

	// runtimeConfig stores the latest application config for request-time decisions.
	// It is initialized in NewManager; never Load() before first Store().
	runtimeConfig       atomic.Value
	routingPolicy       atomic.Pointer[routingRequestPolicy]
	routingUpdateMu     sync.Mutex
	routingEpoch        atomic.Uint64
	routingPublications atomic.Int32

	// Optional HTTP RoundTripper provider injected by host.
	rtProviderMu     sync.RWMutex
	rtProvider       RoundTripperProvider
	rtProviderClosed bool
	// Optional structured proxy resolver injected by the host service.
	proxyResolver ProxyResolver

	// Auto refresh state
	refreshCancel      context.CancelFunc
	refreshLoop        *authAutoRefreshLoop
	refreshExecutions  map[*authInstanceState]map[chan struct{}]struct{}
	refreshCleanupWait time.Duration
	// requestRefreshLocks serializes request-time provider refreshes by auth ID.
	requestRefreshLocksMu           sync.Mutex
	requestRefreshLocks             sync.Map
	requestRefreshFlights           singleflight.Group
	requestPrepareFlights           singleflight.Group
	chatGPTWebRefreshMu             sync.Mutex
	chatGPTWebRefreshes             map[string]*chatGPTWebRequestRefreshFlight
	chatGPTWebRequestRefreshMetrics chatGPTWebRequestRefreshMetrics

	// persistLocks serializes store operations per auth ID.
	persistBarrier              sync.RWMutex
	persistBarrierTurnstileOnce sync.Once
	persistBarrierTurnstile     chan struct{}
	// persistBarrierReadObserved is used by concurrency tests to observe reader intent.
	persistBarrierReadObserved   func()
	persistLocks                 sync.Map
	chatGPTWebDependencyMutation contextMutex
	// persistedSnapshotRefresh serializes authoritative store enumeration. The
	// first waiter refreshes the incremental indexes; later waiters reuse them.
	persistedSnapshotRefresh contextMutex
	// refreshApplyObserved is used by refresh tests to pause before durable commit.
	refreshApplyObserved func(string)
	// refreshCommitAttemptTimeout and refreshCommitMaxAttempts override commit policy in tests.
	refreshCommitAttemptTimeout time.Duration
	refreshCommitMaxAttempts    int
	// refreshCommitRetryObserved is used by tests to observe a failed commit attempt.
	refreshCommitRetryObserved func(string, int)
	refreshPersistence         atomic.Pointer[refreshPersistenceCoordinator]
	resultPersistence          *resultPersistenceCoordinator
	resultMutationLocks        [resultPersistenceLockStripes]sync.Mutex
	resultProducerMu           sync.Mutex
	resultProducers            map[*resultPersistenceProducer]struct{}
	resultProducerClosing      bool
	resultProducerWaitTimeout  time.Duration
	resultProducerCancelWait   time.Duration
	resultProducerWaitTimeouts uint64
	resultProducerCancelLimits uint64
	resultProducerAbandoned    uint64
	// refreshFlightWaitObserved is used by shutdown tests to observe the executor close barrier.
	refreshFlightWaitObserved func()
	// schedulerRouteRefreshMu coalesces the rare registry/scheduler repair path.
	schedulerRouteRefreshMu       sync.Mutex
	schedulerRouteRefreshedAt     map[string]time.Time
	schedulerRouteRefreshObserved func(string, int)
	// prioritySelectors stores built-in legacy selectors used by per-priority overrides.
	prioritySelectors sync.Map
}

// NewManager constructs a manager with optional custom selector and hook.
func NewManager(store Store, selector Selector, hook Hook) *Manager {
	if selector == nil {
		selector = &RoundRobinSelector{}
	}
	if hook == nil {
		hook = NoopHook{}
	}
	manager := &Manager{
		store:                       store,
		executors:                   make(map[string]ProviderExecutor),
		selector:                    selector,
		auths:                       make(map[string]*Auth),
		backingPathAuthIDs:          make(map[string]map[string]struct{}),
		backingPathByAuthID:         make(map[string]string),
		providerAuthIDs:             make(map[string]map[string]struct{}),
		providerByAuthID:            make(map[string]string),
		providerPrefixedAuthIDs:     make(map[string]map[string]struct{}),
		providerRetryByAuthID:       make(map[string]providerRequestRetryEntry),
		providerRetryAggregates:     make(map[string]*providerRequestRetryAggregate),
		chatGPTWebImageBlockedIDs:   make(map[string]string),
		chatGPTWebImageQuotaChecks:  make(map[string]chatGPTWebImageQuotaCheck),
		authIndexesByID:             make(map[string]string),
		authIDsByIndex:              make(map[string]map[string]struct{}),
		managedFileAuthIDs:          make(map[string]map[string]struct{}),
		managedFileKeysByAuthID:     make(map[string][]string),
		managementAuthCatalog:       make(map[string]*Auth),
		usageAuthCatalog:            make(map[string]UsageAuthInfo),
		managementCatalogRevision:   1,
		authPlanTypesByID:           make(map[string]string),
		dependencyAuthsByID:         make(map[string]*Auth),
		dependencySourceIDs:         make(map[string]map[string]struct{}),
		dependencyDependentIDs:      make(map[string]map[string]struct{}),
		chatGPTWebIdentityIDs:       make(map[string]map[string]struct{}),
		chatGPTWebIdentityKeysByID:  make(map[string][]string),
		persistedAuthsByID:          make(map[string]*Auth),
		storeRevision:               1,
		sessionCleanups:             make(map[string]int),
		sessionCleanupInstances:     make(map[string]map[*authInstanceState]struct{}),
		refreshExecutions:           make(map[*authInstanceState]map[chan struct{}]struct{}),
		refreshCleanupWait:          refreshShutdownTimeout,
		refreshCommitAttemptTimeout: refreshCommitTimeout,
		refreshCommitMaxAttempts:    refreshCommitAttempts,
		schedulerRouteRefreshedAt:   make(map[string]time.Time),
		providerOffsets:             make(map[string]int),
		modelPoolOffsets:            make(map[string]int),
	}
	manager.executorCloseWG.Add(1)
	manager.executorCloseCond = sync.NewCond(&manager.executorLifecycleMu)
	manager.hookValue.Store(hookState{hook: hook})
	// atomic.Value requires non-nil initial value.
	manager.runtimeConfig.Store(&internalconfig.Config{})
	manager.routingPolicy.Store(newRoutingRequestPolicy(manager, selector, internalconfig.RoutingConfig{FillFirstRange: fillFirstRangeFromSelector(selector)}))
	manager.apiKeyModelRouting.Store(&apiKeyModelRoutingSnapshot{config: manager.currentConfig()})
	manager.scheduler = newAuthScheduler(selector)
	manager.admission = admission.NewController()
	manager.scheduler.requestLimiter.traffic = manager.admission
	manager.executionMetrics = &cliproxyexecutor.RequestExecutionMetrics{}
	manager.responseModelStats.since = time.Now().UTC()
	manager.refreshPersistence.Store(newRefreshPersistenceCoordinator(store))
	manager.resultPersistence = newResultPersistenceCoordinator(manager)
	manager.resultProducers = make(map[*resultPersistenceProducer]struct{})
	manager.resultProducerWaitTimeout = resultPersistenceProducerWaitTimeout
	manager.resultProducerCancelWait = resultPersistenceProducerCancelTimeout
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
	previousSelector := m.selector
	m.selector = selector
	cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config)
	routing := internalconfig.RoutingConfig{}
	if cfg != nil {
		routing = cfg.Routing
	}
	routing.FillFirstRange = fillFirstRangeFromSelector(selector)
	policy := newRoutingRequestPolicy(m, selector, routing)
	policy.commercialMode = cfg != nil && cfg.CommercialMode
	policy.observeCodexQuota = cfg != nil && cfg.Codex.ObserveQuota
	if previous := m.routingPolicy.Load(); previous != nil {
		policy.oauthErrorRules = previous.oauthErrorRules
		policy.clientKeyPriorities = previous.clientKeyPriorities
		policy.responseModelRewrite = previous.responseModelRewrite
		policy.codexIdentityPolicies = previous.codexIdentityPolicies
		policy.channelTiers = previous.channelTiers
		policy.codexResponseGuard = previous.codexResponseGuard
		policy.codexQuotaAutoDisable = previous.codexQuotaAutoDisable
	}
	m.routingPolicy.Store(policy)
	m.mu.Unlock()
	if m.scheduler != nil {
		m.scheduler.setSelector(selector)
		m.syncScheduler()
	}
	stopReplacedSessionCacheMaintenance(previousSelector, selector)
}

// Hook returns the currently configured lifecycle hook.
func (m *Manager) Hook() Hook {
	if m == nil {
		return NoopHook{}
	}
	state, _ := m.hookValue.Load().(hookState)
	if state.hook == nil {
		return NoopHook{}
	}
	return state.hook
}

// SetHook replaces the lifecycle hook used for auth callbacks.
func (m *Manager) SetHook(hook Hook) {
	if m == nil {
		return
	}
	if hook == nil {
		hook = NoopHook{}
	}
	m.hookValue.Store(hookState{hook: hook})
}

type chainedHook struct {
	hooks []Hook
}

func (h chainedHook) OnAuthRegistered(ctx context.Context, auth *Auth) {
	for _, hook := range h.hooks {
		if hook != nil {
			hook.OnAuthRegistered(ctx, auth)
		}
	}
}

func (h chainedHook) OnAuthUpdated(ctx context.Context, auth *Auth) {
	for _, hook := range h.hooks {
		if hook != nil {
			hook.OnAuthUpdated(ctx, auth)
		}
	}
}

func (h chainedHook) OnResult(ctx context.Context, result Result) {
	for _, hook := range h.hooks {
		if hook != nil {
			hook.OnResult(ctx, result)
		}
	}
}

// AddHook appends another lifecycle hook without replacing the existing one.
func (m *Manager) AddHook(hook Hook) {
	if m == nil || hook == nil {
		return
	}
	current := m.Hook()
	if _, ok := current.(NoopHook); ok {
		m.SetHook(hook)
		return
	}
	if chained, ok := current.(chainedHook); ok {
		hooks := append([]Hook(nil), chained.hooks...)
		hooks = append(hooks, hook)
		m.SetHook(chainedHook{hooks: hooks})
		return
	}
	m.SetHook(chainedHook{hooks: []Hook{current, hook}})
}

// SetStore swaps the underlying persistence store.
func (m *Manager) SetStore(store Store) {
	unlockBarrier, errBarrier := m.lockPersistBarrierWrite(context.Background())
	if errBarrier != nil {
		return
	}
	defer unlockBarrier()
	m.mu.Lock()
	m.store = store
	previousCoordinator := m.refreshPersistence.Swap(newRefreshPersistenceCoordinator(store))
	m.storeRevision++
	// Switching the credential store invalidates positive observations, even
	// if the next store loads a byte-for-byte copy. Never unblock a spent grant.
	for _, auth := range m.auths {
		if auth != nil && strings.EqualFold(auth.Provider, "codex") {
			if !auth.codexRefreshBlocked() {
				auth.codexRenewal = nil
			}
			auth.InferenceVerifiedAt = time.Time{}
		}
	}
	m.rebuildAuthIndexesLocked(nil, false)
	m.mu.Unlock()
	previousCoordinator.close()
}

// SetRoundTripperProvider register a provider that returns a per-auth RoundTripper.
func (m *Manager) SetRoundTripperProvider(p RoundTripperProvider) {
	m.rtProviderMu.Lock()
	defer m.rtProviderMu.Unlock()
	m.mu.Lock()
	m.rtProvider = p
	m.rtProviderClosed = false
	m.mu.Unlock()
}
