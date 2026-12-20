package chatgptweb

import (
	"container/list"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fastschema/qjs"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelcompat"
)

const (
	sentinelSDKMemoryLimit             = 32 << 20
	sentinelSDKStackLimit              = 1 << 20
	sentinelSDKMaxSourceBytes          = 2 << 20
	sentinelSDKRandomBytes             = 64 << 10
	sentinelSDKCompileTimeout          = 10 * time.Second
	sentinelSDKInitializeTimeout       = 15 * time.Second
	sentinelSDKTurnstileTimeout        = 5 * time.Second
	sentinelSDKObserverTimeout         = 65 * time.Second
	sentinelSDKSourceTTL               = 30 * time.Minute
	sentinelSDKPreferredTTL            = 30 * time.Minute
	sentinelSDKCircuitBreakerTTL       = time.Minute
	sentinelSDKPreferredMax            = 1024
	sentinelSDKCircuitMax              = 16
	sentinelSDKSourceCircuitMax        = 4096
	sentinelSDKSourceFetchMax          = 4
	sentinelSDKSourceWaiterMax         = 64
	sentinelSDKReclaimMinDelay         = 10 * time.Millisecond
	sentinelSDKReclaimMaxDelay         = time.Second
	sentinelSDKMaxQueueSize            = 1024
	sentinelSDKMaxCacheVersions        = 5
	sentinelSDKAdapterVersion          = "exports-v2"
	sentinelSDKExportMarker            = "t.init=we,t.sessionObserverToken=async function(t){"
	sentinelSDKExportInjection         = "globalThis.__sentinelInternals={P,_n,Nt,Et,D};"
	sentinelSDKVerifiedExportsV2SHA256 = sentinelSDKSHA256
)

type sentinelSDKAdapter struct {
	version   string
	marker    string
	injection string
}

type sentinelSDKAdapterResolver func(string, []byte) (sentinelSDKAdapter, bool)

var sentinelSDKExportsV2Adapter = sentinelSDKAdapter{
	version:   sentinelSDKAdapterVersion,
	marker:    sentinelSDKExportMarker,
	injection: sentinelSDKExportInjection,
}

func resolveKnownSentinelSDKAdapter(hash string) (sentinelSDKAdapter, bool) {
	switch strings.ToLower(strings.TrimSpace(hash)) {
	case sentinelSDKVerifiedExportsV2SHA256:
		return sentinelSDKExportsV2Adapter, true
	default:
		return sentinelSDKAdapter{}, false
	}
}

func resolveSentinelSDKAdapter(hash string, source []byte) (sentinelSDKAdapter, bool) {
	if adapter, known := resolveKnownSentinelSDKAdapter(hash); known {
		if sentinelSDKAdapterMatchesSource(source, adapter) {
			return adapter, true
		}
		return sentinelSDKAdapter{}, false
	}
	if sentinelSDKAdapterMatchesSource(source, sentinelSDKExportsV2Adapter) {
		return sentinelSDKExportsV2Adapter, true
	}
	return sentinelSDKAdapter{}, false
}

func sentinelSDKAdapterMatchesSource(source []byte, adapter sentinelSDKAdapter) bool {
	if len(source) == 0 || adapter.marker == "" {
		return false
	}
	text := string(source)
	if strings.Count(text, adapter.marker) != 1 {
		return false
	}
	for _, declaration := range []string{"function _n(", "function Nt(", "function Et(", "function D("} {
		if strings.Count(text, declaration) != 1 {
			return false
		}
	}
	variableDeclarations := 0
	for _, declaration := range []string{"var P=", "let P=", "const P="} {
		variableDeclarations += strings.Count(text, declaration)
	}
	return variableDeclarations == 1
}

// SentinelRuntimeConfig contains effective SDK runtime settings.
type SentinelRuntimeConfig struct {
	Compatibility *sentinelcompat.Policy
	Enabled       bool
	Workers       int
	QueueSize     int
	CacheVersions int
}

// PersonaOutcomeSnapshot contains request outcomes for one immutable transport
// Persona and Sentinel browser environment pair.
type PersonaOutcomeSnapshot struct {
	CatalogVersion       string `json:"catalog_version"`
	CatalogID            string `json:"catalog_id"`
	TransportPersonaID   string `json:"transport_persona_id"`
	BrowserEnvironmentID string `json:"browser_environment_id"`
	TLSProfile           string `json:"tls_profile"`
	UAMajor              string `json:"ua_major"`
	Platform             string `json:"platform"`
	Success200           uint64 `json:"success_200"`
	Forbidden403         uint64 `json:"forbidden_403"`
	Cloudflare403        uint64 `json:"cloudflare_403"`
	SentinelReject       uint64 `json:"sentinel_reject"`
	HTTPError            uint64 `json:"http_error"`
	Other                uint64 `json:"other"`
}

// SentinelRuntimeSnapshot is safe to expose through the management API.
type SentinelRuntimeSnapshot struct {
	GoVMRulesHash                  string                   `json:"go_vm_rules_hash"`
	GoVMRuleCount                  int                      `json:"go_vm_rule_count"`
	GoVMRulesAppliedAt             time.Time                `json:"go_vm_rules_applied_at"`
	GoVMExtensionUses              uint64                   `json:"go_vm_extension_uses"`
	GoVMExtensionFallbacks         uint64                   `json:"go_vm_extension_fallbacks"`
	SDKRuntimeEnabled              bool                     `json:"sdk-runtime-enabled"`
	SDKWorkers                     int                      `json:"sdk-workers"`
	SDKQueueSize                   int                      `json:"sdk-queue-size"`
	SDKCacheVersions               int                      `json:"sdk-cache-versions"`
	Initialized                    bool                     `json:"initialized"`
	Available                      bool                     `json:"available"`
	WorkerLimit                    int                      `json:"worker_limit"`
	Busy                           int                      `json:"busy"`
	Queued                         int                      `json:"queued"`
	SourcePending                  int                      `json:"source_pending"`
	SourceWaiters                  int                      `json:"source_waiters"`
	BytecodeWaiters                int                      `json:"bytecode_waiters"`
	ObserverSessions               int                      `json:"observer_sessions"`
	SDKVersion                     string                   `json:"sdk_version,omitempty"`
	SDKSHA256                      string                   `json:"sdk_sha256,omitempty"`
	SourceCacheEntries             int                      `json:"source_cache_entries"`
	BytecodeCacheEntries           int                      `json:"bytecode_cache_entries"`
	CompatibilityFallbacks         uint64                   `json:"compatibility_fallback_count"`
	TurnstileFallbacks             uint64                   `json:"turnstile_compatibility_fallback_count"`
	ObserverFallbacks              uint64                   `json:"observer_compatibility_fallback_count"`
	SDKPreferredHits               uint64                   `json:"sdk_preferred_hit_count"`
	SessionObserverCount           uint64                   `json:"session_observer_count"`
	FallbackCount                  uint64                   `json:"fallback_count"`
	LastCompatibilityProgram       string                   `json:"last_compatibility_program,omitempty"`
	LastCompatibilityKind          string                   `json:"last_compatibility_kind,omitempty"`
	LastCompatibilityOperationHash string                   `json:"last_compatibility_operation_hash,omitempty"`
	LastError                      string                   `json:"last_error,omitempty"`
	PersonaOutcomes                []PersonaOutcomeSnapshot `json:"persona_outcomes,omitempty"`
}

// SentinelRuntimeError is a local SDK scheduling or availability failure.
type SentinelRuntimeError struct {
	Code       string
	RetryAfter time.Duration
	Err        error
}

func (err *SentinelRuntimeError) Error() string {
	if err == nil {
		return "sentinel SDK error"
	}
	if err.Err != nil {
		return err.Code + ": " + err.Err.Error()
	}
	return err.Code
}

func (err *SentinelRuntimeError) Unwrap() error {
	if err == nil {
		return nil
	}
	return err.Err
}

// SentinelSDKFetcher downloads one trusted SDK URL through the current
// credential's transport. Implementations must not return secret headers.
type SentinelSDKFetcher func(context.Context, string, int64) ([]byte, string, string, error)

// SentinelSDKRequest describes one SDK-backed challenge.
type SentinelSDKRequest struct {
	BaseURL           string
	SDKURL            string
	ScriptSources     []string
	ExpectedSHA256    string
	IntegrityRequired bool
	TransportKey      string
	Challenge         map[string]any
	RequirementsToken string
	Environment       ConversationTurnstileEnvironment
	DeviceID          string
	Flow              string
	Fetcher           SentinelSDKFetcher
}

type sentinelTaskPriority uint8

const (
	sentinelPriorityObserverSnapshot sentinelTaskPriority = iota
	sentinelPriorityFallback
	sentinelPriorityObserverCollector
	sentinelPriorityPrecompile
	sentinelPriorityCount
)

type sentinelRuntimeWaiter struct {
	ready    chan error
	priority sentinelTaskPriority
}

type sentinelRuntimeReservation struct {
	manager  *SentinelRuntimeManager
	observer bool
	waiter   *sentinelRuntimeWaiter
	granted  bool
}

type sentinelRuntimeLease struct {
	manager  *SentinelRuntimeManager
	observer bool
	once     sync.Once
	workerMu sync.Mutex
	worker   *sentinelQJSWorker
	broken   bool
}

func (lease *sentinelRuntimeLease) release() {
	if lease == nil || lease.manager == nil {
		return
	}
	lease.once.Do(func() { lease.manager.release(lease) })
}

func (lease *sentinelRuntimeLease) markWorkerBroken() {
	if lease == nil {
		return
	}
	lease.workerMu.Lock()
	lease.broken = true
	lease.workerMu.Unlock()
}

type sentinelSourceCacheEntry struct {
	key        string
	url        string
	version    string
	hash       string
	source     []byte
	fetchedAt  time.Time
	generation uint64
}

type sentinelBytecodeCacheEntry struct {
	key      string
	hash     string
	bytecode []byte
}

type sentinelBytecodeFlight struct {
	done          chan struct{}
	bytecode      []byte
	err           error
	ownerCanceled bool
}

type sentinelSourceFlight struct {
	key       string
	done      chan struct{}
	ctx       context.Context
	cancel    context.CancelFunc
	waiters   int
	completed bool
	entry     *sentinelSourceCacheEntry
	err       error
}

type sentinelPreferredKey struct {
	rules     string
	hash      string
	program   SentinelProgramKind
	signature string
}

type sentinelPreferredHintKey struct {
	rules              string
	program            SentinelProgramKind
	dxHash             uint64
	requirementsHash   uint64
	dxLength           int
	requirementsLength int
}

type sentinelPreferredHintEntry struct {
	signature string
	expiresAt time.Time
	candidate bool
}

type sentinelSDKTurnstileReason uint8

const (
	sentinelSDKCompatibilityFallback sentinelSDKTurnstileReason = iota
	sentinelSDKPreferredHit
)

// SentinelRuntimeManager owns the lazy SDK scheduler and in-memory caches.
// It starts no goroutine and creates no QJS runtime until an SDK task is used.
type SentinelRuntimeManager struct {
	goVMRulesAppliedAt     time.Time
	goVMExtensionUses      uint64
	goVMExtensionFallbacks uint64
	mu                     sync.Mutex
	lifecycleMu            sync.Mutex

	config                         SentinelRuntimeConfig
	workerLimit                    int
	busy                           int
	observerBusy                   int
	queued                         int
	queues                         [sentinelPriorityCount][]*sentinelRuntimeWaiter
	closed                         bool
	initialized                    bool
	observerSessions               int
	activeTasks                    int
	sourcePending                  int
	sourceWaiters                  int
	bytecodeWaiters                int
	compatibilityFallbacks         uint64
	turnstileFallbacks             uint64
	observerFallbacks              uint64
	sdkPreferredHits               uint64
	sessionObserverCount           uint64
	lastCompatibilityProgram       string
	lastCompatibilityKind          string
	lastCompatibilityOperationHash string
	lastError                      string
	latestVersion                  string
	latestHash                     string

	sourceCache     map[string]*list.Element
	sourceLRU       *list.List
	bytecodeCache   map[string]*list.Element
	bytecodeLRU     *list.List
	preferred       map[sentinelPreferredKey]time.Time
	preferredHints  map[sentinelPreferredHintKey]sentinelPreferredHintEntry
	circuits        map[string]time.Time
	sourceCircuits  map[string]time.Time
	idleWorkers     []*sentinelQJSWorker
	observers       map[*SentinelObserver]struct{}
	workerCount     int
	cacheGeneration uint64
	clearWhenIdle   bool

	sourceFlights   map[string]*sentinelSourceFlight
	sourceContext   context.Context
	cancelSources   context.CancelFunc
	bytecodeFlights map[string]*sentinelBytecodeFlight
	now             func() time.Time
	random          io.Reader
	closeRuntime    func(*qjs.Runtime) bool
	createRuntime   func(qjs.Option) (*qjs.Runtime, error)
	adapterResolver sentinelSDKAdapterResolver
	activeQJS       atomic.Int64
	maxActiveQJS    atomic.Int64
	sdkTaskWG       sync.WaitGroup
	reclaimMu       sync.Mutex
	reclaimClosed   bool
	reclaimWG       sync.WaitGroup
	enabled         atomic.Bool
	closedFlag      atomic.Bool
	hasPreferred    atomic.Bool
}

// NewSentinelRuntimeManager creates a lazy SDK runtime manager.
func NewSentinelRuntimeManager(config SentinelRuntimeConfig) *SentinelRuntimeManager {
	return newSentinelRuntimeManager(config, resolveSentinelSDKAdapter)
}

func newSentinelRuntimeManager(config SentinelRuntimeConfig, adapterResolver sentinelSDKAdapterResolver) *SentinelRuntimeManager {
	config = normalizeSentinelRuntimeConfig(config)
	if adapterResolver == nil {
		adapterResolver = resolveSentinelSDKAdapter
	}
	sourceContext, cancelSources := context.WithCancel(context.Background())
	manager := &SentinelRuntimeManager{
		config:          config,
		workerLimit:     resolveSentinelWorkerLimit(config.Workers),
		sourceCache:     make(map[string]*list.Element),
		sourceLRU:       list.New(),
		bytecodeCache:   make(map[string]*list.Element),
		bytecodeLRU:     list.New(),
		bytecodeFlights: make(map[string]*sentinelBytecodeFlight),
		preferred:       make(map[sentinelPreferredKey]time.Time),
		preferredHints:  make(map[sentinelPreferredHintKey]sentinelPreferredHintEntry),
		circuits:        make(map[string]time.Time),
		sourceCircuits:  make(map[string]time.Time),
		sourceFlights:   make(map[string]*sentinelSourceFlight),
		observers:       make(map[*SentinelObserver]struct{}),
		sourceContext:   sourceContext,
		cancelSources:   cancelSources,
		now:             time.Now,
		random:          rand.Reader,
		closeRuntime:    safeCloseSentinelQJS,
		createRuntime: func(option qjs.Option) (*qjs.Runtime, error) {
			return qjs.New(option)
		},
		adapterResolver: adapterResolver,
	}
	manager.enabled.Store(config.Enabled)
	return manager
}

func normalizeSentinelRuntimeConfig(config SentinelRuntimeConfig) SentinelRuntimeConfig {
	if config.Workers < 0 {
		config.Workers = 0
	}
	if config.CacheVersions <= 0 {
		config.CacheVersions = 3
	}
	if config.CacheVersions > sentinelSDKMaxCacheVersions {
		config.CacheVersions = sentinelSDKMaxCacheVersions
	}
	if config.QueueSize < 0 {
		config.QueueSize = 0
	}
	if config.QueueSize > sentinelSDKMaxQueueSize {
		config.QueueSize = sentinelSDKMaxQueueSize
	}
	return config
}

func resolveSentinelWorkerLimit(workers int) int {
	if workers > 0 {
		return workers
	}
	workers = (runtime.GOMAXPROCS(0) + 1) / 2
	if workers < 1 {
		workers = 1
	}
	if workers > 4 {
		workers = 4
	}
	return workers
}

// UpdateConfig applies runtime limits without eagerly initializing the SDK.
func (manager *SentinelRuntimeManager) UpdateConfig(config SentinelRuntimeConfig) {
	if manager == nil {
		return
	}
	manager.lifecycleMu.Lock()
	defer manager.lifecycleMu.Unlock()
	config = normalizeSentinelRuntimeConfig(config)
	manager.mu.Lock()
	wasEnabled := manager.config.Enabled
	if manager.goVMRulesAppliedAt.IsZero() || manager.config.Compatibility.Version() != config.Compatibility.Version() {
		manager.goVMRulesAppliedAt = manager.now()
	}
	manager.config = config
	manager.workerLimit = resolveSentinelWorkerLimit(config.Workers)
	manager.trimCachesLocked()
	workersToClose := manager.trimIdleWorkersLocked()
	if wasEnabled && !config.Enabled {
		manager.enabled.Store(false)
		manager.clearWhenIdle = manager.hasAcceptedWorkLocked()
		if manager.clearWhenIdle {
			manager.grantQueuedLocked()
		} else {
			manager.clearCachesLocked()
			workersToClose = append(workersToClose, manager.drainIdleWorkersLocked()...)
		}
	} else if config.Enabled && manager.clearWhenIdle {
		manager.enabled.Store(false)
	} else if config.Enabled {
		manager.enabled.Store(true)
		manager.grantQueuedLocked()
	} else {
		manager.enabled.Store(false)
	}
	manager.mu.Unlock()
	closeSentinelQJSWorkers(workersToClose)
}

// Close rejects new work and releases all in-memory SDK state after active
// requests finish.
func (manager *SentinelRuntimeManager) Close() {
	if manager == nil {
		return
	}
	manager.lifecycleMu.Lock()
	defer manager.lifecycleMu.Unlock()
	manager.mu.Lock()
	if manager.closed {
		manager.mu.Unlock()
		return
	}
	manager.closed = true
	manager.closedFlag.Store(true)
	manager.enabled.Store(false)
	manager.clearCachesLocked()
	manager.rejectQueuedLocked(newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK runtime is closed")))
	observers := make([]*SentinelObserver, 0, len(manager.observers))
	for observer := range manager.observers {
		observers = append(observers, observer)
	}
	workersToClose := manager.drainIdleWorkersLocked()
	manager.mu.Unlock()
	for _, observer := range observers {
		observer.Close()
	}
	closeSentinelQJSWorkers(workersToClose)
	manager.sdkTaskWG.Wait()
	manager.stopQJSReclaimers()
}

// Snapshot returns a non-blocking runtime status snapshot.
func (manager *SentinelRuntimeManager) Snapshot() SentinelRuntimeSnapshot {
	if manager == nil {
		return SentinelRuntimeSnapshot{}
	}
	manager.mu.Lock()
	defer manager.mu.Unlock()
	now := manager.now()
	available := manager.config.Enabled && !manager.closed && !manager.clearWhenIdle
	if manager.latestHash != "" && manager.circuits[sentinelRuleCircuitKey(manager.latestHash, manager.config.Compatibility.Version())].After(now) {
		available = false
	}
	return SentinelRuntimeSnapshot{
		GoVMRulesHash:                  manager.config.Compatibility.Version(),
		GoVMRuleCount:                  manager.config.Compatibility.RuleCount(),
		GoVMRulesAppliedAt:             manager.goVMRulesAppliedAt,
		GoVMExtensionUses:              manager.goVMExtensionUses,
		GoVMExtensionFallbacks:         manager.goVMExtensionFallbacks,
		SDKRuntimeEnabled:              manager.config.Enabled,
		SDKWorkers:                     manager.config.Workers,
		SDKQueueSize:                   manager.config.QueueSize,
		SDKCacheVersions:               manager.config.CacheVersions,
		Initialized:                    manager.initialized,
		Available:                      available,
		WorkerLimit:                    manager.workerLimit,
		Busy:                           manager.busy,
		Queued:                         manager.queued,
		SourcePending:                  manager.sourcePending,
		SourceWaiters:                  manager.sourceWaiters,
		BytecodeWaiters:                manager.bytecodeWaiters,
		ObserverSessions:               manager.observerSessions,
		SDKVersion:                     manager.latestVersion,
		SDKSHA256:                      manager.latestHash,
		SourceCacheEntries:             len(manager.sourceCache),
		BytecodeCacheEntries:           len(manager.bytecodeCache),
		CompatibilityFallbacks:         manager.compatibilityFallbacks,
		TurnstileFallbacks:             manager.turnstileFallbacks,
		ObserverFallbacks:              manager.observerFallbacks,
		SDKPreferredHits:               manager.sdkPreferredHits,
		SessionObserverCount:           manager.sessionObserverCount,
		FallbackCount:                  manager.compatibilityFallbacks + manager.sdkPreferredHits,
		LastCompatibilityProgram:       manager.lastCompatibilityProgram,
		LastCompatibilityKind:          manager.lastCompatibilityKind,
		LastCompatibilityOperationHash: manager.lastCompatibilityOperationHash,
		LastError:                      manager.lastError,
	}
}

func (manager *SentinelRuntimeManager) beginSDKTask() (func(), error) {
	manager.mu.Lock()
	if manager.closed || !manager.config.Enabled || manager.clearWhenIdle {
		manager.mu.Unlock()
		return nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK runtime is disabled"))
	}
	manager.sdkTaskWG.Add(1)
	manager.activeTasks++
	manager.mu.Unlock()
	return manager.finishSDKTask, nil
}

func (manager *SentinelRuntimeManager) finishSDKTask() {
	if manager == nil {
		return
	}
	defer manager.sdkTaskWG.Done()
	manager.mu.Lock()
	if manager.activeTasks > 0 {
		manager.activeTasks--
	}
	workersToClose := manager.finishDrainLocked()
	manager.mu.Unlock()
	closeSentinelQJSWorkers(workersToClose)
}

func (manager *SentinelRuntimeManager) hasAcceptedWorkLocked() bool {
	return manager.activeTasks > 0 || manager.busy > 0 || manager.queued > 0 ||
		manager.sourcePending > 0 || manager.sourceWaiters > 0 || manager.bytecodeWaiters > 0 ||
		len(manager.sourceFlights) > 0 || len(manager.bytecodeFlights) > 0 || len(manager.observers) > 0
}

func (manager *SentinelRuntimeManager) finishDrainLocked() []*sentinelQJSWorker {
	if !manager.clearWhenIdle || manager.hasAcceptedWorkLocked() {
		return nil
	}
	manager.clearWhenIdle = false
	manager.clearCachesLocked()
	workersToClose := manager.drainIdleWorkersLocked()
	manager.enabled.Store(manager.config.Enabled && !manager.closed)
	if manager.config.Enabled && !manager.closed {
		manager.grantQueuedLocked()
	}
	return workersToClose
}
