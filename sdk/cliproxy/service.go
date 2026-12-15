// Package cliproxy provides the core service implementation for the CLI Proxy API.
// It includes service lifecycle management, authentication handling, file watching,
// and integration with various AI service providers through a unified interface.
package cliproxy

import (
	"context"
	"crypto/sha256"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/api"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxypool"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	internalusage "github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/wsrelay"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	sdkusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

// Service wraps the proxy server lifecycle so external programs can embed the CLI proxy.
// It manages the complete lifecycle including authentication, file watching, HTTP server,
// and integration with various AI service providers.
type Service struct {
	// cfg holds the current application configuration.
	cfg *config.Config

	copilotCatalogs   *copilotCatalogRefresher
	xaiVersionCancel  context.CancelFunc
	xaiVersionWG      sync.WaitGroup
	codexStateCancel  context.CancelFunc
	codexStateWG      sync.WaitGroup
	codexStateStopped bool
	// cfgMu protects concurrent access to the configuration.
	cfgMu sync.RWMutex

	// While a reload is tentative, usage workers keep the committed config.
	// Like cfg, this pointer is protected by cfgMu.
	usageCommittedConfig *config.Config

	// runtimeConfigApplyMu serializes configuration commits with shutdown.
	runtimeConfigApplyMu    sync.Mutex
	runtimeConfigClosed     atomic.Bool
	runtimeConfigDigest     [sha256.Size]byte
	runtimeConfigHashed     bool
	runtimeReconcilePending bool

	// configPath is the path to the configuration file.
	configPath string

	// tokenProvider handles loading token-based clients.
	tokenProvider TokenClientProvider

	// apiKeyProvider handles loading API key-based clients.
	apiKeyProvider APIKeyClientProvider

	// watcherFactory creates file watcher instances.
	watcherFactory WatcherFactory

	// hooks provides lifecycle callbacks.
	hooks Hooks

	// serverOptions contains additional server configuration options.
	serverOptions []api.ServerOption

	// server is the HTTP API server instance.
	server *api.Server

	// pprofServer manages the optional pprof HTTP debug server.
	pprofServer *pprofServer

	// serverErr channel for server startup/shutdown errors.
	serverErr <-chan error

	// startupState gates proxy routes until essential routing initialization is complete.
	startupState *api.StartupState

	// watcher handles file system monitoring.
	watcher *WatcherWrapper

	// watcherCancel cancels the watcher context.
	watcherCancel context.CancelFunc

	// authUpdates channel for authentication updates.
	authUpdates chan watcher.AuthUpdate

	// authQueueMu protects the auth update consumer lifecycle.
	authQueueMu sync.Mutex

	// authQueueStop cancels the auth update queue processing.
	authQueueStop context.CancelFunc

	// authQueueDone is closed when the auth update consumer exits.
	authQueueDone chan struct{}

	// authQueueWaitObserved is used by shutdown tests to observe the consumer join.
	authQueueWaitObserved func()

	// authQueueStoppedObserved is used by shutdown tests to observe a completed join.
	authQueueStoppedObserved func()

	// modelSyncMu protects the background model sync worker pool state.
	modelSyncMu sync.Mutex

	// modelSyncCancel stops the optional background model sync workers.
	modelSyncCancel context.CancelFunc

	// modelSyncDone is closed when the model sync workers exit.
	modelSyncDone chan struct{}

	// modelSyncGeneration prevents workers from a stopped pool from completing
	// tasks retained for a newer pool.
	modelSyncGeneration uint64

	// modelSyncNextEpoch assigns a unique lifecycle to each auth sync task.
	modelSyncNextEpoch uint64

	// modelSyncQueue carries auth IDs that need registry and scheduler resync.
	modelSyncQueue chan string

	// modelSyncPending deduplicates queued or running auth sync tasks.
	modelSyncPending map[string]modelSyncTaskState

	// modelSyncOverflow retains deduplicated tasks while modelSyncQueue is full.
	modelSyncOverflow          []string
	modelSyncOverflowTokens    []uint64
	modelSyncOverflowSet       map[string]struct{}
	modelSyncOverflowToken     map[string]uint64
	modelSyncOverflowNextToken uint64

	// chatGPTWebImportModelsEnabled tracks the last model-validation setting
	// applied by the Service. Management endpoints mutate the shared config
	// before the file watcher reloads it, so pointer comparison is insufficient.
	chatGPTWebImportModelsEnabled atomic.Bool

	// modelSyncMutationLockedObserved is used by concurrency tests to observe
	// the exact point where model synchronization owns the auth mutation lock.
	modelSyncMutationLockedObserved func(*coreauth.Auth)

	// authUpdateMutationLockedObserved is used by concurrency tests to observe
	// the exact point where a watcher update owns the auth mutation lock.
	authUpdateMutationLockedObserved func(*coreauth.Auth)

	// antigravityModelCapabilities caches per-auth model discovery results.
	antigravityModelCapabilities sync.Map

	// chatGPTWebModelCatalog caches the last successful per-auth web catalog.
	chatGPTWebModelCatalog sync.Map

	// chatGPTWebCatalogCommitObserved observes catalog commits after installation validation.
	chatGPTWebCatalogCommitObserved func(*coreauth.Auth)

	// chatGPTWebReloginObserved observes re-login scheduling after model state is synchronized.
	chatGPTWebReloginObserved func(*coreauth.Auth)

	// modelSyncAuthLoadedObserved observes the auth snapshot loaded before mutation serialization.
	modelSyncAuthLoadedObserved func(*coreauth.Auth)

	// authModelTransitionMu protects per-auth model transition lock lifecycle.
	authModelTransitionMu sync.Mutex

	// authModelTransitionLocks serializes registry transitions for each auth ID.
	authModelTransitionLocks map[string]*authModelTransitionLockEntry

	// chatGPTWebModelFetchMu protects per-auth catalog fetch lock lifecycle.
	chatGPTWebModelFetchMu sync.Mutex

	// chatGPTWebModelFetchLocks serializes catalog fetches for each auth ID.
	chatGPTWebModelFetchLocks map[string]*chatGPTWebModelFetchLockEntry

	// usagePersistenceMu protects the periodic persistence loop lifecycle.
	usagePersistenceMu sync.Mutex

	// usagePersistenceCancel stops the periodic usage persistence loop.
	usagePersistenceCancel context.CancelFunc

	// usagePersistenceDone is closed when the periodic usage persistence loop exits.
	usagePersistenceDone chan struct{}

	// usageRestoreMu protects the cancellable one-shot background restore.
	usageRestoreMu sync.Mutex

	usageRestoreCancel  context.CancelFunc
	usageRestoreDone    chan struct{}
	usageRestoreActive  bool
	usageRestoreApplied bool
	usageRestoreSource  internalusage.StatisticsStorageSnapshot
	// usageRestoreNeedsSidecar remains true after an interrupted or failed
	// restore so shutdown cannot overwrite an unapplied main snapshot.
	usageRestoreNeedsSidecar bool
	usageRestoreStartedAt    time.Time
	usageRestoreCompletedAt  time.Time
	usageRestoreAdded        int64
	usageRestoreSkipped      int64
	usageRestoreErrorCode    string

	// usageStats optionally overrides the shared usage statistics store for tests.
	usageStats *internalusage.RequestStatistics

	// authManager handles legacy authentication operations.
	authManager *sdkAuth.Manager

	// accessManager handles request authentication providers.
	accessManager *sdkaccess.Manager

	// coreManager handles core authentication and execution.
	coreManager *coreauth.Manager

	// proxyPoolManager owns stable per-credential proxy bindings and health checks.
	proxyPoolManager *proxypool.Manager

	// chatGPTWebExecutorMu protects shared login coordinator initialization.
	chatGPTWebExecutorMu sync.Mutex

	// chatGPTWebLoginCoordinator serializes account login operations service-wide.
	chatGPTWebLoginCoordinator *executor.ChatGPTWebLoginCoordinator

	// shutdownOnce starts the shared shutdown task only once.
	shutdownOnce sync.Once
	shutdownDone chan struct{}

	// shutdownErr retains non-executor errors from the one-time shutdown sequence.
	shutdownErr error

	// wsGateway manages websocket Gemini providers.
	wsGateway *wsrelay.Manager

	// maintenanceMu protects auth maintenance queue state.
	maintenanceMu sync.Mutex

	// maintenanceCancel stops the optional auth maintenance worker.
	maintenanceCancel context.CancelFunc

	// maintenanceDone is closed when the maintenance worker exits.
	maintenanceDone chan struct{}

	// maintenanceQueue stores pending auth file deletions.
	maintenanceQueue []authMaintenanceCandidate

	// maintenancePending deduplicates queued auth files by canonical path.
	maintenancePending map[string]struct{}

	// maintenanceGeneration tracks cancellation generations for auth maintenance keys.
	maintenanceGeneration map[string]uint64

	// maintenanceStaged tracks paths whose watcher events belong to maintenance deletion.
	maintenanceStaged map[string]int

	// maintenanceDeleteGenerations retains durable deletion identities across safe retries.
	maintenanceDeleteGenerations map[string]*authfileguard.DeleteGeneration

	// maintenanceDeleteClearing prevents a replacement delete generation from
	// starting while a canceled queued generation clears its durable quarantine.
	maintenanceDeleteClearing map[string]*authfileguard.DeleteGeneration

	// maintenanceWake nudges the maintenance worker to wake early.
	maintenanceWake chan struct{}

	// maintenanceDirtyQueue stores changed auth IDs that need an indexed policy check.
	maintenanceDirtyQueue []string

	// maintenanceDirtySet deduplicates changed auth IDs waiting for policy checks.
	maintenanceDirtySet map[string]struct{}

	// maintenanceRescanNeeded preserves work rejected by bounded queues.
	maintenanceRescanNeeded bool
	maintenanceBackpressure uint64

	// maintenanceDependencyReconcilePending retries retained Codex cleanup after a transient failure.
	maintenanceDependencyReconcilePending bool

	// chatGPTWebDeadAuthDeletedCount tracks successful automatic dead credential deletions for this process.
	chatGPTWebDeadAuthDeletedCount atomic.Uint64
}

// RegisterUsagePlugin registers a usage plugin on the global usage manager.
// This allows external code to monitor API usage and token consumption.
//
// Parameters:
//   - plugin: The usage plugin to register
func (s *Service) RegisterUsagePlugin(plugin sdkusage.Plugin) {
	sdkusage.RegisterPlugin(plugin)
}

// newDefaultAuthManager creates a default authentication manager with all supported providers.
func newDefaultAuthManager() *sdkAuth.Manager {
	return sdkAuth.NewManager(
		sdkAuth.GetTokenStore(),
		sdkAuth.NewCodexAuthenticator(),
		sdkAuth.NewClaudeAuthenticator(),
		sdkAuth.NewMetaAuthenticator(),
		sdkAuth.NewDevinAuthenticator(),
		sdkAuth.NewXAIAuthenticator(),
		sdkAuth.CopilotAuthenticator{},
	)
}

const (
	usagePersistenceDisabledPollInterval    = 5 * time.Second
	authMaintenanceDisabledPollInterval     = 5 * time.Second
	defaultMaintenanceScanIntervalSeconds   = 30
	defaultMaintenanceDeleteIntervalSeconds = 5
	defaultMaintenanceQuotaStrikeThreshold  = 6
	authMaintenanceStagedIgnoreWindow       = 200 * time.Millisecond
	authMaintenanceCheckpointDeletes        = 64
	authMaintenanceDirtyBatchSize           = 256
	authMaintenanceQueueLimit               = 4096
	authMaintenanceDirtyQueueLimit          = 4096
	defaultModelSyncWorkers                 = 4
	defaultModelSyncQueueSize               = 256
	authMaintenanceBootstrapWorkers         = 4
	authMaintenanceBootstrapQueueSize       = 256
	authMaintenanceMetadataPrefix           = "auth_maintenance_"
	authMaintenanceActionMetadataKey        = "auth_maintenance_action"
	authMaintenanceReasonMetadataKey        = "auth_maintenance_reason"
	authMaintenanceMarkedAtMetadataKey      = "auth_maintenance_marked_at"
	authMaintenancePendingDeleteMetadataKey = "auth_maintenance_pending_delete"
	authMaintenancePreviousDisabledKey      = "auth_maintenance_previous_disabled"
	authMaintenanceDeleteAction             = "delete"
	authMaintenanceDisableAction            = "disable"
)

var authMaintenanceDeleteRetryDelays = [...]time.Duration{
	time.Second,
	5 * time.Second,
	30 * time.Second,
	time.Minute,
	5 * time.Minute,
}

var (
	readAuthMaintenanceFile   = os.ReadFile
	statAuthMaintenanceFile   = os.Stat
	removeAuthMaintenanceFile = os.Remove
	renameAuthMaintenanceFile = os.Rename
)

type authMaintenanceCandidate struct {
	Key           string
	Path          string
	IDs           []string
	SourceHashes  map[string]string
	Reason        string
	Generation    uint64
	Attempts      int
	NextAttemptAt time.Time
}

type modelSyncTaskState struct {
	epoch              uint64
	installationID     string
	importOnly         bool
	nextEpoch          uint64
	nextInstallationID string
	nextImportOnly     bool
	queued             bool
	running            bool
	dirty              bool
}

type authModelTransitionLockEntry struct {
	semaphore  chan struct{}
	references int
}
