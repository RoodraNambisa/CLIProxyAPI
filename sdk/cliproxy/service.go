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
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxypool"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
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
	modelRefresh      *registry.ModelRefreshSubscription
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

	modelSync modelSyncQueue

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

	// Fetch and publication serialize independently. No network request
	// holds a registry transition lock.
	modelTransitions modelOperationLocks
	catalogFetches   modelOperationLocks

	usageRestore usageRestoreState
	usageWriter  usageWriterLoop

	// A nil runtime selects the SDK's shared compatibility scope.
	usageRuntime *internalusage.Runtime

	// authManager handles legacy authentication operations.
	authManager *sdkAuth.Manager

	// accessManager handles request authentication providers.
	accessManager *sdkaccess.Manager

	// coreManager handles core authentication and execution.
	coreManager *coreauth.Manager

	// Only a selector created by Builder can be replaced by a startup hook.
	initialSelector *routingSelectorSettings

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

	maintenance maintenanceQueue

	// chatGPTWebDeadAuthDeletedCount tracks successful automatic dead credential deletions for this process.
	chatGPTWebDeadAuthDeletedCount atomic.Uint64
}

// RegisterUsagePlugin registers a usage plugin with this service's dispatcher.
// This allows external code to monitor API usage and token consumption.
//
// Parameters:
//   - plugin: The usage plugin to register
func (s *Service) RegisterUsagePlugin(plugin sdkusage.Plugin) {
	if s == nil {
		sdkusage.RegisterPlugin(plugin)
		return
	}
	s.usageRuntime.Dispatcher().Register(plugin)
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
