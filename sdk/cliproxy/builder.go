// Package cliproxy provides the core service implementation for the CLI Proxy API.
// It includes service lifecycle management, authentication handling, file watching,
// and integration with various AI service providers through a unified interface.
package cliproxy

import (
	"fmt"
	"path/filepath"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/access"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/api"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxypool"
	internalusage "github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

// Builder constructs a Service instance with customizable providers.
// It provides a fluent interface for configuring all aspects of the service
// including authentication, file watching, HTTP server options, and lifecycle hooks.
type Builder struct {
	isolated       bool
	isolatedUsage  bool
	usageDirectory string

	// cfg holds the application configuration.
	cfg *config.Config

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

	// accessManager handles request authentication providers.
	accessManager *sdkaccess.Manager

	// coreManager handles core authentication and execution.
	coreManager *coreauth.Manager

	// serverOptions contains additional server configuration options.
	serverOptions []api.ServerOption
}

// Hooks allows callers to plug into service lifecycle stages.
// These callbacks provide opportunities to perform custom initialization
// and cleanup operations during service startup and shutdown.
type Hooks struct {
	// OnBeforeStart is called before the service starts, allowing configuration
	// modifications or additional setup.
	OnBeforeStart func(*config.Config)

	// OnAfterStart is called after the service has started successfully,
	// providing access to the service instance for additional operations.
	OnAfterStart func(*Service)
}

// NewBuilder creates a Builder with default dependencies left unset.
// Use the fluent interface methods to configure the service before calling Build().
//
// Returns:
//   - *Builder: A new builder instance ready for configuration
func NewBuilder() *Builder {
	return &Builder{}
}

// NewIsolatedBuilder prepares independent service defaults. It does not
// import a process-registered store, model registrations or usage plugins.
// Supply a core manager to share specific resources explicitly.
func NewIsolatedBuilder() *Builder {
	return &Builder{isolated: true, isolatedUsage: true}
}

// WithConfig sets the configuration instance used by the service.
//
// Parameters:
//   - cfg: The application configuration
//
// Returns:
//   - *Builder: The builder instance for method chaining
func (b *Builder) WithConfig(cfg *config.Config) *Builder {
	b.cfg = cfg
	return b
}

// WithConfigPath sets the absolute configuration file path used for reload watching.
//
// Parameters:
//   - path: The absolute path to the configuration file
//
// Returns:
//   - *Builder: The builder instance for method chaining
func (b *Builder) WithConfigPath(path string) *Builder {
	b.configPath = path
	return b
}

// WithTokenClientProvider overrides the provider responsible for token-backed clients.
func (b *Builder) WithTokenClientProvider(provider TokenClientProvider) *Builder {
	b.tokenProvider = provider
	return b
}

// WithAPIKeyClientProvider overrides the provider responsible for API key-backed clients.
func (b *Builder) WithAPIKeyClientProvider(provider APIKeyClientProvider) *Builder {
	b.apiKeyProvider = provider
	return b
}

// WithWatcherFactory allows customizing the watcher factory that handles reloads.
func (b *Builder) WithWatcherFactory(factory WatcherFactory) *Builder {
	b.watcherFactory = factory
	return b
}

// WithHooks registers lifecycle hooks executed around service startup.
func (b *Builder) WithHooks(h Hooks) *Builder {
	b.hooks = h
	return b
}

// WithAuthManager is retained for SDK source compatibility.
//
// Deprecated: The server handles login through the core credential manager.
// Use WithCoreAuthManager or call the login manager's Login method directly.
func (b *Builder) WithAuthManager(_ *sdkAuth.Manager) *Builder { return b }

// WithRequestAccessManager overrides the request authentication manager.
func (b *Builder) WithRequestAccessManager(mgr *sdkaccess.Manager) *Builder {
	b.accessManager = mgr
	return b
}

// WithCoreAuthManager overrides the runtime auth manager responsible for request execution.
func (b *Builder) WithCoreAuthManager(mgr *coreauth.Manager) *Builder {
	b.coreManager = mgr
	return b
}

// WithIsolatedUsage gives each service its own dispatcher, plugins,
// statistics and shutdown boundary. Use a different history directory for
// each service. An empty directory selects a path local to the config file.
// Omitting this option retains the SDK's shared process-wide usage scope.
func (b *Builder) WithIsolatedUsage(directory string) *Builder {
	b.isolatedUsage = true
	b.usageDirectory = directory
	return b
}

// WithServerOptions appends server configuration options used during construction.
func (b *Builder) WithServerOptions(opts ...api.ServerOption) *Builder {
	b.serverOptions = append(b.serverOptions, opts...)
	return b
}

// WithLocalManagementPassword configures a password that is only accepted from localhost management requests.
func (b *Builder) WithLocalManagementPassword(password string) *Builder {
	if password == "" {
		return b
	}
	b.serverOptions = append(b.serverOptions, api.WithLocalManagementPassword(password))
	return b
}

// WithPostAuthHook registers a hook to be called after an Auth record is created
// but before it is persisted to storage.
func (b *Builder) WithPostAuthHook(hook coreauth.PostAuthHook) *Builder {
	if hook == nil {
		return b
	}
	b.serverOptions = append(b.serverOptions, api.WithPostAuthHook(hook))
	return b
}

// Build validates the inputs before publishing runtime dependencies.
// Keep a private copy even if the caller reuses its builder or config.
func (b *Builder) Build() (*Service, error) {
	if b == nil || b.cfg == nil {
		return nil, fmt.Errorf("cliproxy: configuration is required")
	}
	if b.configPath == "" {
		return nil, fmt.Errorf("cliproxy: configuration path is required")
	}
	if err := b.cfg.ValidateServiceUpdate(b.isolated); err != nil {
		return nil, err
	}
	prepared := *b
	cfg, err := config.Clone(b.cfg)
	if err != nil {
		return nil, fmt.Errorf("cliproxy: snapshot configuration: %w", err)
	}
	prepared.cfg = cfg
	return prepared.buildService()
}

func (b *Builder) newCoreManager() (*coreauth.Manager, *routingSelectorSettings) {
	if b.coreManager != nil {
		return b.coreManager, nil
	}
	settings := routingSelectorSettingsForConfig(b.cfg)
	if b.isolated {
		store := sdkAuth.NewFileTokenStore()
		store.SetBaseDir(b.cfg.AuthDir)
		return coreauth.NewManagerWithIsolatedModels(store, settings.build(), nil), &settings
	}
	store := sdkAuth.ServiceTokenStore(b.cfg.AuthDir)
	return coreauth.NewManager(store, settings.build(), nil), &settings
}

func (b *Builder) buildService() (*Service, error) {
	usageDir := b.usageDirectory
	if b.isolatedUsage {
		if usageDir == "" {
			usageDir = filepath.Join(filepath.Dir(b.configPath), ".cli-proxy-api", "usage", filepath.Base(b.configPath))
		}
		var err error
		usageDir, err = filepath.Abs(usageDir)
		if err != nil {
			return nil, fmt.Errorf("cliproxy: resolve usage directory: %w", err)
		}
	}
	tokenProvider := b.tokenProvider
	if tokenProvider == nil {
		tokenProvider = NewFileTokenClientProvider()
	}

	apiKeyProvider := b.apiKeyProvider
	if apiKeyProvider == nil {
		apiKeyProvider = NewAPIKeyClientProvider()
	}

	accessManager := b.accessManager
	if accessManager == nil {
		accessManager = sdkaccess.NewManager()
	}

	// Prepare resources before publishing any policy to caller-owned managers.
	// A corrupt binding or fill-order file must leave the same builder reusable.
	providers, _, _, _, errAccess := access.ReconcileProviders(nil, b.cfg, accessManager.Providers())
	if errAccess != nil {
		return nil, fmt.Errorf("cliproxy: configure client access: %w", errAccess)
	}
	proxyPoolManager, errProxyPool := proxypool.NewManager(b.configPath, b.cfg)
	if errProxyPool != nil {
		return nil, fmt.Errorf("cliproxy: initialize proxy pools: %w", errProxyPool)
	}

	coreManager, initialSelector := b.newCoreManager()
	if errOrder := coreManager.ConfigureFillOrder(b.configPath); errOrder != nil {
		proxyPoolManager.Stop()
		if initialSelector != nil {
			coreManager.StopAutoRefresh()
		}
		return nil, fmt.Errorf("cliproxy: initialize fill order: %w", errOrder)
	}

	if b.coreManager == nil && !b.isolated {
		store, _ := coreManager.CredentialStoreSnapshot()
		// An explicitly registered remote store owns its mirror. Never
		// redirect a live mirror on behalf of a second service.
		if err := bindCompatibilityStore(store, b.cfg.AuthDir); err != nil {
			_ = coreManager.CloseFillOrder()
			coreManager.StopAutoRefresh()
			proxyPoolManager.Stop()
			return nil, err
		}
	}
	coreManager.InstallTransportDefaults(newDefaultRoundTripperProvider(), proxyPoolManager)
	coreManager.ApplyServiceConfig(b.cfg, nil)
	coreManager.SetOAuthModelAlias(b.cfg.OAuthModelAlias)
	proxyPoolManager.SetAuthSource(coreManager)
	accessManager.SetProviders(providers)

	service := &Service{
		cfg:              b.cfg,
		configPath:       b.configPath,
		tokenProvider:    tokenProvider,
		apiKeyProvider:   apiKeyProvider,
		watcherFactory:   b.watcherFactory,
		hooks:            b.hooks,
		isolated:         b.isolated,
		accessManager:    accessManager,
		coreManager:      coreManager,
		initialSelector:  initialSelector,
		proxyPoolManager: proxyPoolManager,
		serverOptions:    append([]api.ServerOption(nil), b.serverOptions...),
		startupState:     api.NewStartupState(),
	}
	if b.isolatedUsage {
		service.usageRuntime = internalusage.NewServiceRuntime(usageDir)
		service.usageRuntime.SetEnabled(b.cfg.UsageStatisticsEnabled)
		coreManager.SetUsageManager(service.usageRuntime.Dispatcher())
	}
	return service, nil
}

func bindCompatibilityStore(store coreauth.Store, root string) error {
	if _, file := store.(*sdkAuth.FileTokenStore); file {
		return nil
	}
	if mirror, ok := store.(interface{ AuthDir() string }); ok {
		if fixed := mirror.AuthDir(); fixed != "" {
			requested, err := filepath.Abs(root)
			actual, errMirror := filepath.Abs(fixed)
			if root != "" && (err != nil || errMirror != nil || requested != actual) {
				return fmt.Errorf("cliproxy: registered credential mirror belongs to another directory")
			}
			return nil
		}
	}
	if directory, ok := store.(interface{ SetBaseDir(string) }); ok {
		directory.SetBaseDir(root)
	}
	return nil
}
