// Package api provides the HTTP API server implementation for the CLI Proxy API.
// It includes the main server struct, routing setup, middleware for CORS and authentication,
// and integration with various AI API handlers (OpenAI, Claude, Gemini).
// The server supports hot-reloading of clients and configuration.
package api

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	configaccess "github.com/router-for-me/CLIProxyAPI/v6/internal/access/config_access"
	managementHandlers "github.com/router-for-me/CLIProxyAPI/v6/internal/api/handlers/management"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/api/middleware"
	codexlive "github.com/router-for-me/CLIProxyAPI/v6/internal/client/codex/live"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexvideo"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/managementasset"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxypool"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelservice"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	log "github.com/sirupsen/logrus"
)

const oauthCallbackSuccessHTML = `<html><head><meta charset="utf-8"><title>Authentication successful</title><script>setTimeout(function(){window.close();},5000);</script></head><body><h1>Authentication successful!</h1><p>You can close this window.</p><p>This window will close automatically in 5 seconds.</p></body></html>`

type requestLoggerFactory = func(*config.Config, string) logging.RequestLogger

type serverOptionConfig struct {
	usageRuntime         *usage.Runtime
	extraMiddleware      []gin.HandlerFunc
	engineConfigurator   func(*gin.Engine)
	routerConfigurator   func(*gin.Engine, *handlers.BaseAPIHandler, *config.Config)
	requestLoggerFactory requestLoggerFactory
	localPassword        string
	keepAliveEnabled     bool
	keepAliveTimeout     time.Duration
	keepAliveOnTimeout   func()
	postAuthHook         auth.PostAuthHook
	authStatusHook       auth.AuthStatusHook
	authDeleteHook       func(context.Context, []*auth.Auth)
	dependencyReconcile  func(context.Context, string) ([]string, error)
	deadAuthDeleteCount  func() uint64
	proxyPoolManager     *proxypool.Manager
	runtimeConfigApply   func(context.Context, *config.Config) (config.RuntimeApplyResult, error)
	startupState         *StartupState
	usageRestoreStatus   func() usage.RestoreRuntimeSnapshot
}

// ServerOption customises HTTP server construction.
type ServerOption func(*serverOptionConfig)

func defaultRequestLoggerFactory(logDir string) requestLoggerFactory {
	return withRequestErrorPolicy(func(cfg *config.Config, configPath string) logging.RequestLogger {
		return logging.NewFileRequestLogger(cfg.RequestLog, logDir, filepath.Dir(configPath), cfg.ErrorLogsMaxFiles)
	})
}

// The standalone SDK file logger retains errors by default. Apply CPA's
// opt-in policy before exposing either a default or a custom logger.
func withRequestErrorPolicy(factory requestLoggerFactory) requestLoggerFactory {
	if factory == nil {
		return nil
	}
	return func(cfg *config.Config, path string) logging.RequestLogger {
		logger := factory(cfg, path)
		if setter, ok := logger.(interface{ SetErrorLogging(bool) }); ok {
			setter.SetErrorLogging(cfg.RequestErrorLogEnabled())
		}
		return logger
	}
}

// WithMiddleware appends additional Gin middleware during server construction.
func WithMiddleware(mw ...gin.HandlerFunc) ServerOption {
	return func(cfg *serverOptionConfig) {
		cfg.extraMiddleware = append(cfg.extraMiddleware, mw...)
	}
}

// WithEngineConfigurator allows callers to mutate the Gin engine prior to middleware setup.
func WithEngineConfigurator(fn func(*gin.Engine)) ServerOption {
	return func(cfg *serverOptionConfig) {
		cfg.engineConfigurator = fn
	}
}

// WithRouterConfigurator appends a callback after default routes are registered.
func WithRouterConfigurator(fn func(*gin.Engine, *handlers.BaseAPIHandler, *config.Config)) ServerOption {
	return func(cfg *serverOptionConfig) {
		cfg.routerConfigurator = fn
	}
}

// WithLocalManagementPassword stores a runtime-only management password accepted for localhost requests.
func WithLocalManagementPassword(password string) ServerOption {
	return func(cfg *serverOptionConfig) {
		cfg.localPassword = password
	}
}

// WithKeepAliveEndpoint enables a keep-alive endpoint with the provided timeout and callback.
func WithKeepAliveEndpoint(timeout time.Duration, onTimeout func()) ServerOption {
	return func(cfg *serverOptionConfig) {
		if timeout <= 0 || onTimeout == nil {
			return
		}
		cfg.keepAliveEnabled = true
		cfg.keepAliveTimeout = timeout
		cfg.keepAliveOnTimeout = onTimeout
	}
}

// WithRequestLoggerFactory customises request logger creation.
func WithRequestLoggerFactory(factory func(*config.Config, string) logging.RequestLogger) ServerOption {
	return func(cfg *serverOptionConfig) {
		cfg.requestLoggerFactory = withRequestErrorPolicy(factory)
	}
}

// WithPostAuthHook registers a hook to be called after auth record creation.
func WithPostAuthHook(hook auth.PostAuthHook) ServerOption {
	return func(cfg *serverOptionConfig) {
		cfg.postAuthHook = hook
	}
}

// WithAuthStatusHook registers a hook to be called after auth status changes.
func WithAuthStatusHook(hook auth.AuthStatusHook) ServerOption {
	return func(cfg *serverOptionConfig) {
		cfg.authStatusHook = hook
	}
}

// WithAuthDeleteHook registers service-owned cleanup after management deletes credentials.
func WithAuthDeleteHook(hook func(context.Context, []*auth.Auth)) ServerOption {
	return func(cfg *serverOptionConfig) {
		cfg.authDeleteHook = hook
	}
}

// WithChatGPTWebDependencyReconcileHook registers dependency cleanup owned by the service.
func WithChatGPTWebDependencyReconcileHook(hook func(context.Context, string) ([]string, error)) ServerOption {
	return func(cfg *serverOptionConfig) {
		cfg.dependencyReconcile = hook
	}
}

// WithChatGPTWebDeadAuthDeleteCountProvider exposes the process-local automatic deletion count.
func WithChatGPTWebDeadAuthDeleteCountProvider(provider func() uint64) ServerOption {
	return func(cfg *serverOptionConfig) {
		cfg.deadAuthDeleteCount = provider
	}
}

// WithProxyPoolManager exposes structured proxy runtime state to management endpoints.
func WithProxyPoolManager(manager *proxypool.Manager) ServerOption {
	return func(cfg *serverOptionConfig) {
		cfg.proxyPoolManager = manager
	}
}

// WithRuntimeConfigApply registers the service-owned runtime configuration
// transaction used by both management writes and file-watcher reloads.
func WithRuntimeConfigApply(apply func(context.Context, *config.Config) (config.RuntimeApplyResult, error)) ServerOption {
	return func(cfg *serverOptionConfig) {
		cfg.runtimeConfigApply = apply
	}
}

// WithStartupState installs a service-owned readiness and startup diagnostics
// state. Servers created without this option remain immediately ready for SDK
// compatibility.
func WithStartupState(state *StartupState) ServerOption {
	return func(cfg *serverOptionConfig) {
		cfg.startupState = state
	}
}

// WithUsageRuntime binds request accounting, management operations, Live
// sessions and reloads to one runtime owned by the calling service.
func WithUsageRuntime(runtime *usage.Runtime) ServerOption {
	return func(cfg *serverOptionConfig) { cfg.usageRuntime = runtime }
}

// WithUsageRestoreStatusProvider exposes safe background Usage restore state.
func WithUsageRestoreStatusProvider(provider func() usage.RestoreRuntimeSnapshot) ServerOption {
	return func(cfg *serverOptionConfig) {
		cfg.usageRestoreStatus = provider
	}
}

// Server represents the main API server.
// It encapsulates the Gin engine, HTTP server, handlers, and configuration.
type Server struct {
	sentinelOnly    bool
	sentinelSolver  *sentinelservice.Service
	sentinelInitErr error
	// engine is the Gin web framework engine instance.
	engine *gin.Engine
	// Mirrors the immutable proxy list loaded into Gin at startup.
	startupProxyTrust proxyTrust

	// server is the underlying HTTP server.
	server *http.Server

	// handlers contains the API handlers for processing requests.
	handlers     *handlers.BaseAPIHandler
	codexLive    *codexlive.Handler
	usageRuntime *usage.Runtime

	// cfg holds the current server configuration.
	configMu sync.RWMutex
	cfg      *config.Config

	// configUpdateMu serializes direct UpdateClients callers. Service-owned
	// runtime transactions already serialize their work, but the API package can
	// also be embedded without a Service.
	configUpdateMu sync.Mutex

	// The isolated snapshots coincide outside a transaction. Reversible
	// changes may be staged while requests still use the committed policy.
	reloadBaseline  *config.Config
	committedPolicy *config.Config

	// accessManager handles request authentication providers.
	accessManager *sdkaccess.Manager

	// logDir is shared by the default writer, management and all reloads.
	logDir     string
	logCleaner *logging.ServerLogCleaner

	// requestLogger is the request logger instance for dynamic configuration updates.
	requestLogger logging.RequestLogger
	loggerToggle  func(bool)

	// configFilePath is the absolute path to the YAML config file for persistence.
	configFilePath  string
	managementPanel managementasset.FileServer

	// currentPath is the absolute path to the current working directory.
	currentPath string

	// wsRoutes tracks registered websocket upgrade paths.
	wsRouteMu     sync.Mutex
	wsRoutes      map[string]struct{}
	wsAuthChanged func(bool, bool)
	wsAuthEnabled atomic.Bool

	// management handler
	mgmt *managementHandlers.Handler

	// managementRoutesEnabled controls whether management endpoints serve real handlers.
	managementRoutesEnabled atomic.Bool
	// managementRoutesMu protects route registration maps for hot-reloaded access paths.
	managementRoutesMu sync.Mutex
	// managementAPIPrefixes tracks registered management API prefixes.
	managementAPIPrefixes map[string]struct{}
	// managementSurfacePaths tracks registered management page and OAuth callback paths.
	managementSurfacePaths map[string]struct{}

	// envManagementSecret indicates whether MANAGEMENT_PASSWORD is configured.
	envManagementSecret bool

	localPassword string

	keepAliveEnabled   bool
	keepAliveTimeout   time.Duration
	keepAliveOnTimeout func()
	keepAliveHeartbeat chan struct{}
	keepAliveStop      chan struct{}

	startupState *StartupState
}

// currentConfig returns the immutable configuration currently used by the API
// server. Runtime updates replace the pointer instead of mutating the value.
func (s *Server) currentConfig() *config.Config {
	if s == nil {
		return nil
	}
	s.configMu.RLock()
	current := s.cfg
	s.configMu.RUnlock()
	return current
}

func (s *Server) setCurrentConfig(cfg *config.Config) {
	if s == nil {
		return
	}
	s.configMu.Lock()
	s.cfg = cfg
	s.configMu.Unlock()
}

// NewServer creates and initializes a new API server instance.
// It sets up the Gin engine, middleware, routes, and handlers.
//
// Parameters:
//   - cfg: The server configuration
//   - authManager: core runtime auth manager
//   - accessManager: request authentication manager
//
// Returns:
//   - *Server: A new server instance
func NewServer(cfg *config.Config, authManager *auth.Manager, accessManager *sdkaccess.Manager, configFilePath string, opts ...ServerOption) *Server {
	logDir := logging.ResolveLogDirectory(cfg)
	optionState := &serverOptionConfig{
		requestLoggerFactory: defaultRequestLoggerFactory(logDir),
	}
	for i := range opts {
		opts[i](optionState)
	}
	// Set gin mode
	if !cfg.Debug {
		gin.SetMode(gin.ReleaseMode)
	}

	// Create gin engine
	engine := gin.New()
	trust := configureTrustedProxies(engine, cfg.TrustedProxies, zeaburGateway)
	if optionState.engineConfigurator != nil {
		optionState.engineConfigurator(engine)
	}

	// Add middleware
	var serverRef *Server
	if owner := optionState.usageRuntime; owner != nil {
		owner.SetEnabled(cfg.UsageStatisticsEnabled)
		dispatcher := owner.Dispatcher()
		engine.Use(func(c *gin.Context) {
			// Direct Gin invocation bypasses http.Server.BaseContext.
			if coreusage.ManagerFromContext(c.Request.Context()) != dispatcher {
				c.Request = c.Request.WithContext(coreusage.WithManager(c.Request.Context(), dispatcher))
			}
		})
	}
	engine.Use(logging.GinLogrusLogger())
	engine.Use(logging.GinLogrusRecovery())
	engine.Use(func(c *gin.Context) {
		current := serverRef.currentConfig()
		if current == nil {
			current = cfg
		}
		limit := current.MaxRequestBodyBytes
		if c.Request.Method == http.MethodPost {
			switch c.FullPath() {
			case "/v1/live/sessions":
				if limit <= 0 || limit > codexlive.MaxLiveEnvelope {
					limit = codexlive.MaxLiveEnvelope
				}
			case "/v1/files":
				// The multipart handler enforces its own streaming cap after
				// reserving memory. Never pre-read chunked uploads here.
				if limit <= 0 || limit > codexvideo.MaxUploadBytes {
					limit = codexvideo.MaxUploadBytes
				}
				if c.Request.ContentLength > limit {
					c.AbortWithStatusJSON(http.StatusRequestEntityTooLarge, gin.H{"error": gin.H{"type": "invalid_request_error", "message": "Upload exceeds request size limit"}})
					return
				}
				c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, limit)
				limit = 0
			}
		}
		if !middleware.CheckBodyLimit(c, limit) {
			return
		}
		middleware.CompressResponse(c, current.ResponseCompression)
	})
	for _, mw := range optionState.extraMiddleware {
		engine.Use(mw)
	}

	// Add request logging middleware (positioned after recovery, before auth)
	var requestLogger logging.RequestLogger
	var toggle func(bool)
	if !cfg.CommercialMode {
		if optionState.requestLoggerFactory != nil {
			requestLogger = optionState.requestLoggerFactory(cfg, configFilePath)
		}
		if requestLogger != nil {
			engine.Use(middleware.RequestLoggingMiddleware(requestLogger, func() config.RequestBodyReleaseConfig {
				if serverRef != nil {
					if current := serverRef.currentConfig(); current != nil {
						return current.RequestBodyRelease
					}
				}
				if cfg != nil {
					return cfg.RequestBodyRelease
				}
				return config.RequestBodyReleaseConfig{}
			}))
			if _, both := requestLogger.(interface{ SetLoggingPolicy(bool, bool) }); !both {
				if setter, ok := requestLogger.(interface{ SetEnabled(bool) }); ok {
					toggle = setter.SetEnabled
				}
			}
		}
	}

	engine.Use(corsMiddleware())
	wd, err := os.Getwd()
	if err != nil {
		wd = configFilePath
	}

	envAdminPassword, envAdminPasswordSet := os.LookupEnv("MANAGEMENT_PASSWORD")
	envAdminPassword = strings.TrimSpace(envAdminPassword)
	envManagementSecret := envAdminPasswordSet && envAdminPassword != ""

	// Create server instance
	s := &Server{
		engine:                 engine,
		startupProxyTrust:      trust,
		handlers:               handlers.NewBaseAPIHandlers(sdkHandlerConfig(cfg), authManager),
		codexLive:              codexlive.NewHandlerWithUsage(cfg, authManager, optionState.usageRuntime.Dispatcher()),
		usageRuntime:           optionState.usageRuntime,
		cfg:                    cfg,
		accessManager:          accessManager,
		logDir:                 logDir,
		requestLogger:          requestLogger,
		loggerToggle:           toggle,
		configFilePath:         configFilePath,
		currentPath:            wd,
		envManagementSecret:    envManagementSecret,
		wsRoutes:               make(map[string]struct{}),
		managementAPIPrefixes:  make(map[string]struct{}),
		managementSurfacePaths: make(map[string]struct{}),
		startupState:           optionState.startupState,
	}
	if s.startupState == nil {
		s.startupState = newReadyStartupState()
	}
	serverRef = s
	s.wsAuthEnabled.Store(cfg.WebsocketAuth)
	if baseline, err := config.Clone(cfg); err == nil {
		s.reloadBaseline = baseline
		s.committedPolicy = baseline
	} else {
		log.Error("failed to isolate initial configuration for rollback")
	}
	s.applyAccessConfig(nil, cfg)
	if authManager != nil {
		authManager.SetRetryConfig(cfg.RequestRetry, time.Duration(cfg.MaxRetryInterval)*time.Second, cfg.MaxRetryCredentials)
		authManager.SetConfig(cfg)
	}
	managementasset.SetCurrentConfig(cfg)
	auth.SetQuotaCooldownDisabled(cfg.DisableCooling)
	applySignatureCacheConfig(nil, cfg)
	// Initialize management with an isolated snapshot so handler mutations do
	// not change the live service configuration before the runtime transaction.
	managementCfg, errManagementClone := config.Clone(cfg)
	if errManagementClone != nil {
		log.WithError(errManagementClone).Error("failed to isolate management configuration snapshot")
		managementCfg = cfg
	}
	s.mgmt = managementHandlers.NewHandler(managementCfg, configFilePath, authManager)
	s.mgmt.SetUsageRuntime(s.usageRuntime)
	s.mgmt.SetAPIKeyUsageProvider(func(keys []string) map[string]string {
		return configaccess.APIKeyLastUsed(accessManager, keys)
	})
	if errSolverPath := cfg.ValidateSentinelSolver(); errSolverPath != nil {
		s.sentinelInitErr = errSolverPath
	} else {
		s.sentinelSolver, s.sentinelInitErr = sentinelservice.New(cfg.SentinelSolver)
	}
	if s.sentinelSolver != nil {
		s.mgmt.SetSentinelSolver(s.sentinelSolver)
	}
	s.mgmt.SetProxyPoolManager(optionState.proxyPoolManager)
	runtimeConfigApply := optionState.runtimeConfigApply
	if runtimeConfigApply == nil {
		runtimeConfigApply = func(_ context.Context, candidate *config.Config) (config.RuntimeApplyResult, error) {
			if errUpdate := s.UpdateClients(candidate); errUpdate != nil {
				return config.RuntimeApplyResult{}, errUpdate
			}
			return config.RuntimeApplyResult{Applied: true}, nil
		}
	}
	s.mgmt.SetRuntimeConfigApplier(runtimeConfigApply)
	if optionState.localPassword != "" {
		s.mgmt.SetLocalPassword(optionState.localPassword)
	}
	s.mgmt.SetLogDirectory(s.logDir)
	if optionState.postAuthHook != nil {
		s.mgmt.SetPostAuthHook(optionState.postAuthHook)
	}
	if optionState.authStatusHook != nil {
		s.mgmt.SetAuthStatusHook(optionState.authStatusHook)
	}
	if optionState.authDeleteHook != nil {
		s.mgmt.SetAuthDeleteHook(optionState.authDeleteHook)
	}
	if optionState.dependencyReconcile != nil {
		s.mgmt.SetChatGPTWebDependencyReconcileHook(optionState.dependencyReconcile)
	}
	if optionState.deadAuthDeleteCount != nil {
		s.mgmt.SetChatGPTWebDeadAuthDeleteCountProvider(optionState.deadAuthDeleteCount)
	}
	if optionState.usageRestoreStatus != nil {
		s.mgmt.SetUsageRestoreStatusProvider(optionState.usageRestoreStatus)
	}
	s.localPassword = optionState.localPassword

	// Setup routes
	s.setupRoutes()

	// Apply additional router configurators from options
	if optionState.routerConfigurator != nil {
		optionState.routerConfigurator(engine, s.handlers, cfg)
	}

	// Register management routes before the HTTP server starts. Runtime updates
	// only toggle availability; Gin route mutation is not safe while serving.
	hasManagementSecret := cfg.RemoteManagement.SecretKey != "" || envManagementSecret || s.localPassword != ""
	s.managementRoutesEnabled.Store(hasManagementSecret)
	s.registerManagementRoutes()

	if optionState.keepAliveEnabled {
		s.enableKeepAlive(optionState.keepAliveTimeout, optionState.keepAliveOnTimeout)
	}

	// Create HTTP server
	s.server = &http.Server{
		Addr:    fmt.Sprintf("%s:%d", cfg.Host, cfg.Port),
		Handler: engine,
	}
	if s.usageRuntime != nil {
		// Bind the immutable owner once rather than copying each HTTP request.
		base := coreusage.WithManager(context.Background(), s.usageRuntime.Dispatcher())
		s.server.BaseContext = func(net.Listener) context.Context { return base }
	}
	if s.sentinelSolver != nil {
		s.server.Handler = s.sentinelSolver.Handler(engine, s.limitSolverBody)
	}

	return s
}

// Start begins listening for and serving HTTP or HTTPS requests.
// It's a blocking call and will only return on an unrecoverable error.
//
// Returns:
//   - error: An error if the server fails to start
func (s *Server) Start() error {
	_, serverErr, errListen := s.StartListening()
	if errListen != nil {
		return errListen
	}
	return <-serverErr
}

// StartListening synchronously binds the configured socket and validates TLS
// material before starting Serve in the background. A successful return proves
// that the listener is owned by this server; callers can safely publish
// listener readiness without relying on a timing heuristic.
func (s *Server) StartListening() (net.Addr, <-chan error, error) {
	if s == nil || s.server == nil {
		return nil, nil, fmt.Errorf("failed to start HTTP server: server not initialized")
	}

	current := s.currentConfig()
	useTLS := current != nil && current.TLS.Enable
	cert := ""
	key := ""
	if useTLS {
		cert = strings.TrimSpace(current.TLS.Cert)
		key = strings.TrimSpace(current.TLS.Key)
		if cert == "" || key == "" {
			return nil, nil, fmt.Errorf("failed to start HTTPS server: tls.cert or tls.key is empty")
		}
		if _, errCertificate := tls.LoadX509KeyPair(cert, key); errCertificate != nil {
			return nil, nil, fmt.Errorf("failed to start HTTPS server: load TLS certificate: %w", errCertificate)
		}
	}

	listener, errListen := net.Listen("tcp", s.server.Addr)
	if errListen != nil {
		return nil, nil, fmt.Errorf("failed to bind API server on %s: %w", s.server.Addr, errListen)
	}
	if s.sentinelInitErr != nil {
		_ = listener.Close()
		return nil, nil, s.sentinelInitErr
	}
	if s.sentinelSolver != nil {
		if err := s.sentinelSolver.Start(listener.Addr().String()); err != nil {
			_ = listener.Close()
			return nil, nil, err
		}
	}
	// Bind first: a failed listener must not start deleting retained files.
	s.configUpdateMu.Lock()
	if !s.sentinelOnly && s.logCleaner == nil {
		s.logCleaner = logging.NewServerLogCleaner(s.logDir)
		if s.logCleaner != nil {
			s.logCleaner.Apply(s.currentConfig())
		}
	}
	cleaner := s.logCleaner
	s.configUpdateMu.Unlock()
	serverErr := make(chan error, 1)
	go func() {
		var errServe error
		if useTLS {
			log.Debugf("Starting API server on %s with TLS", listener.Addr())
			errServe = s.server.ServeTLS(listener, cert, key)
		} else {
			log.Debugf("Starting API server on %s", listener.Addr())
			errServe = s.server.Serve(listener)
		}
		if errors.Is(errServe, http.ErrServerClosed) {
			errServe = nil
		}
		if errServe != nil {
			errServe = fmt.Errorf("API server stopped: %w", errServe)
		}
		cleaner.Stop()
		serverErr <- errServe
	}()
	return listener.Addr(), serverErr, nil
}

// Stop gracefully shuts down the API server without interrupting any
// active connections.
//
// Parameters:
//   - ctx: The context for graceful shutdown
//
// Returns:
//   - error: An error if the server fails to stop
func (s *Server) Stop(ctx context.Context) error {
	log.Debug("Stopping API server...")
	s.configUpdateMu.Lock()
	cleaner := s.logCleaner
	s.configUpdateMu.Unlock()
	cleaner.Stop()
	solverDone := make(chan error, 1)
	if s.sentinelSolver != nil {
		go func() { solverDone <- s.sentinelSolver.Stop(ctx) }()
	} else {
		solverDone <- nil
	}
	if s.codexLive != nil {
		s.codexLive.Close()
	}

	if s.keepAliveEnabled {
		select {
		case s.keepAliveStop <- struct{}{}:
		default:
		}
	}

	// Cancel management-owned work while the HTTP server drains active requests.
	managementDone := make(chan error, 1)
	if s.mgmt != nil {
		go func() {
			managementDone <- s.mgmt.Shutdown(ctx)
		}()
	} else {
		managementDone <- nil
	}
	errSolver := <-solverDone
	// Stateful solver RPCs need the shared listener until the drain completes.
	errShutdown := s.drainHTTP(ctx)
	errManagement := <-managementDone
	var shutdownErrors []error
	if errSolver != nil {
		shutdownErrors = append(shutdownErrors, fmt.Errorf("failed to shutdown solver: %w", errSolver))
	}
	if errShutdown != nil {
		shutdownErrors = append(shutdownErrors, fmt.Errorf("failed to shutdown HTTP server: %w", errShutdown))
	}
	if errManagement != nil {
		shutdownErrors = append(shutdownErrors, fmt.Errorf("failed to shutdown management tasks: %w", errManagement))
	}
	if len(shutdownErrors) > 0 {
		return errors.Join(shutdownErrors...)
	}

	log.Debug("API server stopped")
	return nil
}
