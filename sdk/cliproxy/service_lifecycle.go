package cliproxy

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/api"
	xaiauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/xai"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	sdkusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	log "github.com/sirupsen/logrus"
)

func (s *Service) prepareAPIServer() error {
	if s.startupState == nil {
		s.startupState = api.NewStartupState()
	}
	if s.authManager == nil {
		s.authManager = newDefaultAuthManager()
	}

	// Management login must be available before the first ChatGPT Web
	// credential exists, including on a fresh installation.
	s.ensureChatGPTWebExecutor(false)

	// Snapshot the effective policy only after the host has applied its overrides.
	if errBeforeStart := s.applyBeforeStartConfig(); errBeforeStart != nil {
		return errBeforeStart
	}

	serverOpts := append([]api.ServerOption(nil), s.serverOptions...)
	serverOpts = append(serverOpts, api.WithAuthStatusHook(s.handleManagementAuthStatusChange))
	serverOpts = append(serverOpts, api.WithAuthDeleteHook(s.handleManagementAuthDelete))
	serverOpts = append(serverOpts, api.WithChatGPTWebDependencyReconcileHook(s.reconcileChatGPTWebDependencies))
	serverOpts = append(serverOpts, api.WithChatGPTWebDeadAuthDeleteCountProvider(s.chatGPTWebDeadAuthDeletedCount.Load))
	serverOpts = append(serverOpts, api.WithProxyPoolManager(s.proxyPoolManager))
	serverOpts = append(serverOpts, api.WithRuntimeConfigApply(s.ApplyRuntimeConfig))
	serverOpts = append(serverOpts, api.WithStartupState(s.startupState))
	serverOpts = append(serverOpts, api.WithUsageRestoreStatusProvider(s.usageRestoreRuntimeSnapshot))
	s.server = api.NewServer(s.cfg, s.coreManager, s.accessManager, s.configPath, serverOpts...)

	s.ensureWebsocketGateway()
	if s.server != nil && s.wsGateway != nil {
		s.server.AttachWebsocketRoute(s.wsGateway.Path(), s.wsGateway.Handler())
		s.server.SetWebsocketAuthChangeHandler(func(oldEnabled, newEnabled bool) {
			if oldEnabled == newEnabled {
				return
			}
			if !oldEnabled && newEnabled {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if errStop := s.wsGateway.Stop(ctx); errStop != nil {
					log.Warnf("failed to reset websocket connections after ws-auth change %t -> %t: %v", oldEnabled, newEnabled, errStop)
					return
				}
				log.Debugf("ws-auth enabled; existing websocket sessions terminated to enforce authentication")
				return
			}
			log.Debugf("ws-auth disabled; existing websocket sessions remain connected")
		})
	}

	s.configureModelRefreshCallback()
	return nil
}

func (s *Service) configureModelRefreshCallback() {
	registry.SetModelRefreshCallback(func(changedProviders []string) {
		if s == nil || s.coreManager == nil || len(changedProviders) == 0 {
			return
		}

		providerSet := make(map[string]bool, len(changedProviders))
		for _, p := range changedProviders {
			providerSet[strings.ToLower(strings.TrimSpace(p))] = true
		}

		auths := s.coreManager.AuthsForProviders(changedProviders...)
		refreshed := 0
		for _, item := range auths {
			if item == nil || item.ID == "" {
				continue
			}
			auth, ok := s.coreManager.GetByID(item.ID)
			if !ok || auth == nil || auth.Disabled {
				continue
			}
			provider := strings.ToLower(strings.TrimSpace(auth.Provider))
			if !providerSet[provider] {
				continue
			}
			if provider == "codex" {
				// Client effort updates share the ordinary Codex catalog callback.
				applied, err := s.refreshCatalogRegistration(context.Background(), auth, true)
				if err != nil {
					log.WithError(err).Warn("failed to refresh Codex catalog registration")
				} else if applied {
					refreshed++
				}
			} else if s.refreshModelRegistrationForAuth(auth) {
				refreshed++
			}
		}

		if refreshed > 0 {
			log.Infof("re-registered models for %d auth(s) due to model catalog changes: %v", refreshed, changedProviders)
		}
	})
}

func (s *Service) startAPIListener() error {
	if s.server == nil {
		return errors.New("cliproxy: API server unavailable")
	}
	finishListener := s.startupState.BeginStage("listener_start")
	_, serverErr, errStart := s.server.StartListening()
	if errStart != nil {
		finishListener(0, "listener_start_failed")
		s.startupState.AddIssue("listener_start", "listener_start_failed", "error")
		return errStart
	}
	s.serverErr = serverErr
	finishListener(1, "")
	s.startupState.SetPhase(api.StartupPhaseListenerReady)
	fmt.Printf("API server started successfully on: %s:%d\n", s.cfg.Host, s.cfg.Port)

	s.applyPprofConfig(s.cfg)
	if s.hooks.OnAfterStart != nil {
		s.hooks.OnAfterStart(s)
	}
	return nil
}

// Run starts the service and blocks until the context is cancelled or the server stops.
// It initializes all components including authentication, file watching, HTTP server,
// and starts processing requests. The method blocks until the context is cancelled.
//
// Parameters:
//   - ctx: The context for controlling the service lifecycle
//
// Returns:
//   - error: An error if the service fails to start or run
func (s *Service) Run(ctx context.Context) error {
	if s == nil {
		return fmt.Errorf("cliproxy: service is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.chatGPTWebImportModelsEnabled.Store(
		s.cfg != nil && s.cfg.ChatGPTWeb.Import.Resolved().ValidateModelsAfterUpload,
	)

	sdkusage.StartDefault(ctx)

	defer func() {
		if err := s.shutdownOnRunExit(s.runExitTimeout()); err != nil {
			log.Errorf("service shutdown returned error: %v", err)
		}
	}()

	if err := s.ensureAuthDir(); err != nil {
		return err
	}
	if errMigration := migrateLegacyAuthMaintenanceFiles(s.cfg.AuthDir); errMigration != nil {
		log.WithError(errMigration).Warn("legacy auth maintenance files require attention after migration")
	}

	prepared, errManaged := config.Clone(s.cfg)
	if errManaged != nil {
		return errManaged
	}
	changedManaged, errManaged := synthesizer.PrepareManagedCredentials(prepared)
	if errManaged != nil {
		return fmt.Errorf("prepare API credentials: %w", errManaged)
	}
	if changedManaged && s.configPath != "" {
		source, errRead := internalconfig.ReadConfigFile(s.configPath)
		if errRead != nil {
			return fmt.Errorf("read API credential configuration: %w", errRead)
		}
		if _, errSave := internalconfig.SaveManagedCredentialsFromSnapshot(s.configPath, prepared, source); errSave != nil {
			return fmt.Errorf("persist API credential identities: %w", errSave)
		}
	}
	s.cfg = prepared
	s.applyRetryConfig(s.cfg)
	if errQuarantine := watcher.LoadAuthDeleteQuarantine(s.configPath, s.cfg.AuthDir); errQuarantine != nil {
		return fmt.Errorf("cliproxy: load auth deletion quarantine: %w", errQuarantine)
	}
	if errPrepare := s.prepareAPIServer(); errPrepare != nil {
		return errPrepare
	}
	if errStart := s.startAPIListener(); errStart != nil {
		return errStart
	}
	defer func() {
		if !s.startupState.Ready() {
			s.startupState.MarkFailed()
		}
	}()

	s.startupState.SetPhase(api.StartupPhaseAuthLoading)
	finishAuthLoad := s.startupState.BeginReportedStage("auth_store_load")
	authLoadErrorCode := ""
	authLoadReport := coreauth.StoreLoadReport{}
	var authLoadErr error
	if s.coreManager != nil {
		authLoadReport, authLoadErr = s.coreManager.LoadWithReport(ctx)
		if authLoadErr != nil {
			log.Warnf("failed to load auth store: %v", authLoadErr)
			authLoadErrorCode = "auth_store_load_failed"
		}
	}
	authCount := int64(0)
	if s.coreManager != nil {
		authCount = int64(s.coreManager.Count())
	}
	finishAuthLoad(authCount, authLoadReport.Skipped, authLoadErrorCode)
	if authLoadErr != nil {
		if authCount == 0 {
			s.startupState.AddIssue("auth_store_load", authLoadErrorCode, "error")
			return s.waitForFailedStartup(ctx, fmt.Errorf("cliproxy: load auth store: %w", authLoadErr))
		}
		s.startupState.AddIssue("auth_store_load", authLoadErrorCode, "warning")
	}
	if authLoadReport.Skipped > 0 {
		s.startupState.AddIssue("auth_store_load", "auth_records_skipped", "warning")
	}

	s.startupState.SetPhase(api.StartupPhaseRoutingBootstrap)
	finishDependencies := s.startupState.BeginStage("credential_dependency_reconcile")
	_, errDependencies := s.reconcileChatGPTWebDependencies(ctx, "startup")
	dependencyErrorCode := ""
	if errDependencies != nil {
		dependencyErrorCode = "credential_dependency_reconcile_failed"
		s.startupState.AddIssue("credential_dependency_reconcile", dependencyErrorCode, "warning")
	}
	finishDependencies(authCount, dependencyErrorCode)

	finishTokenLoad := s.startupState.BeginStage("token_provider_load")
	tokenResult, err := s.tokenProvider.Load(ctx, s.cfg)
	if err != nil && !errors.Is(err, context.Canceled) {
		finishTokenLoad(0, "token_provider_load_failed")
		s.startupState.AddIssue("token_provider_load", "token_provider_load_failed", "error")
		return s.waitForFailedStartup(ctx, err)
	}
	if tokenResult == nil {
		tokenResult = &TokenClientResult{}
	}
	_ = tokenResult
	finishTokenLoad(1, "")

	finishAPIKeyLoad := s.startupState.BeginStage("api_key_provider_load")
	apiKeyResult, err := s.apiKeyProvider.Load(ctx, s.cfg)
	if err != nil && !errors.Is(err, context.Canceled) {
		finishAPIKeyLoad(0, "api_key_provider_load_failed")
		s.startupState.AddIssue("api_key_provider_load", "api_key_provider_load_failed", "error")
		return s.waitForFailedStartup(ctx, err)
	}
	if apiKeyResult == nil {
		apiKeyResult = &APIKeyClientResult{}
	}
	_ = apiKeyResult
	finishAPIKeyLoad(1, "")
	// legacy clients removed; no caches to refresh

	finishRouting := s.startupState.BeginStage("routing_bootstrap")
	s.startModelSyncLoop(ctx)
	s.restoreChatGPTWebImportModelIntents(ctx)
	finishMaintenanceBootstrap := s.startupState.BeginStage("credential_maintenance_bootstrap")
	maintenanceProcessed := s.installAuthMaintenanceHook(ctx)
	finishMaintenanceBootstrap(maintenanceProcessed, "")
	if cfg, _ := s.snapshotAuthMaintenanceConfig(); cfg.Enable {
		s.warnAuthMaintenanceConfig(cfg)
	}

	var watcherWrapper *WatcherWrapper
	applyReloadedConfig := func(newCfg *config.Config) (config.RuntimeApplyResult, error) {
		if newCfg == nil {
			s.cfgMu.RLock()
			newCfg = s.cfg
			s.cfgMu.RUnlock()
		}
		if newCfg == nil {
			return config.RuntimeApplyResult{}, errors.New("reloaded configuration is unavailable")
		}
		result, errApply := s.ApplyRuntimeConfig(ctx, newCfg)
		if errApply != nil {
			return result, errApply
		}
		if result.RestartRequired {
			log.WithField("fields", result.RestartFields).Warn("configuration saved with startup-only changes; restart required")
		}
		return result, nil
	}
	reloadCallback := func(newCfg *config.Config) {
		if _, errApply := applyReloadedConfig(newCfg); errApply != nil {
			log.WithError(errApply).Error("failed to apply reloaded runtime configuration; previous runtime retained")
		}
	}

	finishWatcherSync := s.startupState.BeginStage("watcher_initial_sync")
	watcherWrapper, err = s.watcherFactory(s.configPath, s.cfg.AuthDir, reloadCallback)
	if err != nil {
		finishWatcherSync(0, "watcher_create_failed")
		finishRouting(authCount, "watcher_create_failed")
		s.startupState.AddIssue("watcher_initial_sync", "watcher_create_failed", "error")
		return s.waitForFailedStartup(ctx, fmt.Errorf("cliproxy: failed to create watcher: %w", err))
	}
	s.watcher = watcherWrapper
	watcherWrapper.SetConfigApply(func(newCfg *config.Config) (*config.Config, error) {
		if _, errApply := applyReloadedConfig(newCfg); errApply != nil {
			return nil, errApply
		}
		return config.Clone(s.currentConfig())
	})
	s.ensureAuthUpdateQueue(ctx)
	if s.authUpdates != nil {
		watcherWrapper.SetAuthUpdateObserver(s.observeAuthUpdateQueued)
		watcherWrapper.SetAuthUpdateQueue(s.authUpdates)
	}
	watcherWrapper.SetConfig(s.cfg)
	if s.coreManager != nil {
		watcherWrapper.SeedCurrentFileAuths(s.coreManager.List())
	}

	watcherCtx, watcherCancel := context.WithCancel(context.Background())
	s.watcherCancel = watcherCancel
	if err = watcherWrapper.Start(watcherCtx); err != nil {
		finishWatcherSync(0, "watcher_start_failed")
		finishRouting(authCount, "watcher_start_failed")
		s.startupState.AddIssue("watcher_initial_sync", "watcher_start_failed", "error")
		return s.waitForFailedStartup(ctx, fmt.Errorf("cliproxy: failed to start watcher: %w", err))
	}
	if err = watcherWrapper.WaitForAuthUpdates(ctx); err != nil {
		finishWatcherSync(0, "watcher_initial_sync_failed")
		finishRouting(authCount, "watcher_initial_sync_failed")
		s.startupState.AddIssue("watcher_initial_sync", "watcher_initial_sync_failed", "error")
		return s.waitForFailedStartup(ctx, fmt.Errorf("cliproxy: wait for initial auth updates: %w", err))
	}
	if s.coreManager != nil {
		if errOrder := s.coreManager.InitializeFillOrder(); errOrder != nil {
			finishWatcherSync(authCount, "fill_order_failed")
			finishRouting(authCount, "fill_order_failed")
			s.startupState.AddIssue("fill_order", "fill_order_failed", "error")
			return s.waitForFailedStartup(ctx, fmt.Errorf("initialize fill order: %w", errOrder))
		}
	}

	finishWatcherSync(authCount, "")
	if s.server != nil {
		if errReconcileOperations := s.server.ReconcileChatGPTWebManualReloginOperations(); errReconcileOperations != nil {
			log.WithError(errReconcileOperations).Warn("failed to reconcile interrupted manual ChatGPT Web re-login operations")
			s.startupState.AddIssue("manual_relogin_operations", "manual_relogin_operation_reconcile_failed", "warning")
		}
	}
	log.Info("file watcher started for config and auth directory changes")
	// Start proxy health checks only after file-backed auths are visible, so
	// restored bindings are not pruned as stale.
	if s.proxyPoolManager != nil {
		s.proxyPoolManager.Start(ctx)
	}
	s.startAuthMaintenance(context.Background())

	// Prefer core auth manager auto refresh if available.
	if s.coreManager != nil {
		interval := 15 * time.Minute
		s.coreManager.StartAutoRefresh(context.Background(), interval)
		log.Infof("core auth auto-refresh started (interval=%s)", interval)
	}
	finishRouting(authCount, "")
	s.startCopilotCatalogRefresh(ctx)
	s.startXAIVersionUpdater(ctx)
	s.startCodexState(ctx)
	s.startupState.MarkReady()
	s.startUsageWorkers()

	select {
	case <-ctx.Done():
		log.Debug("service context cancelled, shutting down...")
		return ctx.Err()
	case err = <-s.serverErr:
		return err
	}
}

func (s *Service) waitForFailedStartup(ctx context.Context, startupErr error) error {
	if s != nil && s.startupState != nil {
		s.startupState.MarkFailed()
	}
	log.WithError(startupErr).Error("service startup failed; management diagnostics remain available")
	select {
	case <-ctx.Done():
		return errors.Join(startupErr, ctx.Err())
	case errServer := <-s.serverErr:
		if errServer == nil {
			return startupErr
		}
		return errors.Join(startupErr, errServer)
	}
}

func (s *Service) runExitTimeout() time.Duration {
	// Keep the existing cleanup budget after an explicitly extended HTTP drain.
	if cfg := s.currentConfig(); cfg != nil && cfg.ShutdownTimeoutSeconds > 0 {
		return cfg.HTTPShutdownTimeout() + 30*time.Second
	}
	return 30 * time.Second
}

func (s *Service) shutdownOnRunExit(timeout time.Duration) error {
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), timeout)
	defer shutdownCancel()
	return s.Shutdown(shutdownCtx)
}

func (s *Service) applyBeforeStartConfig() error {
	if s.hooks.OnBeforeStart != nil {
		s.hooks.OnBeforeStart(s.cfg)
	}
	if errMemory := validateUsageMemoryConfig(s.cfg); errMemory != nil {
		return errMemory
	}
	if errPolicy := s.cfg.ValidateLogPolicy(); errPolicy != nil {
		return errPolicy
	}
	s.ensureChatGPTWebExecutor(true)
	if s.proxyPoolManager != nil {
		if errProxyConfig := s.proxyPoolManager.UpdateConfig(s.cfg); errProxyConfig != nil {
			return fmt.Errorf("cliproxy: apply proxy configuration after before-start hook: %w", errProxyConfig)
		}
	}
	s.usageStatisticsStore().SetMemoryRetention(s.cfg.UsageMemoryLimits())
	return nil
}

// Shutdown gracefully stops background workers and the HTTP server.
// It ensures all resources are properly cleaned up and connections are closed.
// The shutdown is idempotent and can be called multiple times safely.
//
// Parameters:
//   - ctx: The context for controlling the shutdown timeout
//
// Returns:
//   - error: An error if shutdown fails
func (s *Service) Shutdown(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.shutdownOnce.Do(func() {
		// Seal new reloads before a canceled caller can return.
		s.runtimeConfigClosed.Store(true)
		s.shutdownDone = make(chan struct{})
		go s.runShutdown()
	})
	// A plugin can initiate shutdown, but the shared drain must wait for
	// that plugin to return before it can complete.
	if sdkusage.DefaultManager().InPluginCallback() {
		select {
		case <-s.shutdownDone:
			return s.shutdownErr
		default:
			return sdkusage.ErrPluginWouldBlock
		}
	}
	select {
	case <-s.shutdownDone:
	case <-ctx.Done():
		select {
		case <-s.shutdownDone:
		default:
			return ctx.Err()
		}
	}
	return s.shutdownErr
}

func (s *Service) runShutdown() {
	defer close(s.shutdownDone)
	s.stopRuntimeConfig()
	var shutdownErr error
	s.cfgMu.Lock()
	s.codexStateStopped = true
	catalogs := s.copilotCatalogs
	s.copilotCatalogs = nil
	stopVersion := s.xaiVersionCancel
	s.xaiVersionCancel = nil
	stopState := s.codexStateCancel
	s.codexStateCancel = nil
	s.cfgMu.Unlock()
	if catalogs != nil {
		catalogs.cancel()
		<-catalogs.done
	}
	if stopVersion != nil {
		stopVersion()
	}
	s.xaiVersionWG.Wait()
	if stopState != nil {
		stopState()
	}
	s.codexStateWG.Wait()

	if s.watcherCancel != nil {
		s.watcherCancel()
	}
	if s.coreManager != nil {
		s.coreManager.TrafficController().Close()
	}
	if s.server != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), s.runExitTimeout())
		errStop := s.server.Stop(shutdownCtx)
		cancel()
		if errStop != nil {
			log.Errorf("error stopping API server: %v", errStop)
			shutdownErr = errors.Join(shutdownErr, errStop)
		}
	}
	if s.coreManager != nil {
		s.coreManager.StopAutoRefresh()
		s.coreManager.BeginCloseExecutors()
	}
	if s.proxyPoolManager != nil {
		s.proxyPoolManager.Stop()
	}
	if s.watcher != nil {
		if errStop := s.watcher.Stop(); errStop != nil {
			log.Errorf("failed to stop file watcher: %v", errStop)
			shutdownErr = errors.Join(shutdownErr, errStop)
		}
	}
	if s.wsGateway != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		errStop := s.wsGateway.Stop(shutdownCtx)
		cancel()
		if errStop != nil {
			log.Errorf("failed to stop websocket gateway: %v", errStop)
			shutdownErr = errors.Join(shutdownErr, errStop)
		}
	}
	authQueueShutdownCtx, cancelAuthQueueShutdown := context.WithTimeout(context.Background(), 30*time.Second)
	errStopAuthQueue := s.stopAuthUpdateQueue(authQueueShutdownCtx)
	cancelAuthQueueShutdown()
	if errStopAuthQueue != nil {
		log.WithError(errStopAuthQueue).Error("failed to stop authentication update queue")
		shutdownErr = errors.Join(shutdownErr, errStopAuthQueue)
	} else if s.authQueueStoppedObserved != nil {
		s.authQueueStoppedObserved()
	}
	s.stopModelSyncLoop()
	s.stopAuthMaintenance()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	errShutdownPprof := s.shutdownPprof(shutdownCtx)
	cancel()
	if errShutdownPprof != nil {
		log.Errorf("failed to stop pprof server: %v", errShutdownPprof)
		shutdownErr = errors.Join(shutdownErr, errShutdownPprof)
	}
	if s.coreManager != nil {
		if errOrder := s.coreManager.CloseFillOrder(); errOrder != nil {
			shutdownErr = errors.Join(shutdownErr, errOrder)
		}
		errClose := s.coreManager.CloseExecutors()
		if errClose != nil {
			log.Errorf("failed to close provider executors: %v", errClose)
			shutdownErr = errors.Join(shutdownErr, errClose)
		}
	}

	if errUsage := s.shutdownUsage(sdkusage.DefaultManager()); errUsage != nil {
		log.WithError(errUsage).Error("failed to finalize usage statistics during shutdown")
		shutdownErr = errors.Join(shutdownErr, errUsage)
	}
	executorhelps.CloseAllProxyTransportCaches()
	s.shutdownErr = shutdownErr
}

func (s *Service) ensureAuthDir() error {
	info, err := os.Stat(s.cfg.AuthDir)
	if err != nil {
		if os.IsNotExist(err) {
			if mkErr := os.MkdirAll(s.cfg.AuthDir, 0o755); mkErr != nil {
				return fmt.Errorf("cliproxy: failed to create auth directory %s: %w", s.cfg.AuthDir, mkErr)
			}
			log.Infof("created missing auth directory: %s", s.cfg.AuthDir)
			return nil
		}
		return fmt.Errorf("cliproxy: error checking auth directory %s: %w", s.cfg.AuthDir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("cliproxy: auth path exists but is not a directory: %s", s.cfg.AuthDir)
	}
	return nil
}

func (s *Service) startXAIVersionUpdater(ctx context.Context) {
	s.cfgMu.Lock()
	if s.codexStateStopped || s.xaiVersionCancel != nil {
		s.cfgMu.Unlock()
		return
	}
	versionCtx, cancel := context.WithCancel(ctx)
	s.xaiVersionCancel = cancel
	s.xaiVersionWG.Add(1)
	s.cfgMu.Unlock()
	go func() {
		defer s.xaiVersionWG.Done()
		xaiauth.RunClientVersionUpdater(versionCtx, func() string {
			s.cfgMu.RLock()
			defer s.cfgMu.RUnlock()
			if s.cfg == nil {
				return ""
			}
			return s.cfg.ProxyURL
		})
	}()
}
