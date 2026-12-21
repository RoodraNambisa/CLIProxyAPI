package cliproxy

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/api"
	xaiauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/xai"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	sdkusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	log "github.com/sirupsen/logrus"
)

func (s *Service) prepareAPIServer() error {
	if s.startupState == nil {
		s.startupState = api.NewStartupState()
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
	if s.isolated {
		dir, err := filepath.Abs(filepath.Join(filepath.Dir(s.configPath), ".cli-proxy-api", "logs", filepath.Base(s.configPath)))
		if err != nil {
			return fmt.Errorf("resolve log directory: %w", err)
		}
		logs, err := logging.NewServiceLogs(dir, s.cfg)
		if err != nil {
			return fmt.Errorf("prepare service logs: %w", err)
		}
		serverOpts = append(serverOpts, api.WithIsolatedRuntime(logs, s.usageRuntime))
	} else if s.usageRuntime != nil {
		serverOpts = append(serverOpts, api.WithUsageRuntime(s.usageRuntime))
	}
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
	if s == nil || s.coreManager == nil {
		return
	}
	s.cfgMu.Lock()
	if s.runtimeConfigClosed.Load() || s.modelRefresh != nil {
		s.cfgMu.Unlock()
		return
	}
	sub := registry.NewModelRefreshSubscription(s.refreshChangedProviders)
	s.modelRefresh = sub
	s.cfgMu.Unlock()
	sub.Start()
}

func (s *Service) stopModelRefresh() {
	s.cfgMu.Lock()
	sub := s.modelRefresh
	s.modelRefresh = nil
	s.cfgMu.Unlock()
	sub.Stop()
}

func (s *Service) refreshChangedProviders(ctx context.Context, changedProviders []string) {
	// Apply against one committed configuration. Do not interleave a refresh
	// with a routing-policy reload or its rollback.
	s.runtimeConfigApplyMu.Lock()
	defer s.runtimeConfigApplyMu.Unlock()
	if ctx.Err() != nil || s.runtimeConfigClosed.Load() || len(changedProviders) == 0 {
		return
	}

	providerSet := make(map[string]bool, len(changedProviders))
	for _, p := range changedProviders {
		providerSet[strings.ToLower(strings.TrimSpace(p))] = true
	}

	auths := s.coreManager.AuthsForProviders(changedProviders...)
	refreshed := 0
	for _, item := range auths {
		if ctx.Err() != nil {
			return
		}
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
			applied, err := s.refreshCatalogRegistration(ctx, auth, true)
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
	s.usageRuntime.Start(ctx)

	defer func() {
		if err := s.shutdownOnRunExit(s.runExitTimeout()); err != nil {
			log.Errorf("service shutdown returned error: %v", err)
		}
	}()

	if err := s.prepareStartupCredentials(); err != nil {
		return err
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

	// Keep management diagnostics responsive if any startup stage fails.
	authCount, err := s.loadStartupAuth(ctx)
	if err != nil {
		return s.waitForFailedStartup(ctx, err)
	}
	if errProviders := s.loadStartupProviders(ctx, authCount); errProviders != nil {
		return s.waitForFailedStartup(ctx, errProviders)
	}
	if errRouting := s.bootstrapRouting(ctx, authCount); errRouting != nil {
		return s.waitForFailedStartup(ctx, errRouting)
	}
	s.startCopilotCatalogRefresh(ctx)
	s.startXAIVersionUpdater(ctx)
	s.startCodexState(ctx)
	s.startupState.MarkReady()
	s.startUsageWorkers()

	select {
	case <-ctx.Done():
		log.Debug("service context cancelled, shutting down...")
		return ctx.Err()
	case errServer := <-s.serverErr:
		return errServer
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
	if err := s.cfg.ValidateRuntimeUpdate(); err != nil {
		return err
	}
	s.ensureChatGPTWebExecutor(true)
	if s.proxyPoolManager != nil {
		if errProxyConfig := s.proxyPoolManager.UpdateConfig(s.cfg); errProxyConfig != nil {
			return fmt.Errorf("cliproxy: apply proxy configuration after before-start hook: %w", errProxyConfig)
		}
	}
	if s.coreManager != nil {
		if s.initialSelector != nil {
			if next := routingSelectorSettingsForConfig(s.cfg); next != *s.initialSelector {
				s.coreManager.ApplyServiceConfig(s.cfg, next.build())
			}
			s.initialSelector = nil
		}
		if s.hooks.OnBeforeStart != nil {
			s.coreManager.SetOAuthModelAlias(s.cfg.OAuthModelAlias)
		}
	}
	s.chatGPTWebImportModelsEnabled.Store(s.cfg.ChatGPTWeb.Import.Resolved().ValidateModelsAfterUpload)
	if s.usageRuntime != nil {
		s.usageRuntime.SetEnabled(s.cfg.UsageStatisticsEnabled)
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
	if s.usageRuntime.Dispatcher().InPluginCallback() {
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
	s.modelSync.stop()
	s.maintenance.stop()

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

	if errUsage := s.shutdownUsage(s.usageRuntime.Drain); errUsage != nil {
		log.WithError(errUsage).Error("failed to finalize usage statistics during shutdown")
		shutdownErr = errors.Join(shutdownErr, errUsage)
	}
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
