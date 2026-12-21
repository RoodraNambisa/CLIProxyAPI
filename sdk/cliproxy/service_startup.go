package cliproxy

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/api"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	log "github.com/sirupsen/logrus"
)

// Do not open the listener until credential identities and the deletion
// quarantine are ready. Failures here cannot be exposed through diagnostics.
func (s *Service) prepareStartupCredentials() error {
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
	s.cfgMu.Lock()
	s.cfg = prepared
	s.cfgMu.Unlock()
	if s.coreManager != nil {
		s.coreManager.ApplyServiceConfig(s.cfg, nil)
	}
	if errQuarantine := watcher.LoadAuthDeleteQuarantine(s.configPath, s.cfg.AuthDir); errQuarantine != nil {
		return fmt.Errorf("cliproxy: load auth deletion quarantine: %w", errQuarantine)
	}
	return nil
}

func (s *Service) loadStartupAuth(ctx context.Context) (int64, error) {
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
			return 0, fmt.Errorf("cliproxy: load auth store: %w", authLoadErr)
		}
		s.startupState.AddIssue("auth_store_load", authLoadErrorCode, "warning")
	}
	if authLoadReport.Skipped > 0 {
		s.startupState.AddIssue("auth_store_load", "auth_records_skipped", "warning")
	}
	return authCount, nil
}

// Built-in loaders read their input synchronously. A host-supplied
// provider can retain its argument and must receive an independent copy.
func startupProviderConfig(cfg *config.Config, loader any) (*config.Config, error) {
	switch loader.(type) {
	case *fileTokenClientProvider, *apiKeyClientProvider:
		return cfg, nil
	default:
		return config.Clone(cfg)
	}
}

func (s *Service) loadStartupProviders(ctx context.Context, authCount int64) error {
	s.startupState.SetPhase(api.StartupPhaseRoutingBootstrap)
	finishDependencies := s.startupState.BeginStage("credential_dependency_reconcile")
	_, errDependencies := s.reconcileChatGPTWebDependencies(ctx, "startup")
	dependencyErrorCode := ""
	if errDependencies != nil {
		dependencyErrorCode = "credential_dependency_reconcile_failed"
		s.startupState.AddIssue("credential_dependency_reconcile", dependencyErrorCode, "warning")
	}
	finishDependencies(authCount, dependencyErrorCode)

	// Provider results are legacy summary data. Startup records one load
	// operation per provider, independent of the number of credentials.
	finishTokenLoad := s.startupState.BeginStage("token_provider_load")
	source := s.currentConfig()
	tokenConfig, err := startupProviderConfig(source, s.tokenProvider)
	if err != nil {
		finishTokenLoad(0, "token_provider_config_failed")
		return err
	}
	if _, err := s.tokenProvider.Load(ctx, tokenConfig); err != nil && !errors.Is(err, context.Canceled) {
		finishTokenLoad(0, "token_provider_load_failed")
		s.startupState.AddIssue("token_provider_load", "token_provider_load_failed", "error")
		return err
	}
	finishTokenLoad(1, "")
	if err := ctx.Err(); err != nil {
		return err
	}
	finishAPIKeyLoad := s.startupState.BeginStage("api_key_provider_load")
	apiConfig, err := startupProviderConfig(source, s.apiKeyProvider)
	if err != nil {
		finishAPIKeyLoad(0, "api_key_provider_config_failed")
		return err
	}
	if _, err := s.apiKeyProvider.Load(ctx, apiConfig); err != nil && !errors.Is(err, context.Canceled) {
		finishAPIKeyLoad(0, "api_key_provider_load_failed")
		s.startupState.AddIssue("api_key_provider_load", "api_key_provider_load_failed", "error")
		return err
	}
	finishAPIKeyLoad(1, "")
	return nil
}

func (s *Service) bootstrapRouting(ctx context.Context, authCount int64) error {
	finishRouting := s.startupState.BeginStage("routing_bootstrap")
	s.startModelSyncLoop(ctx)
	s.restoreChatGPTWebImportModelIntents(ctx)
	finishMaintenanceBootstrap := s.startupState.BeginStage("credential_maintenance_bootstrap")
	maintenanceProcessed := s.installAuthMaintenanceHook(ctx)
	finishMaintenanceBootstrap(maintenanceProcessed, "")
	if cfg, _ := s.snapshotAuthMaintenanceConfig(); cfg.Enable {
		s.warnAuthMaintenanceConfig(cfg)
	}

	code, err := s.syncStartupWatcher(ctx, authCount)
	if err != nil {
		finishRouting(authCount, code)
		return err
	}
	if err := ctx.Err(); err != nil {
		finishRouting(authCount, "startup_canceled")
		return err
	}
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
	s.startAuthMaintenance(ctx)

	// Prefer core auth manager auto refresh if available.
	if s.coreManager != nil {
		interval := 15 * time.Minute
		s.coreManager.StartAutoRefresh(ctx, interval)
		log.Infof("core auth auto-refresh started (interval=%s)", interval)
	}
	finishRouting(authCount, "")
	return nil
}

// The watcher must be subscribed before the first batch can be acknowledged.
// Keep ownership on the service so shutdown can drain it even after a failure.
func (s *Service) syncStartupWatcher(ctx context.Context, authCount int64) (string, error) {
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
	fail := func(code string, err error) (string, error) {
		finishWatcherSync(0, code)
		s.startupState.AddIssue("watcher_initial_sync", code, "error")
		return code, err
	}
	watcherWrapper, err := s.newWatcher(reloadCallback)
	if err != nil {
		return fail("watcher_create_failed", fmt.Errorf("cliproxy: failed to create watcher: %w", err))
	}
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
	s.runtimeConfigApplyMu.Lock()
	s.cfgMu.Lock()
	s.watcher = watcherWrapper
	s.cfgMu.Unlock()
	watcherWrapper.SetConfig(s.currentConfig())
	s.runtimeConfigApplyMu.Unlock()
	if s.coreManager != nil {
		watcherWrapper.SeedCurrentFileAuths(s.coreManager.List())
	}

	watcherCtx, watcherCancel := context.WithCancel(ctx)
	s.watcherCancel = watcherCancel
	if errStart := watcherWrapper.Start(watcherCtx); errStart != nil {
		return fail("watcher_start_failed", fmt.Errorf("cliproxy: failed to start watcher: %w", errStart))
	}
	if errSync := watcherWrapper.WaitForAuthUpdates(ctx); errSync != nil {
		return fail("watcher_initial_sync_failed", fmt.Errorf("cliproxy: wait for initial auth updates: %w", errSync))
	}
	if s.coreManager != nil {
		if errOrder := s.coreManager.InitializeFillOrder(); errOrder != nil {
			finishWatcherSync(authCount, "fill_order_failed")
			s.startupState.AddIssue("fill_order", "fill_order_failed", "error")
			return "fill_order_failed", fmt.Errorf("initialize fill order: %w", errOrder)
		}
	}
	finishWatcherSync(authCount, "")
	return "", nil
}
