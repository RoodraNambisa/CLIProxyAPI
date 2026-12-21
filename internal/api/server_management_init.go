package api

import (
	"context"

	configaccess "github.com/router-for-me/CLIProxyAPI/v6/internal/access/config_access"
	managementHandlers "github.com/router-for-me/CLIProxyAPI/v6/internal/api/handlers/management"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelservice"
	log "github.com/sirupsen/logrus"
)

func (s *Server) initializeManagement(cfg *config.Config, optionState *serverOptionConfig) {
	authManager := s.handlers.AuthManager
	accessManager := s.accessManager
	configFilePath := s.configFilePath
	// Initialize management with an isolated snapshot so handler mutations do
	// not change the live service configuration before the runtime transaction.
	managementCfg, errManagementClone := config.Clone(cfg)
	if errManagementClone != nil {
		log.WithError(errManagementClone).Error("failed to isolate management configuration snapshot")
		managementCfg = cfg
	}
	if s.isolated != nil {
		s.mgmt = managementHandlers.NewIsolatedHandler(managementCfg, configFilePath, authManager, s.isolated.logs.Broker())
	} else {
		s.mgmt = managementHandlers.NewHandler(managementCfg, configFilePath, authManager)
	}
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
}
