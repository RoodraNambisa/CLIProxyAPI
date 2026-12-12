package api

import (
	"errors"
	"fmt"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/access"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/cache"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/managementasset"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
	"gopkg.in/yaml.v3"
)

func (s *Server) applyAccessConfig(oldCfg, newCfg *config.Config) error {
	if s == nil || s.accessManager == nil || newCfg == nil {
		return nil
	}
	if _, errApply := access.ApplyAccessProviders(s.accessManager, oldCfg, newCfg); errApply != nil {
		return errApply
	}
	return nil
}

// UpdateClients updates the server's client list and configuration.
// This method is called when the configuration or authentication tokens change.
//
// Parameters:
//   - clients: The new slice of AI service clients
//   - cfg: The new application configuration
func (s *Server) UpdateClients(cfg *config.Config) error {
	if s == nil {
		return errors.New("runtime configuration is unavailable")
	}
	if s.sentinelOnly {
		return s.updateSentinelOnlyClients(cfg)
	}
	s.configUpdateMu.Lock()
	defer s.configUpdateMu.Unlock()
	return s.updateClients(cfg, true)
}

func (s *Server) updateClients(cfg *config.Config, rollbackOnError bool) error {
	if s == nil || cfg == nil {
		return errors.New("runtime configuration is unavailable")
	}
	runtimeCfg, errClone := config.Clone(cfg)
	if errClone != nil {
		return errClone
	}
	if errSolverPath := runtimeCfg.ValidateSentinelSolver(); errSolverPath != nil {
		return errSolverPath
	}
	if errNetwork := runtimeCfg.ValidateNetwork(); errNetwork != nil {
		return errNetwork
	}
	if errWeight := runtimeCfg.ValidateCredentialWeights(); errWeight != nil {
		return errWeight
	}
	if errRetry := runtimeCfg.ValidateCredentialRequestRetries(); errRetry != nil {
		return errRetry
	}
	if errRules := runtimeCfg.ValidateRequestScopedErrorRules(); errRules != nil {
		return errRules
	}
	if errAdmission := runtimeCfg.ValidateAdmission(); errAdmission != nil {
		return errAdmission
	}
	if _, errTimeout := runtimeCfg.Codex.StreamBootstrapDuration(); errTimeout != nil {
		return errTimeout
	}
	if errTiers := runtimeCfg.ValidateCodexServiceTiers(); errTiers != nil {
		return errTiers
	}
	if errQuota := runtimeCfg.ValidateCodexQuotaAutoDisable(); errQuota != nil {
		return errQuota
	}
	if errState := runtimeCfg.ValidateCodexStateOverride(); errState != nil {
		return errState
	}
	if errRewrite := runtimeCfg.ValidateResponseModelRewrite(); errRewrite != nil {
		return errRewrite
	}
	if errModels := runtimeCfg.ValidateModelContextLengths(); errModels != nil {
		return errModels
	}
	if errThinking := runtimeCfg.ValidateModelThinking(); errThinking != nil {
		return errThinking
	}
	if errModalities := runtimeCfg.ValidateModelInputModalities(); errModalities != nil {
		return errModalities
	}
	// Reconstruct old config from YAML snapshot to avoid reference sharing issues
	var oldCfg *config.Config
	if len(s.oldConfigYaml) > 0 {
		_ = yaml.Unmarshal(s.oldConfigYaml, &oldCfg)
	}
	// The management access path determines Gin route registration and cannot
	// be replaced safely after the server starts. Service-owned updates already
	// preserve it; keep the same guarantee for direct embedded callers.
	if oldCfg != nil {
		runtimeCfg.RemoteManagement.AccessPath = oldCfg.RemoteManagement.AccessPath
	}
	// Record the attempted state before applying side effects. If a later step
	// fails, the rollback pass must compare the previous configuration against
	// the attempted one rather than against the last successful snapshot.
	nextConfigYAML, errMarshal := yaml.Marshal(runtimeCfg)
	if errMarshal != nil {
		return fmt.Errorf("snapshot API server runtime configuration: %w", errMarshal)
	}
	s.oldConfigYaml = nextConfigYAML
	rollback := func(errApply error) error {
		if !rollbackOnError || oldCfg == nil {
			return errApply
		}
		if errRollback := s.updateClients(oldCfg, false); errRollback != nil {
			return errors.Join(errApply, fmt.Errorf("rollback API server runtime configuration: %w", errRollback))
		}
		return errApply
	}

	// Update request logger enabled state if it has changed
	previousRequestLog := false
	if oldCfg != nil {
		previousRequestLog = oldCfg.RequestLog
	}
	if s.requestLogger != nil && (oldCfg == nil || previousRequestLog != runtimeCfg.RequestLog) {
		if s.loggerToggle != nil {
			s.loggerToggle(runtimeCfg.RequestLog)
		} else if toggler, ok := s.requestLogger.(interface{ SetEnabled(bool) }); ok {
			toggler.SetEnabled(runtimeCfg.RequestLog)
		}
	}

	if oldCfg == nil || oldCfg.LoggingToFile != runtimeCfg.LoggingToFile ||
		oldCfg.LogsMaxTotalSizeMB != runtimeCfg.LogsMaxTotalSizeMB ||
		oldCfg.LogsRetentionDays != runtimeCfg.LogsRetentionDays {
		if errLogOutput := logging.ConfigureLogOutput(runtimeCfg); errLogOutput != nil {
			return rollback(errLogOutput)
		}
	} else if oldCfg.RemoteManagement.LiveLogs.Enabled != runtimeCfg.RemoteManagement.LiveLogs.Enabled ||
		oldCfg.RemoteManagement.Diagnostics.ResolvedDetailLevel() != runtimeCfg.RemoteManagement.Diagnostics.ResolvedDetailLevel() {
		logging.ConfigureManagementDiagnostics(
			runtimeCfg.RemoteManagement.LiveLogs.Enabled,
			runtimeCfg.RemoteManagement.Diagnostics.ResolvedDetailLevel(),
		)
	}

	if oldCfg == nil || oldCfg.UsageStatisticsEnabled != runtimeCfg.UsageStatisticsEnabled {
		usage.SetStatisticsEnabled(runtimeCfg.UsageStatisticsEnabled)
	}

	if s.requestLogger != nil && (oldCfg == nil || oldCfg.ErrorLogsMaxFiles != runtimeCfg.ErrorLogsMaxFiles) {
		if setter, ok := s.requestLogger.(interface{ SetErrorLogsMaxFiles(int) }); ok {
			setter.SetErrorLogsMaxFiles(runtimeCfg.ErrorLogsMaxFiles)
		}
	}

	if oldCfg == nil || oldCfg.DisableCooling != runtimeCfg.DisableCooling {
		auth.SetQuotaCooldownDisabled(runtimeCfg.DisableCooling)
	}

	applySignatureCacheConfig(oldCfg, runtimeCfg)

	if s.handlers != nil && s.handlers.AuthManager != nil {
		s.handlers.AuthManager.SetRetryConfig(runtimeCfg.RequestRetry, time.Duration(runtimeCfg.MaxRetryInterval)*time.Second, runtimeCfg.MaxRetryCredentials)
		s.handlers.AuthManager.SetConfig(runtimeCfg)
	}

	// Update log level dynamically when debug flag changes
	if oldCfg == nil || oldCfg.Debug != runtimeCfg.Debug {
		util.SetLogLevel(runtimeCfg)
	}

	s.setCurrentConfig(runtimeCfg)
	if s.sentinelSolver != nil {
		if err := s.sentinelSolver.UpdateConfig(runtimeCfg.SentinelSolver); err != nil {
			return rollback(err)
		}
	}

	if errAccess := s.applyAccessConfig(oldCfg, runtimeCfg); errAccess != nil {
		return rollback(fmt.Errorf("update access providers: %w", errAccess))
	}
	s.wsAuthEnabled.Store(runtimeCfg.WebsocketAuth)
	if oldCfg != nil && s.wsAuthChanged != nil && oldCfg.WebsocketAuth != runtimeCfg.WebsocketAuth {
		s.wsAuthChanged(oldCfg.WebsocketAuth, runtimeCfg.WebsocketAuth)
	}
	managementasset.SetCurrentConfig(runtimeCfg)

	s.handlers.UpdateClients(sdkHandlerConfig(runtimeCfg))

	if s.mgmt != nil {
		if errManagement := s.mgmt.SetConfig(runtimeCfg); errManagement != nil {
			return rollback(fmt.Errorf("update management runtime configuration: %w", errManagement))
		}
		s.mgmt.SetAuthManager(s.handlers.AuthManager)
	}

	// Publish management availability only after the handler has the matching
	// authentication snapshot. This avoids a window where a newly enabled route
	// authenticates against the previous secret.
	previousManagementEnabled := s.managementRoutesEnabled.Load()
	newSecretEmpty := runtimeCfg.RemoteManagement.SecretKey == ""
	managementEnabled := s.envManagementSecret || s.localPassword != "" || !newSecretEmpty
	s.managementRoutesEnabled.Store(managementEnabled)
	if !previousManagementEnabled && managementEnabled {
		switch {
		case s.envManagementSecret:
			log.Info("management routes enabled via MANAGEMENT_PASSWORD")
		case s.localPassword != "":
			log.Info("management routes enabled via local password")
		default:
			log.Info("management routes enabled after secret key update")
		}
	} else if previousManagementEnabled && !managementEnabled {
		log.Info("management routes disabled after secret key removal")
	}

	// Publish Live admission only after fallible configuration updates complete.
	if s.codexLive != nil {
		s.codexLive.UpdateConfig(runtimeCfg)
	}

	// Count client sources from configuration and auth store.
	tokenStore := sdkAuth.GetTokenStore()
	if dirSetter, ok := tokenStore.(interface{ SetBaseDir(string) }); ok {
		dirSetter.SetBaseDir(runtimeCfg.AuthDir)
	}
	authEntries := 0
	if s.handlers != nil && s.handlers.AuthManager != nil {
		authEntries = s.handlers.AuthManager.Count()
	}
	geminiAPIKeyCount := len(runtimeCfg.GeminiKey)
	interactionsAPIKeyCount := len(runtimeCfg.InteractionsKey)
	claudeAPIKeyCount := len(runtimeCfg.ClaudeKey)
	codexAPIKeyCount := len(runtimeCfg.CodexKey)
	vertexAICompatCount := len(runtimeCfg.VertexCompatAPIKey)
	openAICompatCount := 0
	for i := range runtimeCfg.OpenAICompatibility {
		entry := runtimeCfg.OpenAICompatibility[i]
		if entry.Disabled {
			continue
		}
		openAICompatCount += len(entry.APIKeyEntries)
	}

	total := authEntries + geminiAPIKeyCount + interactionsAPIKeyCount + claudeAPIKeyCount + codexAPIKeyCount + vertexAICompatCount + openAICompatCount
	fmt.Printf("server clients and configuration updated: %d clients (%d auth entries + %d Gemini API keys + %d Interactions API keys + %d Claude API keys + %d Codex keys + %d Vertex-compat + %d OpenAI-compat)\n",
		total,
		authEntries,
		geminiAPIKeyCount,
		interactionsAPIKeyCount,
		claudeAPIKeyCount,
		codexAPIKeyCount,
		vertexAICompatCount,
		openAICompatCount,
	)
	return nil
}

// SetManagementConfig updates the management handler's persisted configuration
// snapshot after a service-owned runtime transaction succeeds.
func (s *Server) SetManagementConfig(cfg *config.Config) error {
	if s == nil || s.mgmt == nil {
		return nil
	}
	return s.mgmt.SetConfig(cfg)
}

func (s *Server) SetWebsocketAuthChangeHandler(fn func(bool, bool)) {
	if s == nil {
		return
	}
	s.wsAuthChanged = fn
}

// (management handlers moved to internal/api/handlers/management)

func configuredSignatureCacheEnabled(cfg *config.Config) bool {
	if cfg != nil && cfg.AntigravitySignatureCacheEnabled != nil {
		return *cfg.AntigravitySignatureCacheEnabled
	}
	return true
}

func applySignatureCacheConfig(oldCfg, cfg *config.Config) {
	newVal := configuredSignatureCacheEnabled(cfg)
	newStrict := configuredSignatureBypassStrict(cfg)
	if oldCfg == nil {
		cache.SetSignatureCacheEnabled(newVal)
		cache.SetSignatureBypassStrictMode(newStrict)
		return
	}

	oldVal := configuredSignatureCacheEnabled(oldCfg)
	if oldVal != newVal {
		cache.SetSignatureCacheEnabled(newVal)
	}

	oldStrict := configuredSignatureBypassStrict(oldCfg)
	if oldStrict != newStrict {
		cache.SetSignatureBypassStrictMode(newStrict)
	}
}

func configuredSignatureBypassStrict(cfg *config.Config) bool {
	if cfg != nil && cfg.AntigravitySignatureBypassStrict != nil {
		return *cfg.AntigravitySignatureBypassStrict
	}
	return false
}
