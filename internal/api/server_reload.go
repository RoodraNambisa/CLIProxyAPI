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
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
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

// UpdateClients publishes a complete update for standalone callers.
func (s *Server) UpdateClients(cfg *config.Config) error {
	return s.updateClientsWithCommit(cfg, nil)
}

// StageClients leaves irreversible policy changes to the service transaction.
// Discard the returned function on failure or rollback. Repeated or superseded
// commits have no effect.
func (s *Server) StageClients(cfg *config.Config) (func(), error) {
	var commit func()
	err := s.updateClientsWithCommit(cfg, &commit)
	return commit, err
}

func (s *Server) updateClientsWithCommit(cfg *config.Config, pending *func()) error {
	if s == nil {
		return errors.New("runtime configuration is unavailable")
	}
	if s.sentinelOnly {
		return s.updateSentinelOnlyClients(cfg)
	}
	s.configUpdateMu.Lock()
	defer s.configUpdateMu.Unlock()
	if cfg == nil {
		return errors.New("runtime configuration is unavailable")
	}
	runtimeCfg, errClone := config.Clone(cfg)
	if errClone != nil {
		return errClone
	}

	if errValidate := runtimeCfg.ValidateRuntimeUpdate(); errValidate != nil {
		return errValidate
	}
	oldCfg := s.reloadBaseline
	// The management access path determines Gin route registration and cannot
	// be replaced safely after the server starts. Service-owned updates already
	// preserve it; keep the same guarantee for direct embedded callers.
	if oldCfg != nil {
		runtimeCfg.RemoteManagement.AccessPath = oldCfg.RemoteManagement.AccessPath
		runtimeCfg.CommercialMode = oldCfg.CommercialMode
	}

	next, errSnapshot := config.Clone(runtimeCfg)
	if errSnapshot != nil {
		return fmt.Errorf("snapshot API server runtime configuration: %w", errSnapshot)
	}
	commitLogs, errLogs := s.prepareLogUpdate(s.committedPolicy, next)
	if errLogs != nil {
		return errLogs
	}
	if errApply := s.applyClientChanges(oldCfg, runtimeCfg); errApply != nil {
		if oldCfg == nil {
			return errApply
		}
		// Compare against the attempted state: reversible side effects may
		// have run before the published configuration pointer was updated.
		previous, errRestore := config.Clone(oldCfg)
		if errRestore == nil {
			errRestore = s.applyClientChanges(runtimeCfg, previous)
		}
		if errRestore != nil {
			return errors.Join(errApply, config.ErrRuntimeRollbackIncomplete, fmt.Errorf("rollback API server runtime configuration: %w", errRestore))
		}
		return errApply
	}
	s.reloadBaseline = next
	if pending == nil {
		s.commitClientPolicy(next, commitLogs)
	} else {
		*pending = func() {
			s.configUpdateMu.Lock()
			defer s.configUpdateMu.Unlock()
			s.commitClientPolicy(next, commitLogs)
		}
	}
	return nil
}

// Called under configUpdateMu. Do not start recording, evict data, disconnect
// gateway clients or admit a new Live session under an uncommitted policy.
func (s *Server) commitClientPolicy(next *config.Config, commitLogs func()) {
	if next != s.reloadBaseline || next == s.committedPolicy {
		return
	}
	old := s.committedPolicy
	s.committedPolicy = next
	s.applyRequestLogPolicy(old, next)
	if old == nil || old.UsageStatisticsEnabled != next.UsageStatisticsEnabled {
		s.usageRuntime.SetEnabled(next.UsageStatisticsEnabled)
	}
	s.wsAuthEnabled.Store(next.WebsocketAuth)
	if old != nil && s.wsAuthChanged != nil && old.WebsocketAuth != next.WebsocketAuth {
		s.wsAuthChanged(old.WebsocketAuth, next.WebsocketAuth)
	}
	if commitLogs != nil {
		commitLogs()
	}
	s.publishManagementAvailability(next)
	if s.codexLive != nil {
		s.codexLive.UpdateConfig(next)
	}
	s.updateClientSources(next)
}

func (s *Server) applyRequestLogPolicy(oldCfg, runtimeCfg *config.Config) {
	// Freeze both switches together when the recorder supports a policy snapshot.
	if s.requestLogger == nil {
		return
	}
	requestChanged := oldCfg == nil || oldCfg.RequestLog != runtimeCfg.RequestLog
	if !requestChanged && oldCfg.RequestErrorLogEnabled() == runtimeCfg.RequestErrorLogEnabled() {
		return
	}
	if setter, ok := s.requestLogger.(interface{ SetLoggingPolicy(bool, bool) }); ok {
		setter.SetLoggingPolicy(runtimeCfg.RequestLog, runtimeCfg.RequestErrorLogEnabled())
		if requestChanged && s.loggerToggle != nil {
			s.loggerToggle(runtimeCfg.RequestLog)
		}
		return
	}
	if requestChanged {
		if s.loggerToggle != nil {
			s.loggerToggle(runtimeCfg.RequestLog)
		} else if setter, ok := s.requestLogger.(interface{ SetEnabled(bool) }); ok {
			setter.SetEnabled(runtimeCfg.RequestLog)
		}
	}
	if setter, ok := s.requestLogger.(interface{ SetErrorLogging(bool) }); ok {
		setter.SetErrorLogging(runtimeCfg.RequestErrorLogEnabled())
	}
}

// Called under configUpdateMu for both application and rollback. Restrict
// this step to updates that can be undone by applying the previous snapshot.
func (s *Server) applyClientChanges(oldCfg, runtimeCfg *config.Config) error {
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
			return err
		}
	}

	if errAccess := s.applyAccessConfig(oldCfg, runtimeCfg); errAccess != nil {
		return fmt.Errorf("update access providers: %w", errAccess)
	}
	managementasset.SetCurrentConfig(runtimeCfg)

	s.handlers.UpdateClients(sdkHandlerConfig(runtimeCfg))

	if s.mgmt != nil {
		if errManagement := s.mgmt.SetConfig(runtimeCfg); errManagement != nil {
			return fmt.Errorf("update management runtime configuration: %w", errManagement)
		}
		s.mgmt.SetAuthManager(s.handlers.AuthManager)
	}

	return nil
}

func (s *Server) publishManagementAvailability(runtimeCfg *config.Config) {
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
}

func (s *Server) updateClientSources(runtimeCfg *config.Config) {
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
}

// A cleaner runs immediately, and a finishing request can enforce the new
// error count. Neither limit can be undone by restoring a configuration.
func (s *Server) prepareLogUpdate(old, next *config.Config) (func(), error) {
	var output func()
	cleaner := s.logCleaner
	retentionChanged := old == nil || old.RequestLogRetention != next.RequestLogRetention || old.LoggingToFile != next.LoggingToFile ||
		old.LogsMaxTotalSizeMB != next.LogsMaxTotalSizeMB || old.LogsRetentionDays != next.LogsRetentionDays
	if retentionChanged && cleaner == nil {
		var err error
		output, err = logging.PrepareLogOutput(next, s.logDir)
		if err != nil {
			return nil, err
		}
	} else if old == nil || old.RemoteManagement.LiveLogs.Enabled != next.RemoteManagement.LiveLogs.Enabled ||
		old.RemoteManagement.Diagnostics.ResolvedDetailLevel() != next.RemoteManagement.Diagnostics.ResolvedDetailLevel() {
		output = func() {
			logging.ConfigureManagementDiagnostics(next.RemoteManagement.LiveLogs.Enabled, next.RemoteManagement.Diagnostics.ResolvedDetailLevel())
		}
	}
	setter, ok := s.requestLogger.(interface{ SetErrorLogsMaxFiles(int) })
	updateLimit := ok && (old == nil || old.ErrorLogsMaxFiles != next.ErrorLogsMaxFiles)
	updateCleaner := retentionChanged && cleaner != nil
	if !updateLimit && !updateCleaner {
		return output, nil
	}
	return func() {
		if output != nil {
			output()
		}
		if updateCleaner {
			cleaner.Apply(next)
		}
		if updateLimit {
			setter.SetErrorLogsMaxFiles(next.ErrorLogsMaxFiles)
		}
	}, nil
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
