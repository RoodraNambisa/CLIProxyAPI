package cliproxy

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"gopkg.in/yaml.v3"
)

func (s *Service) applyRetryConfig(cfg *config.Config) {
	if s == nil || s.coreManager == nil || cfg == nil {
		return
	}
	maxInterval := time.Duration(cfg.MaxRetryInterval) * time.Second
	s.coreManager.SetRetryConfig(cfg.RequestRetry, maxInterval, cfg.MaxRetryCredentials)
}

func normalizeRuntimeRoutingStrategy(strategy string) string {
	switch strings.ToLower(strings.TrimSpace(strategy)) {
	case "fill-first", "fillfirst", "ff":
		return "fill-first"
	case "random", "rand", "r":
		return "random"
	case "weighted-round-robin", "weightedroundrobin", "wrr":
		return "weighted-round-robin"
	default:
		return "round-robin"
	}
}

func runtimeRestartFields(previous, requested *config.Config) []string {
	if previous == nil || requested == nil {
		return nil
	}
	fields := make([]string, 0, 7)
	if previous.Host != requested.Host {
		fields = append(fields, "host")
	}
	if previous.Port != requested.Port {
		fields = append(fields, "port")
	}
	if !reflect.DeepEqual(previous.TrustedProxies, requested.TrustedProxies) {
		fields = append(fields, "trusted-proxies")
	}
	if previous.TLS != requested.TLS {
		fields = append(fields, "tls")
	}
	if previous.AuthDir != requested.AuthDir {
		fields = append(fields, "auth-dir")
	}
	if previous.CommercialMode != requested.CommercialMode {
		fields = append(fields, "commercial-mode")
	}
	if previous.RemoteManagement.AccessPath != requested.RemoteManagement.AccessPath {
		fields = append(fields, "remote-management.access-path")
	}
	return fields
}

func preserveRuntimeStartupFields(runtimeCfg, previous *config.Config) {
	if runtimeCfg == nil || previous == nil {
		return
	}
	runtimeCfg.Host = previous.Host
	runtimeCfg.Port = previous.Port
	runtimeCfg.TLS = previous.TLS
	runtimeCfg.TrustedProxies = previous.TrustedProxies
	runtimeCfg.AuthDir = previous.AuthDir
	runtimeCfg.CommercialMode = previous.CommercialMode
	runtimeCfg.RemoteManagement.AccessPath = previous.RemoteManagement.AccessPath
}

func runtimeConfigHash(cfg *config.Config) ([sha256.Size]byte, error) {
	if cfg == nil {
		return [sha256.Size]byte{}, nil
	}
	payload, errMarshal := yaml.Marshal(cfg)
	if errMarshal != nil {
		return [sha256.Size]byte{}, errMarshal
	}
	return sha256.Sum256(payload), nil
}

var errServiceShuttingDown = errors.New("cliproxy: service is shutting down")

// stopRuntimeConfig waits for an in-flight commit or rollback before teardown.
// Never hold this lock while joining a watcher, dispatcher or request handler.
func (s *Service) stopRuntimeConfig() {
	s.runtimeConfigClosed.Store(true)
	s.runtimeConfigApplyMu.Lock()
	s.runtimeConfigApplyMu.Unlock()
}

// ApplyRuntimeConfig atomically serializes configuration changes from both
// management writes and the file watcher. Startup-only fields remain persisted
// but are held at their current runtime values until process restart.
func (s *Service) ApplyRuntimeConfig(ctx context.Context, requested *config.Config) (config.RuntimeApplyResult, error) {
	result := config.RuntimeApplyResult{}
	if s == nil || requested == nil {
		return result, errors.New("runtime configuration is unavailable")
	}
	if s.runtimeConfigClosed.Load() {
		return result, errServiceShuttingDown
	}
	if ctx == nil {
		ctx = context.Background()
	}
	requestedSnapshot, errClone := config.Clone(requested)
	if errClone != nil {
		return result, errClone
	}
	if errNetwork := requestedSnapshot.ValidateNetwork(); errNetwork != nil {
		return result, errNetwork
	}
	if errWeight := requestedSnapshot.ValidateCredentialWeights(); errWeight != nil {
		return result, errWeight
	}
	if errRetry := requestedSnapshot.ValidateCredentialRequestRetries(); errRetry != nil {
		return result, errRetry
	}
	if errRules := requestedSnapshot.ValidateRequestScopedErrorRules(); errRules != nil {
		return result, errRules
	}
	if errModels := requestedSnapshot.ValidateModelContextLengths(); errModels != nil {
		return result, errModels
	}
	if errThinking := requestedSnapshot.ValidateModelThinking(); errThinking != nil {
		return result, errThinking
	}
	if errModalities := requestedSnapshot.ValidateModelInputModalities(); errModalities != nil {
		return result, errModalities
	}
	if errMemory := validateUsageMemoryConfig(requestedSnapshot); errMemory != nil {
		return result, errMemory
	}
	s.runtimeConfigApplyMu.Lock()
	defer s.runtimeConfigApplyMu.Unlock()
	if s.runtimeConfigClosed.Load() {
		return result, errServiceShuttingDown
	}

	previous, errPrevious := config.Clone(s.currentConfig())
	if errPrevious != nil {
		return result, errPrevious
	}
	runtimeCfg, errRuntime := config.Clone(requestedSnapshot)
	if errRuntime != nil {
		return result, errRuntime
	}
	result.RestartFields = runtimeRestartFields(previous, requestedSnapshot)
	result.RestartRequired = len(result.RestartFields) > 0
	preserveRuntimeStartupFields(runtimeCfg, previous)
	if err := s.validateUsageResume(previous, runtimeCfg); err != nil {
		return result, err
	}
	digest, errDigest := runtimeConfigHash(runtimeCfg)
	if errDigest != nil {
		return result, fmt.Errorf("hash runtime configuration: %w", errDigest)
	}
	if !s.runtimeConfigHashed && previous != nil {
		if previousDigest, errPreviousDigest := runtimeConfigHash(previous); errPreviousDigest == nil {
			s.runtimeConfigDigest = previousDigest
			s.runtimeConfigHashed = true
		}
	}
	if s.runtimeConfigHashed && !s.runtimeReconcilePending && digest == s.runtimeConfigDigest {
		if s.server != nil {
			if errManagement := s.server.SetManagementConfig(requestedSnapshot); errManagement != nil {
				return result, errManagement
			}
		}
		if s.watcher != nil {
			s.watcher.SetConfig(runtimeCfg)
		}
		result.Applied = true
		result.Deduplicated = true
		return result, nil
	}

	if s.coreManager != nil {
		finishPublication := s.coreManager.BeginRoutingPublication()
		defer finishPublication()
	}
	// Publishing the credentials is part of this transaction. Rolling back
	// via ApplyRuntimeConfig would consult the previous digest and incorrectly
	// report an unchanged configuration even after the runtime was modified.
	reconcile := s.runtimeReconcilePending || apiCredentialDefinitionsChanged(previous, runtimeCfg)
	rollback := func(cause error, dispatched bool) error {
		if previous == nil {
			s.runtimeReconcilePending = true
			return cause
		}
		restoreCtx := context.WithoutCancel(ctx)
		_, errRestore := s.applyRuntimeConfigState(restoreCtx, runtimeCfg, previous)
		if s.watcher != nil {
			s.watcher.SetConfig(previous)
			if dispatched {
				errRestore = errors.Join(errRestore, s.watcher.RefreshConfiguredAuths(restoreCtx))
			}
		}
		if errRestore != nil {
			// Even a retry of the old digest must cross the publication barrier.
			s.runtimeReconcilePending = true
			return errors.Join(cause, fmt.Errorf("rollback runtime configuration: %w", errRestore))
		}
		// Release the old config after rollback installed its cloned snapshot.
		s.cfgMu.Lock()
		s.usageCommittedConfig = nil
		s.cfgMu.Unlock()
		return cause
	}
	commitLogs, errApply := s.applyRuntimeConfigState(ctx, previous, runtimeCfg)
	if errApply != nil {
		return result, rollback(errApply, false)
	}
	if s.watcher != nil {
		s.watcher.SetConfig(runtimeCfg)
		if reconcile {
			if errSync := s.watcher.RefreshConfiguredAuths(ctx); errSync != nil {
				return result, rollback(fmt.Errorf("synchronize API credentials: %w", errSync), true)
			}
		}
	}
	if s.server != nil {
		if errManagement := s.server.SetManagementConfig(requestedSnapshot); errManagement != nil {
			return result, rollback(errManagement, reconcile)
		}
	}
	// All fallible steps are complete. Never run a candidate cleaner on rollback.
	if commitLogs != nil {
		commitLogs()
	}
	// A failed publication cannot restore evicted details or undo a snapshot load.
	s.cfgMu.Lock()
	s.usageCommittedConfig = nil
	s.cfgMu.Unlock()
	s.applyUsageConfigChange(previous, runtimeCfg)
	s.runtimeReconcilePending = false
	registry.ReloadModelCatalogs(runtimeCfg.Models, runtimeCfg.ProxyURL)
	s.runtimeConfigDigest = digest
	s.runtimeConfigHashed = true
	result.Applied = true
	return result, nil
}

func (s *Service) applyRuntimeConfigState(ctx context.Context, previousCfg, nextCfg *config.Config) (func(), error) {
	if s == nil || nextCfg == nil {
		return nil, errors.New("runtime configuration is unavailable")
	}

	if s.coreManager != nil && previousCfg != nil && routingSelectorSettingsForConfig(previousCfg) == routingSelectorSettingsForConfig(nextCfg) {
		// Preserve active bindings and their maintenance while publishing updated
		// request policy. In-flight requests still retain their earlier policy.
		s.coreManager.SetConfig(nextCfg)
	} else if s.coreManager != nil {
		var selector coreauth.Selector
		switch normalizeRuntimeRoutingStrategy(nextCfg.Routing.Strategy) {
		case "fill-first":
			selector = &coreauth.FillFirstSelector{Range: normalizedRoutingFillFirstRange(nextCfg)}
		case "random":
			selector = &coreauth.RandomSelector{}
		case "weighted-round-robin":
			selector = &coreauth.WeightedRoundRobinSelector{}
		default:
			selector = &coreauth.RoundRobinSelector{}
		}
		if nextCfg.Routing.ClaudeCodeSessionAffinity || nextCfg.Routing.SessionAffinity {
			ttl := time.Hour
			if ttlText := strings.TrimSpace(nextCfg.Routing.SessionAffinityTTL); ttlText != "" {
				if parsed, errParse := time.ParseDuration(ttlText); errParse == nil && parsed > 0 {
					ttl = parsed
				}
			}
			failover := routingSessionAffinityFailoverEnabled(nextCfg)
			selector = coreauth.NewSessionAffinitySelectorWithConfig(coreauth.SessionAffinityConfig{
				Fallback:         selector,
				TTL:              ttl,
				Failover:         &failover,
				AcrossPriorities: nextCfg.Routing.SessionAffinityAcrossPriorities,
				Subagents:        nextCfg.Routing.SessionAffinity && nextCfg.Routing.SessionAffinitySubagents,
				UseHistory:       nextCfg.Routing.SessionAffinityUseHistory,
				LCP:              nextCfg.Routing.SessionAffinity && nextCfg.Routing.SessionAffinityLCP,
			})
		}
		s.coreManager.SetConfigAndSelector(nextCfg, selector)
	}

	s.applyRetryConfig(nextCfg)
	s.applyPprofConfig(nextCfg)
	executorhelps.CloseUnscopedProxyTransportCaches()
	if s.proxyPoolManager != nil {
		if errProxyConfig := s.proxyPoolManager.UpdateConfig(nextCfg); errProxyConfig != nil {
			return nil, fmt.Errorf("update proxy pool runtime: %w", errProxyConfig)
		}
	}
	var commitLogs func()
	if s.server != nil {
		var errServer error
		commitLogs, errServer = s.server.StageClients(nextCfg)
		if errServer != nil {
			return nil, fmt.Errorf("update API server runtime: %w", errServer)
		}
	}
	s.cfgMu.Lock()
	if s.usageCommittedConfig == nil {
		s.usageCommittedConfig = s.cfg
	}
	s.cfg = nextCfg
	s.cfgMu.Unlock()
	if s.coreManager != nil {
		s.coreManager.SetOAuthModelAlias(nextCfg.OAuthModelAlias)
	}
	s.rebindExecutors()
	s.syncCodexState(nextCfg)
	if errCatalog := s.refreshConfiguredModelCatalog(ctx, previousCfg, nextCfg); errCatalog != nil {
		return nil, errCatalog
	}
	authModelExclusionsChanged := authModelExclusionsSignature(previousCfg) != authModelExclusionsSignature(nextCfg)
	if s.coreManager != nil && !authModelExclusionsChanged && shouldRefreshChatGPTWebRegistrations(previousCfg, nextCfg) {
		for _, auth := range s.coreManager.ChatGPTWebAuths() {
			s.refreshChatGPTWebModelRegistration(ctx, auth)
		}
	}
	s.applyChatGPTWebImportModelValidationConfig(ctx, nextCfg.ChatGPTWeb.Import.Resolved().ValidateModelsAfterUpload)
	if s.coreManager != nil && authModelExclusionsChanged {
		for _, auth := range s.coreManager.ListMetadataSummaries("type", "provider_key", "compat_name") {
			if isNativeChatGPTWebAuth(auth) {
				s.refreshChatGPTWebModelRegistration(ctx, auth)
				continue
			}
			s.refreshModelRegistrationForAuth(auth)
		}
	} else if s.coreManager != nil && shouldRefreshCodexRegistrations(previousCfg, nextCfg) {
		if err := s.refreshCodexAdmission(ctx, previousCfg, nextCfg); err != nil {
			return nil, err
		}
	}
	if s.coreManager != nil && !authModelExclusionsChanged &&
		(previousCfg == nil || previousCfg.XAI.DefaultBaseURLMode != nextCfg.XAI.DefaultBaseURLMode ||
			!reflect.DeepEqual(previousCfg.XAI.ModelCatalogSources, nextCfg.XAI.ModelCatalogSources) ||
			!reflect.DeepEqual(previousCfg.XAI.ModelRoutes, nextCfg.XAI.ModelRoutes)) {
		for _, auth := range s.coreManager.AuthsForProviders("xai") {
			s.refreshModelRegistrationForAuth(auth)
		}
	}
	s.warnAuthMaintenanceConfig(nextCfg.AuthMaintenance)
	s.wakeAuthMaintenance()
	return commitLogs, nil
}

// Switch-only updates change membership, not the health of surviving routes.
func (s *Service) refreshCodexAdmission(ctx context.Context, before, after *config.Config) error {
	refreshAll := shouldRefreshCodexImageOrCustomModels(before, after)
	oauthChanged := codexLiveEnabled(before) != codexLiveEnabled(after)
	projectChanged := projectLiveEnabled(before) != projectLiveEnabled(after)
	for _, a := range s.coreManager.AuthsForProviders("codex") {
		if refreshAll {
			s.refreshModelRegistrationForAuth(a)
			continue
		}
		api := a.Attributes["config_kind"] == "codex"
		if api && !projectChanged || !api && !oauthChanged {
			continue
		}
		if _, err := s.refreshCatalogRegistration(ctx, a, true); err != nil {
			return fmt.Errorf("refresh Codex realtime catalog: %w", err)
		}
	}
	return nil
}
