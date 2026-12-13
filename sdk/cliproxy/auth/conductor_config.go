package auth

import (
	"strings"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	log "github.com/sirupsen/logrus"
)

// SetConfig updates the runtime config snapshot used by request-time helpers.
// Callers should provide the latest config on reload so per-credential alias mapping stays in sync.
func (m *Manager) SetConfig(cfg *internalconfig.Config) {
	if m == nil {
		return
	}
	if err := cfg.ValidateAdmission(); err != nil {
		log.WithError(err).Warn("ignoring invalid admission configuration")
		return
	}
	if err := cfg.ValidateCooldownPolicy(); err != nil {
		log.WithError(err).Warn("ignoring invalid cooldown policy")
		return
	}
	if err := cfg.ValidateCodexQuotaAutoDisable(); err != nil {
		log.WithError(err).Warn("ignoring invalid Codex quota auto-disable configuration")
		return
	}
	if err := cfg.ValidateResponseModelRewrite(); err != nil {
		log.WithError(err).Warn("ignoring invalid response model rewrite configuration")
		return
	}
	if cfg.ValidateAPIKeyPriorities() != nil {
		log.Warn("ignoring invalid client API key priority configuration")
		return
	}
	if errModels := cfg.ValidateModelContextLengths(); errModels != nil {
		log.WithError(errModels).Warn("ignoring invalid model context length configuration")
		return
	}
	if errThinking := cfg.ValidateModelThinking(); errThinking != nil {
		log.WithError(errThinking).Warn("ignoring invalid model thinking configuration")
		return
	}
	if errModalities := cfg.ValidateModelInputModalities(); errModalities != nil {
		log.WithError(errModalities).Warn("ignoring invalid model input modalities configuration")
		return
	}
	if errRules := cfg.ValidateRequestScopedErrorRules(); errRules != nil {
		log.WithError(errRules).Warn("ignoring invalid request-scoped error configuration")
		return
	}
	m.routingUpdateMu.Lock()
	defer m.routingUpdateMu.Unlock()
	m.routingEpoch.Add(1)
	defer m.routingEpoch.Add(1)
	m.setConfigLocked(cfg)
}

// SetConfigAndSelector publishes one complete routing policy during service reload.
// Existing request snapshots keep their selector and priority rules together.
func (m *Manager) SetConfigAndSelector(cfg *internalconfig.Config, selector Selector) {
	if m == nil {
		return
	}
	if err := cfg.ValidateAdmission(); err != nil {
		log.WithError(err).Warn("ignoring invalid admission configuration")
		return
	}
	if err := cfg.ValidateCooldownPolicy(); err != nil {
		log.WithError(err).Warn("ignoring invalid cooldown policy")
		return
	}
	if err := cfg.ValidateCodexQuotaAutoDisable(); err != nil {
		log.WithError(err).Warn("ignoring invalid Codex quota auto-disable configuration")
		return
	}
	if err := cfg.ValidateResponseModelRewrite(); err != nil {
		log.WithError(err).Warn("ignoring invalid response model rewrite configuration")
		return
	}
	if cfg.ValidateAPIKeyPriorities() != nil {
		log.Warn("ignoring invalid client API key priority configuration")
		return
	}
	if errModels := cfg.ValidateModelContextLengths(); errModels != nil {
		log.WithError(errModels).Warn("ignoring invalid model context length configuration")
		return
	}
	if errThinking := cfg.ValidateModelThinking(); errThinking != nil {
		log.WithError(errThinking).Warn("ignoring invalid model thinking configuration")
		return
	}
	if errModalities := cfg.ValidateModelInputModalities(); errModalities != nil {
		log.WithError(errModalities).Warn("ignoring invalid model input modalities configuration")
		return
	}
	if errRules := cfg.ValidateRequestScopedErrorRules(); errRules != nil {
		log.WithError(errRules).Warn("ignoring invalid request-scoped error configuration")
		return
	}
	m.routingUpdateMu.Lock()
	defer m.routingUpdateMu.Unlock()
	m.routingEpoch.Add(1)
	defer m.routingEpoch.Add(1)
	if selector == nil {
		selector = &RoundRobinSelector{}
	}
	if m.scheduler != nil {
		m.scheduler.setSelector(selector)
	}
	m.mu.Lock()
	previousSelector := m.selector
	m.selector = selector
	m.mu.Unlock()
	m.setConfigLocked(cfg)
	if m.scheduler != nil {
		m.syncScheduler()
	}
	stopReplacedSessionCacheMaintenance(previousSelector, selector)
}

// setConfigLocked requires routingUpdateMu.
func (m *Manager) setConfigLocked(cfg *internalconfig.Config) {
	if cfg == nil {
		cfg = &internalconfig.Config{}
	}
	if m.admission != nil {
		m.admission.Configure(cfg)
	}
	m.configureCooldownFiles(cfg)
	// Both public configuration setters validate before publishing any state.
	oauthErrorRules, _ := cfg.CompileOAuthRequestScopedErrors()
	channelTiers := compileChannelTiers(cfg)
	if m.scheduler != nil {
		m.scheduler.setRoutingConfig(cfg.Routing)
	}
	m.mu.Lock()
	m.runtimeConfig.Store(cfg)
	m.rebuildAPIKeyModelAliasLocked(cfg)
	policy := newRoutingRequestPolicy(m, m.selector, cfg.Routing)
	policy.commercialMode = cfg.CommercialMode
	policy.observeCodexQuota = cfg.Codex.ObserveQuota
	policy.codexQuotaAutoDisable = cloneCodexQuotaAutoDisable(cfg.Codex.QuotaAutoDisable)
	policy.oauthErrorRules = oauthErrorRules
	policy.clientKeyPriorities = compileClientKeyPriorities(cfg)
	policy.responseModelRewrite = cloneResponseModelRewrite(cfg.ResponseModelRewrite)
	policy.codexIdentityPolicies = internalconfig.CompileCodexIdentityPolicies(cfg)
	policy.channelTiers = channelTiers
	policy.codexResponseGuard = cfg.Codex.ResponseGuard.Clone()
	m.routingPolicy.Store(policy)
	if m.backingPathAuthDir != strings.TrimSpace(cfg.AuthDir) {
		m.rebuildBackingPathIndexLocked(cfg)
	}
	m.mu.Unlock()
}
