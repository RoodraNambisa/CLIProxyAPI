package auth

import (
	"context"
	"maps"
	"slices"
	"time"
	"weak"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// policyOwner identifies the publishing manager without extending its lifetime.
// Only a control frame needs live access. A retired owner must fail closed.
type policyOwner struct{ live weak.Pointer[Manager] }

type retrySettingsSnapshot struct {
	retries, credentials int
	wait                 time.Duration
}

func retrySettingsFor(retry int, wait time.Duration, credentials int) retrySettingsSnapshot {
	return retrySettingsSnapshot{retries: max(0, retry), credentials: max(0, credentials), wait: max(0, wait)}
}

type cooldownRulesSnapshot struct {
	disabled              bool
	transientSeconds      int
	modelLevel            map[string]bool
	noCooldownStatusCodes []int
	fixedErrorCooldowns   []config.FixedErrorCooldownRule
}

func (rules cooldownRulesSnapshot) disabledFor(a *Auth) bool {
	if a != nil {
		if override, ok := a.DisableCoolingOverride(); ok {
			return override
		}
	}
	return rules.disabled
}

// Compile once per configuration publication. Logical requests and their retries
// can then share all rule collections without touching a live configuration.
type outcomePolicy struct {
	credits       *creditsPermission
	configured    bool
	retry         retrySettingsSnapshot
	errorRules    []config.NonRetryableErrorRule
	cooldownRules cooldownRulesSnapshot
}

func compileOutcomePolicy(cfg *config.Config, retry retrySettingsSnapshot) outcomePolicy {
	rules := outcomePolicy{retry: retry, errorRules: slices.Clone(nonRetryableErrorRulesForConfig(cfg))}
	if cfg != nil {
		rules.configured = true
		rules.cooldownRules = cooldownRulesSnapshot{
			disabled: cfg.DisableCooling, transientSeconds: cfg.TransientErrorCooldownSeconds,
			modelLevel:            maps.Clone(cfg.ModelLevelCooling),
			noCooldownStatusCodes: slices.Clone(cfg.NoCooldownStatusCodes),
			fixedErrorCooldowns:   slices.Clone(cfg.FixedErrorCooldowns),
		}
	}
	return rules
}

// SetRetryConfig changes only retry settings. Existing logical requests keep
// their captured settings, including across later selector changes.
func (m *Manager) SetRetryConfig(retry int, maxRetryInterval time.Duration, maxRetryCredentials int) {
	if m == nil {
		return
	}
	m.routingUpdateMu.Lock()
	defer m.routingUpdateMu.Unlock()
	p := m.routingPolicy.Load()
	if p == nil {
		p = m.policyForSelector(&RoundRobinSelector{}, config.RoutingConfig{})
	}
	updated := *p
	updated.retry = retrySettingsFor(retry, maxRetryInterval, maxRetryCredentials)
	m.routingPolicy.Store(&updated)
}

func (m *Manager) retrySettings(contexts ...context.Context) (int, int, time.Duration) {
	if p := m.selectionPolicy(contexts...); p != nil {
		return p.retry.retries, p.retry.credentials, p.retry.wait
	}
	return 0, 0, 0
}

func (m *Manager) requestNonRetryableErrorRules(contexts ...context.Context) []config.NonRetryableErrorRule {
	if p := m.selectionPolicy(contexts...); p != nil {
		return p.errorRules
	}
	return nonRetryableErrorRulesForConfig(nil)
}

func (m *Manager) requestCooldownRules(contexts ...context.Context) cooldownRulesSnapshot {
	if p := m.selectionPolicy(contexts...); p != nil {
		return p.cooldownRules
	}
	return cooldownRulesSnapshot{disabled: quotaCooldownDisabled.Load()}
}
