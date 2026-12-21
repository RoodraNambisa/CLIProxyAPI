package auth

import (
	"strings"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	log "github.com/sirupsen/logrus"
)

// SetConfig updates request rules and keeps explicit SDK retry settings.
func (m *Manager) SetConfig(cfg *internalconfig.Config) {
	m.publishRoutingConfig(cfg, nil, false)
}

// SetConfigAndSelector publishes one routing snapshot. Passing nil resets the selector.
func (m *Manager) SetConfigAndSelector(cfg *internalconfig.Config, selector Selector) {
	if selector == nil {
		selector = &RoundRobinSelector{}
	}
	m.publishRoutingConfig(cfg, selector, false)
}

// ApplyServiceConfig publishes routing, provider, cooldown and retry rules
// together. A nil selector keeps active bindings for unrelated reloads.
func (m *Manager) ApplyServiceConfig(cfg *internalconfig.Config, selector Selector) {
	m.publishRoutingConfig(cfg, selector, true)
}

func (m *Manager) publishRoutingConfig(cfg *internalconfig.Config, selector Selector, serviceRetry bool) {
	if m == nil || !validRoutingConfig(cfg) {
		return
	}
	if cfg == nil {
		cfg = &internalconfig.Config{}
	}
	m.routingUpdateMu.Lock()
	defer m.routingUpdateMu.Unlock()
	m.routingEpoch.Add(1)
	defer m.routingEpoch.Add(1)

	// Build and validate outside the credential lock. The publication lock
	// protects the selector, including the initial zero-value manager.
	previous := m.selectorForContext()
	selected := selector
	if selected == nil {
		selected = previous
	}
	policy := m.policyForSelector(selected, cfg.Routing)
	policy.providerPolicy = compileProviderPolicy(cfg)
	retry := policy.retry
	if serviceRetry {
		retry = retrySettingsFor(cfg.RequestRetry, time.Duration(cfg.MaxRetryInterval)*time.Second, cfg.MaxRetryCredentials)
	}
	permission := policy.credits
	policy.outcomePolicy = compileOutcomePolicy(cfg, retry)
	if m.admission != nil {
		m.admission.Configure(cfg)
	}
	if m.scheduler != nil {
		if selector != nil {
			m.scheduler.setSelector(selector)
		}
		m.scheduler.setRoutingConfig(cfg.Routing)
	}
	m.mu.Lock()
	m.runtimeConfig.Store(cfg)
	m.rebuildAPIKeyModelAliasLocked(cfg)
	if !m.credentials.hasBackingRoot(strings.TrimSpace(cfg.AuthDir)) {
		m.credentials.rebuildBackingPathIndexLocked(cfg)
	}
	policy.credits = permission.publish(cfg.QuotaExceeded.AntigravityCredits)
	m.routingPolicy.Store(policy)
	m.mu.Unlock()
	m.configureCooldownFiles(cfg)
	if selector != nil {
		if m.scheduler != nil {
			m.syncScheduler()
		}
		stopReplacedSessionCacheMaintenance(previous, selector)
	}
}

func validRoutingConfig(cfg *internalconfig.Config) bool {
	if err := cfg.ValidateRoutingSnapshot(); err != nil {
		log.WithError(err).Warn("ignoring invalid routing configuration")
		return false
	}
	return true
}
