package auth

import (
	"context"
	"crypto/sha256"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
)

// routingRequestPolicy freezes selection choices, not credential availability or
// limiter generations. Retired instances and current capacity remain authoritative.
type routingRequestPolicy struct {
	commercialMode        bool
	serviceTier           string
	priorityTiers         map[int]string
	channelTiers          map[string]channelTierPolicy
	capacitySpillover     bool
	spilloverPossible     bool
	prioritySpillover     map[int]bool
	queue                 config.AdmissionQueue
	priorityQueues        map[int]config.AdmissionQueue
	codexIdentityPolicies *config.CodexIdentityPolicySet
	manager               *Manager
	selector              Selector
	strategy              schedulerStrategy
	strategies            map[int]schedulerStrategy
	fillRange             int
	fillRPM               int
	priorityRange         map[int]int
	priorityRPM           map[int]int
	priorityMaxRetries    map[int]int
	strictAffinity        bool
	rebindOn              string
	neverRebindModels     map[string]struct{}
	observeCodexQuota     bool
	codexQuotaAutoDisable config.CodexQuotaAutoDisableConfig
	oauthErrorRules       map[string]*config.CompiledRequestScopedErrors
	clientKeyPriorities   map[[sha256.Size]byte]clientKeyPriorityPolicy
	responseModelRewrite  config.ResponseModelRewriteConfig
	codexResponseGuard    config.CodexResponseGuardConfig
}

type routingRequestPolicyKey struct{}

// Only owned, fully known selector chains can be retired here. Opaque custom
// selectors may retain a previous selector and keep their existing lifecycle.
func sessionCacheMaintenanceChain(selector Selector) (map[*SessionCache]struct{}, bool) {
	caches := make(map[*SessionCache]struct{})
	visited := make(map[*SessionAffinitySelector]struct{})
	for {
		switch current := selector.(type) {
		case *SessionAffinitySelector:
			if current == nil {
				return caches, false
			}
			if _, exists := visited[current]; exists {
				return caches, false
			}
			visited[current] = struct{}{}
			if current.cache != nil {
				caches[current.cache] = struct{}{}
			}
			selector = current.fallback
		case nil, *RoundRobinSelector, *FillFirstSelector, *RandomSelector, *WeightedRoundRobinSelector:
			return caches, true
		default:
			return caches, false
		}
	}
}

func stopReplacedSessionCacheMaintenance(previous, next Selector) {
	retained, known := sessionCacheMaintenanceChain(next)
	if !known {
		return
	}
	old, _ := sessionCacheMaintenanceChain(previous)
	for cache := range old {
		if _, exists := retained[cache]; !exists {
			cache.Stop()
		}
	}
}

func newRoutingRequestPolicy(m *Manager, selector Selector, routing config.RoutingConfig) *routingRequestPolicy {
	p := &routingRequestPolicy{
		serviceTier: routing.ServiceTierPolicy,
		manager:     m, selector: selector, strategy: selectorStrategy(selector),
		spilloverPossible: routing.SessionAffinityCapacitySpillover, capacitySpillover: routing.SessionAffinityCapacitySpillover, prioritySpillover: make(map[int]bool), queue: routing.Queue, priorityQueues: make(map[int]config.AdmissionQueue),
		strictAffinity: (routing.SessionAffinity || routing.ClaudeCodeSessionAffinity) && routing.SessionAffinityFailover != nil && !*routing.SessionAffinityFailover,
		strategies:     make(map[int]schedulerStrategy),
		fillRange:      normalizeFillFirstRangeValue(routing.FillFirstRange),
		fillRPM:        normalizeFillFirstPerAuthRPMValue(routing.FillFirstPerAuthRPM),
		priorityRange:  make(map[int]int), priorityRPM: make(map[int]int),
		priorityMaxRetries: make(map[int]int),
	}
	if !p.strictAffinity && (routing.SessionAffinity || routing.ClaudeCodeSessionAffinity) {
		p.rebindOn = strings.ToLower(strings.TrimSpace(routing.SessionAffinityRebindOn))
		if len(routing.SessionAffinityRebindOnModels) > 0 {
			p.neverRebindModels = make(map[string]struct{}, len(routing.SessionAffinityRebindOnModels))
			for _, model := range routing.SessionAffinityRebindOnModels {
				if key := canonicalModelKey(model); key != "" {
					p.neverRebindModels[strings.ToLower(key)] = struct{}{}
				}
			}
		}
	}
	for _, rule := range routing.PriorityOverrides {
		if config.ExplicitServiceTierPolicy(rule.ServiceTierPolicy) {
			if p.priorityTiers == nil {
				p.priorityTiers = make(map[int]string)
			}
			p.priorityTiers[rule.Priority] = rule.ServiceTierPolicy
		}
		if rule.SessionAffinityCapacitySpillover != nil {
			p.prioritySpillover[rule.Priority] = *rule.SessionAffinityCapacitySpillover
			p.spilloverPossible = p.spilloverPossible || *rule.SessionAffinityCapacitySpillover
		}
		if rule.Queue != nil {
			p.priorityQueues[rule.Priority] = *rule.Queue
		}
		if rule.MaxRetryCredentials != nil {
			if _, exists := p.priorityMaxRetries[rule.Priority]; !exists {
				p.priorityMaxRetries[rule.Priority] = max(0, *rule.MaxRetryCredentials)
			}
		}
		if strategy, ok := schedulerStrategyFromName(rule.Strategy); ok && strings.TrimSpace(rule.Strategy) != "" {
			p.strategies[rule.Priority] = strategy
		}
		if rule.FillFirstRange != nil {
			p.priorityRange[rule.Priority] = normalizeFillFirstRangeValue(*rule.FillFirstRange)
		}
		if rule.FillFirstPerAuthRPM != nil {
			p.priorityRPM[rule.Priority] = normalizeFillFirstPerAuthRPMValue(*rule.FillFirstPerAuthRPM)
		}
	}
	return p
}

func routingPolicyFromContext(ctx context.Context) *routingRequestPolicy {
	if ctx == nil {
		return nil
	}
	p, _ := ctx.Value(routingRequestPolicyKey{}).(*routingRequestPolicy)
	return p
}

// WithRoutingPolicySnapshot preserves one logical request's choices across SDK
// attempts and handler bootstrap retries, including retry settings. It retains
// no credential pool or body.
func (m *Manager) WithRoutingPolicySnapshot(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if m == nil {
		return ctx
	}
	ctx = m.withRetrySettingsSnapshot(ctx)
	if p := routingPolicyFromContext(ctx); p != nil && p.manager == m {
		return m.withClientKeyPrioritySnapshot(ctx, p)
	}
	if p := m.routingPolicy.Load(); p != nil {
		ctx = context.WithValue(ctx, routingRequestPolicyKey{}, p)
		return m.withClientKeyPrioritySnapshot(ctx, p)
	}
	return ctx
}

func (m *Manager) selectionPolicy(contexts ...context.Context) *routingRequestPolicy {
	if m == nil {
		return nil
	}
	if len(contexts) > 0 {
		if p := routingPolicyFromContext(contexts[0]); p != nil && p.manager == m {
			return p
		}
	}
	return m.routingPolicy.Load()
}

func (m *Manager) selectorForContext(contexts ...context.Context) Selector {
	if p := m.selectionPolicy(contexts...); p != nil {
		if len(contexts) > 0 && sdkaccess.CredentialTargetAuthID(contexts[0]) != "" {
			// Explicit diagnostics must not follow or alter a normal session's binding.
			return baseSelector(p.selector)
		}
		return p.selector
	}
	return &RoundRobinSelector{}
}

func (p *routingRequestPolicy) strategyForPriority(priority int) schedulerStrategy {
	if value, ok := p.strategies[priority]; ok {
		return value
	}
	return p.strategy
}

func (p *routingRequestPolicy) rangeForPriority(priority int) int {
	if value, ok := p.priorityRange[priority]; ok {
		return value
	}
	return p.fillRange
}

func (p *routingRequestPolicy) rpmForPriority(priority int) int {
	if value, ok := p.priorityRPM[priority]; ok {
		return value
	}
	return p.fillRPM
}

// CodexIdentityPoliciesFromContext returns the logical request configuration snapshot.
func CodexIdentityPoliciesFromContext(ctx context.Context) *config.CodexIdentityPolicySet {
	if p := routingPolicyFromContext(ctx); p != nil {
		return p.codexIdentityPolicies
	}
	return nil
}

// ActiveCodexIdentityPolicies exposes the immutable compiled policy to read-only management previews.
func (m *Manager) ActiveCodexIdentityPolicies() *config.CodexIdentityPolicySet {
	if m == nil {
		return nil
	}
	if p := m.routingPolicy.Load(); p != nil {
		return p.codexIdentityPolicies
	}
	return nil
}
