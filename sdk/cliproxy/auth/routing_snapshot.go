package auth

import (
	"context"
	"crypto/sha256"
	"strings"
	"weak"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/cache"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
)

// policyOwner identifies the publishing manager without extending its lifetime.
// Only a control frame needs live access. A retired owner must fail closed.
type policyOwner struct {
	live    weak.Pointer[Manager]
	aliases cache.CodexIdentityAliases
}

// CodexAliasesFromContext shares the request's routing owner across transports,
// selector refreshes and retries. Unmanaged executors use their own store.
func CodexAliasesFromContext(ctx context.Context) *cache.CodexIdentityAliases {
	if p := routingPolicyFromContext(ctx); p != nil && p.owner != nil {
		return &p.owner.aliases
	}
	return nil
}

// routingRequestPolicy freezes selection choices, not credential availability or
// limiter generations. Retired instances and current capacity remain authoritative.
type routingRequestPolicy struct {
	owner *policyOwner
	providerPolicy
	outcomePolicy
	serviceTier        string
	priorityTiers      map[int]string
	capacitySpillover  bool
	spilloverPossible  bool
	prioritySpillover  map[int]bool
	queue              config.AdmissionQueue
	priorityQueues     map[int]config.AdmissionQueue
	selector           Selector
	strategy           schedulerStrategy
	strategies         map[int]schedulerStrategy
	fillRange          int
	fillRPM            int
	priorityRange      map[int]int
	priorityRPM        map[int]int
	priorityMaxRetries map[int]int
	strictAffinity     bool
	rebindOn           string
	neverRebindModels  map[string]struct{}
}

// providerPolicy changes with the configuration, independently of a selector swap.
type providerPolicy struct {
	commercialMode            bool
	observeCodexQuota         bool
	codexQuotaAutoDisable     config.CodexQuotaAutoDisableConfig
	codexOptimizeMultiAgentV2 bool
	codexIdentityPolicies     *config.CodexIdentityPolicySet
	channelTiers              map[string]channelTierPolicy
	oauthErrorRules           map[string]*config.CompiledRequestScopedErrors
	clientKeyPriorities       map[[sha256.Size]byte]clientKeyPriorityPolicy
	responseModelRewrite      config.ResponseModelRewriteConfig
	codexResponseGuard        config.CodexResponseGuardConfig
}

func compileProviderPolicy(cfg *config.Config) providerPolicy {
	// ValidateRoutingSnapshot has already checked the expressions.
	oauthErrorRules, _ := cfg.CompileOAuthRequestScopedErrors()
	return providerPolicy{
		commercialMode:            cfg.CommercialMode,
		observeCodexQuota:         cfg.Codex.ObserveQuota,
		codexQuotaAutoDisable:     cloneCodexQuotaAutoDisable(cfg.Codex.QuotaAutoDisable),
		codexOptimizeMultiAgentV2: cfg.Codex.OptimizeMultiAgentV2,
		codexIdentityPolicies:     config.CompileCodexIdentityPolicies(cfg),
		channelTiers:              compileChannelTiers(cfg),
		oauthErrorRules:           oauthErrorRules,
		clientKeyPriorities:       compileClientKeyPriorities(cfg),
		responseModelRewrite:      cloneResponseModelRewrite(cfg.ResponseModelRewrite),
		codexResponseGuard:        cfg.Codex.ResponseGuard.Clone(),
	}
}

func (m *Manager) policyForSelector(selector Selector, routing config.RoutingConfig) *routingRequestPolicy {
	p := newRoutingRequestPolicy(selector, routing)
	if previous := m.routingPolicy.Load(); previous != nil {
		p.owner = previous.owner
		p.providerPolicy = previous.providerPolicy
		p.outcomePolicy = previous.outcomePolicy
	} else {
		p.owner = &policyOwner{live: weak.Make(m)}
		p.outcomePolicy = compileOutcomePolicy(nil, retrySettingsSnapshot{})
	}
	return p
}

// Only unconfigured SDK managers inherit the legacy process default.
// Once captured, even a legacy request keeps its initial choice.
func (p *routingRequestPolicy) withLegacyDefaults() *routingRequestPolicy {
	if p == nil || p.configured {
		return p
	}
	if disabled := quotaCooldownDisabled.Load(); disabled != p.cooldownRules.disabled {
		current := *p
		current.cooldownRules.disabled = disabled
		return &current
	}
	return p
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

func newRoutingRequestPolicy(selector Selector, routing config.RoutingConfig) *routingRequestPolicy {
	p := &routingRequestPolicy{
		serviceTier: routing.ServiceTierPolicy,
		selector:    selector, strategy: selectorStrategy(selector),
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
	p := m.selectionPolicy(ctx)
	if p == nil {
		return ctx
	}
	if routingPolicyFromContext(ctx) != p {
		ctx = context.WithValue(ctx, routingRequestPolicyKey{}, p)
	}
	return withClientKeyPrioritySnapshot(ctx, p)
}

func (m *Manager) selectionPolicy(contexts ...context.Context) *routingRequestPolicy {
	if m == nil {
		return nil
	}
	current := m.routingPolicy.Load()
	if len(contexts) > 0 && current != nil {
		if p := routingPolicyFromContext(contexts[0]); p != nil && p.owner == current.owner {
			return p
		}
	}
	return current.withLegacyDefaults()
}

func (m *Manager) selectorForContext(contexts ...context.Context) Selector {
	return m.selectionPolicy(contexts...).requestSelector(contexts...)
}

func (p *routingRequestPolicy) requestSelector(contexts ...context.Context) Selector {
	if p != nil {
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
