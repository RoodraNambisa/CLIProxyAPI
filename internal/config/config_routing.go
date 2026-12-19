package config

import (
	"fmt"
	"strings"
	"time"
)

// RoutingSubscriptionOverride overrides request limits by provider, plan or credential
// within one credential priority. Credential rules override provider/plan rules.
type RoutingSubscriptionOverride struct {
	PerAuthConcurrency *int `yaml:"per-auth-concurrency,omitempty" json:"per-auth-concurrency,omitempty"`
	// Providers optionally limits this rule to exact runtime provider IDs.
	// An empty list matches every provider.
	Providers []string `yaml:"providers,omitempty" json:"providers,omitempty"`
	// PlanTypes matches normalized credential plan_type values. Empty matches all plans,
	// including credentials without plan metadata, when Providers or Credentials is specified.
	PlanTypes []string `yaml:"plan-types" json:"plan-types"`
	// Credentials matches exact auth IDs, stable short IDs or filenames. Empty matches all.
	Credentials []string `yaml:"credentials,omitempty" json:"credentials,omitempty"`
	// PerAuthRequestLimit optionally overrides the inherited per-auth request limit.
	// A non-nil zero value disables the generic request limit for matching credentials.
	PerAuthRequestLimit *int `yaml:"per-auth-request-limit,omitempty" json:"per-auth-request-limit,omitempty"`
	// PerAuthRequestWindowMinutes optionally overrides the inherited fixed-window size.
	PerAuthRequestWindowMinutes *int `yaml:"per-auth-request-window-minutes,omitempty" json:"per-auth-request-window-minutes,omitempty"`
}

// RoutingPriorityOverride overrides routing behavior for one credential priority.
type RoutingPriorityOverride struct {
	ServiceTierPolicy                string                 `yaml:"service-tier-policy,omitempty" json:"service-tier-policy,omitempty"`
	SessionAffinityCapacitySpillover *bool                  `yaml:"session-affinity-capacity-spillover,omitempty" json:"session-affinity-capacity-spillover,omitempty"`
	Codex                            *CodexIdentityOverride `yaml:"codex,omitempty" json:"codex,omitempty"`
	PerAuthConcurrency               *int                   `yaml:"per-auth-concurrency,omitempty" json:"per-auth-concurrency,omitempty"`
	Queue                            *AdmissionQueue        `yaml:"queue,omitempty" json:"queue,omitempty"`
	// Priority is the credential priority this rule applies to.
	Priority int `yaml:"priority" json:"priority"`
	// Strategy optionally overrides the global credential selection strategy.
	// Supported values: "round-robin", "fill-first", "random".
	Strategy string `yaml:"strategy,omitempty" json:"strategy,omitempty"`
	// MaxRetryCredentials optionally overrides the global per-round credential limit.
	// Set to 0 to try all available credentials in this priority.
	MaxRetryCredentials *int `yaml:"max-retry-credentials,omitempty" json:"max-retry-credentials,omitempty"`
	// FillFirstRange optionally overrides routing.fill-first-range for this priority.
	FillFirstRange *int `yaml:"fill-first-range,omitempty" json:"fill-first-range,omitempty"`
	// FillFirstPerAuthRPM optionally overrides routing.fill-first-per-auth-rpm for this priority.
	FillFirstPerAuthRPM *int `yaml:"fill-first-per-auth-rpm,omitempty" json:"fill-first-per-auth-rpm,omitempty"`
	// PerAuthRequestLimit optionally overrides routing.per-auth-request-limit for this priority.
	// A non-nil zero value disables the generic request limit for this priority.
	PerAuthRequestLimit *int `yaml:"per-auth-request-limit,omitempty" json:"per-auth-request-limit,omitempty"`
	// PerAuthRequestWindowMinutes optionally overrides routing.per-auth-request-window-minutes for this priority.
	PerAuthRequestWindowMinutes *int `yaml:"per-auth-request-window-minutes,omitempty" json:"per-auth-request-window-minutes,omitempty"`
	// SubscriptionOverrides optionally refines generic request limits by provider and plan type.
	SubscriptionOverrides []RoutingSubscriptionOverride `yaml:"subscription-overrides,omitempty" json:"subscription-overrides,omitempty"`
}

// RoutingCooldown exposes the client-facing response status independently
// of credential cooldown timers and upstream retry decisions.
type RoutingCooldown struct {
	StatusCode int `yaml:"status-code" json:"status-code"`
}

// RoutingConfig configures how credentials are selected for requests.
type RoutingConfig struct {
	Cooldown                         RoutingCooldown `yaml:"cooldown" json:"cooldown"`
	ServiceTierPolicy                string          `yaml:"service-tier-policy,omitempty" json:"service-tier-policy,omitempty"`
	SessionAffinityCapacitySpillover bool            `yaml:"session-affinity-capacity-spillover,omitempty" json:"session-affinity-capacity-spillover,omitempty"`
	PerAuthConcurrency               int             `yaml:"per-auth-concurrency" json:"per-auth-concurrency"`
	Queue                            AdmissionQueue  `yaml:"queue" json:"queue"`
	// Strategy selects the credential selection strategy.
	// Supported values: "round-robin" (default), "fill-first", "random".
	Strategy string `yaml:"strategy,omitempty" json:"strategy,omitempty"`

	// FillFirstRange groups credentials for fill-first routing; 1 preserves legacy fill-first.
	FillFirstRange int `yaml:"fill-first-range,omitempty" json:"fill-first-range,omitempty"`

	// FillFirstPerAuthRPM caps selected requests per auth per fixed minute for fill-first routing.
	FillFirstPerAuthRPM int `yaml:"fill-first-per-auth-rpm,omitempty" json:"fill-first-per-auth-rpm,omitempty"`

	// PerAuthRequestLimit caps selected requests per auth in a fixed window for all built-in strategies.
	PerAuthRequestLimit int `yaml:"per-auth-request-limit" json:"per-auth-request-limit,omitempty"`

	// PerAuthRequestWindowMinutes configures the fixed request-limit window in minutes.
	PerAuthRequestWindowMinutes int `yaml:"per-auth-request-window-minutes,omitempty" json:"per-auth-request-window-minutes,omitempty"`

	// PriorityOverrides customizes routing behavior for specific credential priorities.
	PriorityOverrides []RoutingPriorityOverride `yaml:"priority-overrides,omitempty" json:"priority-overrides,omitempty"`

	// ClaudeCodeSessionAffinity enables session-sticky routing for Claude Code clients.
	// When enabled, requests with the same session ID (extracted from metadata.user_id)
	// are routed to the same auth credential when available.
	// Deprecated: Use SessionAffinity instead for universal session support.
	ClaudeCodeSessionAffinity bool `yaml:"claude-code-session-affinity,omitempty" json:"claude-code-session-affinity,omitempty"`

	// SessionAffinity enables universal session-sticky routing for all clients.
	// Session IDs are extracted from multiple sources:
	// metadata.user_id, X-Session-ID, Session-Id/Session_id, X-Client-Request-Id,
	// conversation_id, prompt_cache_key, or message hash.
	SessionAffinity bool `yaml:"session-affinity,omitempty" json:"session-affinity,omitempty"`

	// SessionAffinityUseHistory permits message hashes and LCP inference when
	// explicit identities are absent. Nil preserves the existing default: true.
	// Disabling it leaves explicit identity and transport bindings unchanged.
	SessionAffinityUseHistory *bool `yaml:"session-affinity-use-history,omitempty" json:"session-affinity-use-history,omitempty"`

	// SessionAffinityAcrossPriorities keeps an eligible existing binding when a
	// higher-priority credential recovers. Requires session affinity; default false.
	// Hot reload affects new requests, not an in-flight routing policy.
	SessionAffinityAcrossPriorities bool `yaml:"session-affinity-across-priorities" json:"session-affinity-across-priorities"`

	// SessionAffinitySubagents permits explicit child/fork parent credential
	// inheritance within a trusted caller scope. Requires SessionAffinity;
	// default false. Hot reload affects new requests only.
	SessionAffinitySubagents bool `yaml:"session-affinity-subagents" json:"session-affinity-subagents"`

	// SessionAffinityLCP uses bounded conversation prefixes as credential
	// preferences when reliable client identities are absent. Requires
	// SessionAffinity and enabled history inference; default false.
	// Hot reload affects new requests only.
	SessionAffinityLCP bool `yaml:"session-affinity-lcp" json:"session-affinity-lcp"`

	// SessionAffinityFailover controls whether a session may move to another credential
	// when the bound credential is unavailable or the request fails. Defaults to true.
	SessionAffinityFailover *bool `yaml:"session-affinity-failover,omitempty" json:"session-affinity-failover,omitempty"`

	// SessionAffinityRebindOn controls failover of an existing binding.
	SessionAffinityRebindOn       string   `yaml:"session-affinity-rebind-on,omitempty" json:"session-affinity-rebind-on,omitempty"`
	SessionAffinityRebindOnModels []string `yaml:"session-affinity-rebind-on-models,omitempty" json:"session-affinity-rebind-on-models,omitempty"`

	// SessionAffinityTTL specifies how long session-to-auth bindings are retained.
	// Default: 1h. Accepts duration strings like "30m", "1h", "2h30m".
	SessionAffinityTTL string `yaml:"session-affinity-ttl,omitempty" json:"session-affinity-ttl,omitempty"`
}

// SessionAffinityHistoryEnabled resolves the backwards-compatible history policy.
func (cfg RoutingConfig) SessionAffinityHistoryEnabled() bool {
	return cfg.SessionAffinityUseHistory == nil || *cfg.SessionAffinityUseHistory
}

// NormalizeRoutingStrategy returns the canonical routing strategy name.
func NormalizeRoutingStrategy(strategy string) (string, bool) {
	normalized := strings.ToLower(strings.TrimSpace(strategy))
	switch normalized {
	case "", "round-robin", "roundrobin", "rr":
		return "round-robin", true
	case "fill-first", "fillfirst", "ff":
		return "fill-first", true
	case "random", "rand", "r":
		return "random", true
	case "weighted-round-robin", "weightedroundrobin", "wrr":
		return "weighted-round-robin", true
	default:
		return "", false
	}
}

// NormalizeFillFirstRange returns a valid fill-first grouping size.
func NormalizeFillFirstRange(value int) int {
	if value < 1 {
		return 1
	}
	return value
}

// NormalizeFillFirstPerAuthRPM returns a valid per-auth RPM fill limit.
func NormalizeFillFirstPerAuthRPM(value int) int {
	if value < 0 {
		return 0
	}
	return value
}

// NormalizePerAuthRequestLimit returns a valid generic per-auth request limit.
func NormalizePerAuthRequestLimit(value int) int {
	if value < 0 {
		return 0
	}
	return value
}

// NormalizePerAuthRequestWindowMinutes returns a valid fixed-window size.
func NormalizePerAuthRequestWindowMinutes(value int) int {
	if value < 1 {
		return 1
	}
	maxWindowMinutes := int(^uint(0)>>1) / 60
	maxDurationMinutes := int(time.Duration(1<<63-1) / time.Minute)
	if maxWindowMinutes > maxDurationMinutes {
		maxWindowMinutes = maxDurationMinutes
	}
	if value > maxWindowMinutes {
		return maxWindowMinutes
	}
	return value
}

// NormalizeRoutingPlanType canonicalizes subscription values used by routing rules.
func NormalizeRoutingPlanType(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	if value == "" {
		return ""
	}
	compact := strings.NewReplacer("-", "", "_", "", " ", "").Replace(value)
	switch compact {
	case "chatgptfreeplan":
		return "free"
	case "chatgptplusplan":
		return "plus"
	case "chatgptproplan":
		return "pro"
	case "chatgptteamplan", "chatgptbusinessplan", "selfservebusiness", "selfservebusinessusagebased":
		return "team"
	case "chatgptenterpriseplan":
		return "enterprise"
	default:
		return value
	}
}

func normalizeRoutingPlanTypes(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		normalized := NormalizeRoutingPlanType(value)
		if normalized == "" {
			continue
		}
		if _, exists := seen[normalized]; exists {
			continue
		}
		seen[normalized] = struct{}{}
		out = append(out, normalized)
	}
	return out
}

func routingStringScopesOverlap(left, right []string) bool {
	if len(left) == 0 || len(right) == 0 {
		return true
	}
	rightSet := make(map[string]struct{}, len(right))
	for _, provider := range right {
		rightSet[provider] = struct{}{}
	}
	for _, provider := range left {
		if _, ok := rightSet[provider]; ok {
			return true
		}
	}
	return false
}

func normalizeRoutingSubscriptionOverrides(priorityIndex, priority int, overrides []RoutingSubscriptionOverride) ([]RoutingSubscriptionOverride, error) {
	if len(overrides) == 0 {
		return nil, nil
	}
	out := make([]RoutingSubscriptionOverride, 0, len(overrides))
	for index, override := range overrides {
		providers := normalizeStringListLower(override.Providers)
		planTypes := normalizeRoutingPlanTypes(override.PlanTypes)
		credentials, err := normalizeRoutingCredentials(override.Credentials)
		if err != nil {
			return nil, fmt.Errorf("routing.priority-overrides[%d].subscription-overrides[%d].credentials: %w", priorityIndex, index, err)
		}
		if len(planTypes) == 0 && len(providers) == 0 && len(credentials) == 0 {
			return nil, fmt.Errorf("routing.priority-overrides[%d] (priority %d).subscription-overrides[%d].plan-types: at least one provider, plan type or credential is required", priorityIndex, priority, index)
		}
		if override.PerAuthRequestLimit == nil && override.PerAuthRequestWindowMinutes == nil && override.PerAuthConcurrency == nil {
			return nil, fmt.Errorf("routing.priority-overrides[%d] (priority %d).subscription-overrides[%d]: at least one request limit field is required", priorityIndex, priority, index)
		}

		var perAuthRequestLimit *int
		if override.PerAuthRequestLimit != nil {
			value := NormalizePerAuthRequestLimit(*override.PerAuthRequestLimit)
			perAuthRequestLimit = &value
		}
		var perAuthRequestWindowMinutes *int
		if override.PerAuthRequestWindowMinutes != nil {
			value := NormalizePerAuthRequestWindowMinutes(*override.PerAuthRequestWindowMinutes)
			perAuthRequestWindowMinutes = &value
		}

		for previousIndex, previous := range out {
			// Generic and credential-specific rules are distinct inheritance layers.
			if (len(previous.Credentials) == 0) != (len(credentials) == 0) || !routingStringScopesOverlap(previous.Credentials, credentials) {
				continue
			}
			if !routingStringScopesOverlap(previous.Providers, providers) {
				continue
			}
			if len(previous.PlanTypes) == 0 || len(planTypes) == 0 {
				return nil, fmt.Errorf("routing.priority-overrides[%d] (priority %d).subscription-overrides: all-plan provider scope overlaps in rules %d and %d", priorityIndex, priority, previousIndex, index)
			}
			previousPlans := make(map[string]struct{}, len(previous.PlanTypes))
			for _, planType := range previous.PlanTypes {
				previousPlans[planType] = struct{}{}
			}
			for _, planType := range planTypes {
				if _, duplicate := previousPlans[planType]; duplicate {
					return nil, fmt.Errorf("routing.priority-overrides[%d] (priority %d).subscription-overrides: plan type %q has overlapping provider scopes in rules %d and %d", priorityIndex, priority, planType, previousIndex, index)
				}
			}
		}

		out = append(out, RoutingSubscriptionOverride{
			PerAuthConcurrency:          override.PerAuthConcurrency,
			Providers:                   providers,
			PlanTypes:                   planTypes,
			Credentials:                 credentials,
			PerAuthRequestLimit:         perAuthRequestLimit,
			PerAuthRequestWindowMinutes: perAuthRequestWindowMinutes,
		})
	}
	return out, nil
}

// NormalizeRoutingPriorityOverrides validates and canonicalizes per-priority routing overrides.
func NormalizeRoutingPriorityOverrides(overrides []RoutingPriorityOverride) ([]RoutingPriorityOverride, error) {
	if len(overrides) == 0 {
		return nil, nil
	}
	seen := make(map[int]struct{}, len(overrides))
	out := make([]RoutingPriorityOverride, 0, len(overrides))
	for overrideIndex, override := range overrides {
		if _, ok := seen[override.Priority]; ok {
			return nil, fmt.Errorf("routing.priority-overrides: duplicate priority %d", override.Priority)
		}
		seen[override.Priority] = struct{}{}
		override.Codex = override.Codex.Clone()
		if err := override.Codex.Validate(); err != nil {
			return nil, fmt.Errorf("routing.priority-overrides[%d].codex: %w", overrideIndex, err)
		}

		strategy := strings.TrimSpace(override.Strategy)
		if strategy != "" {
			normalized, ok := NormalizeRoutingStrategy(strategy)
			if !ok {
				return nil, fmt.Errorf("routing.priority-overrides[%d].strategy: invalid strategy %q", override.Priority, override.Strategy)
			}
			strategy = normalized
		}

		var maxRetryCredentials *int
		if override.MaxRetryCredentials != nil {
			value := *override.MaxRetryCredentials
			if value < 0 {
				value = 0
			}
			maxRetryCredentials = &value
		}
		var fillFirstRange *int
		if override.FillFirstRange != nil {
			value := NormalizeFillFirstRange(*override.FillFirstRange)
			fillFirstRange = &value
		}
		var fillFirstPerAuthRPM *int
		if override.FillFirstPerAuthRPM != nil {
			value := NormalizeFillFirstPerAuthRPM(*override.FillFirstPerAuthRPM)
			fillFirstPerAuthRPM = &value
		}
		var perAuthRequestLimit *int
		if override.PerAuthRequestLimit != nil {
			value := NormalizePerAuthRequestLimit(*override.PerAuthRequestLimit)
			perAuthRequestLimit = &value
		}
		var perAuthRequestWindowMinutes *int
		if override.PerAuthRequestWindowMinutes != nil {
			value := NormalizePerAuthRequestWindowMinutes(*override.PerAuthRequestWindowMinutes)
			perAuthRequestWindowMinutes = &value
		}
		subscriptionOverrides, errSubscriptionOverrides := normalizeRoutingSubscriptionOverrides(overrideIndex, override.Priority, override.SubscriptionOverrides)
		if errSubscriptionOverrides != nil {
			return nil, errSubscriptionOverrides
		}

		if !ValidServiceTierPolicy(override.ServiceTierPolicy) {
			return nil, fmt.Errorf("priority %d: invalid service-tier-policy", override.Priority)
		}
		out = append(out, RoutingPriorityOverride{
			ServiceTierPolicy:                override.ServiceTierPolicy,
			SessionAffinityCapacitySpillover: override.SessionAffinityCapacitySpillover,
			Codex:                            override.Codex,
			PerAuthConcurrency:               override.PerAuthConcurrency, Queue: override.Queue,
			Priority:                    override.Priority,
			Strategy:                    strategy,
			MaxRetryCredentials:         maxRetryCredentials,
			FillFirstRange:              fillFirstRange,
			FillFirstPerAuthRPM:         fillFirstPerAuthRPM,
			PerAuthRequestLimit:         perAuthRequestLimit,
			PerAuthRequestWindowMinutes: perAuthRequestWindowMinutes,
			SubscriptionOverrides:       subscriptionOverrides,
		})
	}
	return out, nil
}

func routingStrategyForFillFirstControl(strategy string) string {
	strategy = strings.TrimSpace(strategy)
	if normalized, ok := NormalizeRoutingStrategy(strategy); ok {
		return normalized
	}
	return strings.ToLower(strategy)
}

// NormalizeRoutingConfig validates and canonicalizes routing configuration.
func NormalizeRoutingConfig(routing RoutingConfig) (RoutingConfig, error) {
	if err := ValidateCooldownStatusCode(routing.Cooldown.StatusCode); err != nil {
		return routing, err
	}
	if !ValidServiceTierPolicy(routing.ServiceTierPolicy) {
		return routing, fmt.Errorf("invalid routing.service-tier-policy")
	}
	routing.SessionAffinityRebindOn = strings.ToLower(strings.TrimSpace(routing.SessionAffinityRebindOn))
	switch routing.SessionAffinityRebindOn {
	case "", "any", "quota", "never":
	default:
		return routing, fmt.Errorf("routing.session-affinity-rebind-on must be any, quota or never")
	}
	for _, model := range routing.SessionAffinityRebindOnModels {
		if strings.TrimSpace(model) == "" {
			return routing, fmt.Errorf("routing.session-affinity-rebind-on-models contains an empty model")
		}
	}
	routing.FillFirstRange = NormalizeFillFirstRange(routing.FillFirstRange)
	routing.FillFirstPerAuthRPM = NormalizeFillFirstPerAuthRPM(routing.FillFirstPerAuthRPM)
	routing.PerAuthRequestLimit = NormalizePerAuthRequestLimit(routing.PerAuthRequestLimit)
	routing.PerAuthRequestWindowMinutes = NormalizePerAuthRequestWindowMinutes(routing.PerAuthRequestWindowMinutes)
	normalized, err := NormalizeRoutingPriorityOverrides(routing.PriorityOverrides)
	if err != nil {
		return routing, err
	}
	routing.PriorityOverrides = normalized
	if err := ValidateRoutingFillFirstControls(routing); err != nil {
		return routing, err
	}
	return routing, nil
}

// ValidateRoutingFillFirstControls enforces mutually exclusive fill-first controls.
func ValidateRoutingFillFirstControls(routing RoutingConfig) error {
	globalStrategy := routingStrategyForFillFirstControl(routing.Strategy)
	if globalStrategy == "fill-first" && NormalizeFillFirstRange(routing.FillFirstRange) > 1 && NormalizeFillFirstPerAuthRPM(routing.FillFirstPerAuthRPM) > 0 {
		return fmt.Errorf("routing.fill-first-range and routing.fill-first-per-auth-rpm are mutually exclusive for fill-first strategy")
	}
	for _, override := range routing.PriorityOverrides {
		strategy := globalStrategy
		if strings.TrimSpace(override.Strategy) != "" {
			strategy = routingStrategyForFillFirstControl(override.Strategy)
		}
		if strategy != "fill-first" {
			continue
		}
		fillFirstRange := NormalizeFillFirstRange(routing.FillFirstRange)
		if override.FillFirstRange != nil {
			fillFirstRange = NormalizeFillFirstRange(*override.FillFirstRange)
		}
		fillFirstPerAuthRPM := NormalizeFillFirstPerAuthRPM(routing.FillFirstPerAuthRPM)
		if override.FillFirstPerAuthRPM != nil {
			fillFirstPerAuthRPM = NormalizeFillFirstPerAuthRPM(*override.FillFirstPerAuthRPM)
		}
		if fillFirstRange > 1 && fillFirstPerAuthRPM > 0 {
			return fmt.Errorf("routing.priority-overrides[%d]: fill-first-range and fill-first-per-auth-rpm are mutually exclusive for fill-first strategy", override.Priority)
		}
	}
	return nil
}

// NormalizeRouting validates and stores routing configuration.
func (cfg *Config) NormalizeRouting() error {
	if cfg == nil {
		return nil
	}
	normalized, err := NormalizeRoutingConfig(cfg.Routing)
	if err != nil {
		return err
	}
	cfg.Routing = normalized
	return nil
}

// NormalizeRoutingPriorityOverrides validates and stores per-priority routing overrides.
func (cfg *Config) NormalizeRoutingPriorityOverrides() error {
	return cfg.NormalizeRouting()
}
