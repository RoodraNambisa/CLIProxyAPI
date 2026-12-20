package auth

import (
	"strings"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// selectorStrategy maps a selector implementation to the scheduler semantics it should emulate.
func selectorStrategy(selector Selector) schedulerStrategy {
	selector = baseSelector(selector)
	switch selector.(type) {
	case *FillFirstSelector:
		return schedulerStrategyFillFirst
	case *RandomSelector:
		return schedulerStrategyRandom
	case *WeightedRoundRobinSelector:
		return schedulerStrategyWeightedRoundRobin
	case nil, *RoundRobinSelector:
		return schedulerStrategyRoundRobin
	default:
		return schedulerStrategyCustom
	}
}

func baseSelector(selector Selector) Selector {
	if sessionSelector, ok := selector.(*SessionAffinitySelector); ok && sessionSelector != nil {
		return sessionSelector.fallback
	}
	return selector
}

func fillFirstRangeFromSelector(selector Selector) int {
	selector = baseSelector(selector)
	if selector, ok := selector.(*FillFirstSelector); ok && selector != nil {
		return normalizeFillFirstRangeValue(selector.Range)
	}
	return 1
}

func schedulerStrategyFromName(strategy string) (schedulerStrategy, bool) {
	normalized, ok := internalconfig.NormalizeRoutingStrategy(strategy)
	if !ok {
		return schedulerStrategyRoundRobin, false
	}
	switch normalized {
	case "fill-first":
		return schedulerStrategyFillFirst, true
	case "random":
		return schedulerStrategyRandom, true
	case "weighted-round-robin":
		return schedulerStrategyWeightedRoundRobin, true
	default:
		return schedulerStrategyRoundRobin, true
	}
}

func (s *authScheduler) setRoutingPriorityOverrides(overrides []internalconfig.RoutingPriorityOverride) {
	s.setRoutingConfig(internalconfig.RoutingConfig{FillFirstRange: 1, PriorityOverrides: overrides})
}

func (s *authScheduler) setRoutingConfig(routing internalconfig.RoutingConfig) {
	if s == nil {
		return
	}
	concurrencies := make(map[int]int, len(routing.PriorityOverrides))
	for _, override := range routing.PriorityOverrides {
		if override.PerAuthConcurrency != nil {
			concurrencies[override.Priority] = *override.PerAuthConcurrency
		}
	}
	rules := make(map[int]schedulerStrategy, len(routing.PriorityOverrides))
	ranges := make(map[int]int, len(routing.PriorityOverrides))
	rpms := make(map[int]int, len(routing.PriorityOverrides))
	requestLimits := make(map[int]int, len(routing.PriorityOverrides))
	requestWindows := make(map[int]int, len(routing.PriorityOverrides))
	s.mu.RLock()
	previousSubscriptions := s.prioritySubscriptionRules
	s.mu.RUnlock()
	subscriptionRules := make(map[int]*subscriptionIndex, len(routing.PriorityOverrides))
	for _, override := range routing.PriorityOverrides {
		if len(override.SubscriptionOverrides) > 0 {
			subscriptionRules[override.Priority] = previousSubscriptions[override.Priority].withRules(override.SubscriptionOverrides)
		}
		if strings.TrimSpace(override.Strategy) == "" {
			if override.FillFirstRange != nil {
				ranges[override.Priority] = normalizeFillFirstRangeValue(*override.FillFirstRange)
			}
			if override.FillFirstPerAuthRPM != nil {
				rpms[override.Priority] = normalizeFillFirstPerAuthRPMValue(*override.FillFirstPerAuthRPM)
			}
			if override.PerAuthRequestLimit != nil {
				requestLimits[override.Priority] = internalconfig.NormalizePerAuthRequestLimit(*override.PerAuthRequestLimit)
			}
			if override.PerAuthRequestWindowMinutes != nil {
				requestWindows[override.Priority] = internalconfig.NormalizePerAuthRequestWindowMinutes(*override.PerAuthRequestWindowMinutes)
			}
			continue
		}
		if strategy, ok := schedulerStrategyFromName(override.Strategy); ok {
			rules[override.Priority] = strategy
		}
		if override.FillFirstRange != nil {
			ranges[override.Priority] = normalizeFillFirstRangeValue(*override.FillFirstRange)
		}
		if override.FillFirstPerAuthRPM != nil {
			rpms[override.Priority] = normalizeFillFirstPerAuthRPMValue(*override.FillFirstPerAuthRPM)
		}
		if override.PerAuthRequestLimit != nil {
			requestLimits[override.Priority] = internalconfig.NormalizePerAuthRequestLimit(*override.PerAuthRequestLimit)
		}
		if override.PerAuthRequestWindowMinutes != nil {
			requestWindows[override.Priority] = internalconfig.NormalizePerAuthRequestWindowMinutes(*override.PerAuthRequestWindowMinutes)
		}
	}
	globalRequestLimit := internalconfig.NormalizePerAuthRequestLimit(routing.PerAuthRequestLimit)
	globalRequestWindow := internalconfig.NormalizePerAuthRequestWindowMinutes(routing.PerAuthRequestWindowMinutes)
	s.mu.Lock()
	resetRequestLimiter := s.globalConcurrency != routing.PerAuthConcurrency || !equalIntMap(s.priorityConcurrency, concurrencies) || s.globalPerAuthRequestLimit != globalRequestLimit ||
		s.globalRequestWindow != globalRequestWindow ||
		!equalIntMap(s.priorityRequestLimits, requestLimits) ||
		!equalIntMap(s.priorityRequestWindows, requestWindows) ||
		!equalSubscriptionIndexes(s.prioritySubscriptionRules, subscriptionRules, previousSubscriptions)
	s.globalFillFirstRange = normalizeFillFirstRangeValue(routing.FillFirstRange)
	s.globalFillFirstPerAuthRPM = normalizeFillFirstPerAuthRPMValue(routing.FillFirstPerAuthRPM)
	s.globalConcurrency = routing.PerAuthConcurrency
	s.priorityConcurrency = concurrencies
	s.globalPerAuthRequestLimit = globalRequestLimit
	s.globalRequestWindow = globalRequestWindow
	s.priorityRules = rules
	s.priorityFillFirstRanges = ranges
	s.priorityFillFirstRPMs = rpms
	s.priorityRequestLimits = requestLimits
	s.priorityRequestWindows = requestWindows
	s.prioritySubscriptionRules = subscriptionRules
	if resetRequestLimiter && s.requestLimiter != nil {
		s.requestLimitGeneration++
		if s.requestLimitGeneration == 0 {
			s.requestLimitGeneration = 1
		}
		s.requestLimiter.reset(s.requestLimitGeneration)
	}
	s.mu.Unlock()
}

func equalIntMap(left, right map[int]int) bool {
	if len(left) != len(right) {
		return false
	}
	for key, value := range left {
		if rightValue, ok := right[key]; !ok || rightValue != value {
			return false
		}
	}
	return true
}

func (s *authScheduler) strategyForPriorityLocked(priority int) schedulerStrategy {
	if s == nil {
		return schedulerStrategyRoundRobin
	}
	if strategy, ok := s.priorityRules[priority]; ok {
		return strategy
	}
	return s.strategy
}

func (s *authScheduler) fillFirstRangeForPriorityLocked(priority int) int {
	if s == nil {
		return 1
	}
	if value, ok := s.priorityFillFirstRanges[priority]; ok {
		return normalizeFillFirstRangeValue(value)
	}
	return normalizeFillFirstRangeValue(s.globalFillFirstRange)
}

func (s *authScheduler) fillFirstPerAuthRPMForPriorityLocked(priority int) int {
	if s == nil {
		return 0
	}
	if value, ok := s.priorityFillFirstRPMs[priority]; ok {
		return normalizeFillFirstPerAuthRPMValue(value)
	}
	return normalizeFillFirstPerAuthRPMValue(s.globalFillFirstPerAuthRPM)
}

func (s *authScheduler) requestLimitPolicyForPriorityLocked(priority int) authRequestLimitPolicy {
	if s == nil {
		return normalizeAuthRequestLimitPolicy(authRequestLimitPolicy{})
	}
	policy := authRequestLimitPolicy{concurrency: s.globalConcurrency, priority: priority,
		limit:         s.globalPerAuthRequestLimit,
		windowMinutes: s.globalRequestWindow,
		generation:    s.requestLimitGeneration,
	}
	if value, ok := s.priorityConcurrency[priority]; ok {
		policy.concurrency = value
	}
	if value, ok := s.priorityRequestLimits[priority]; ok {
		policy.limit = value
	}
	if value, ok := s.priorityRequestWindows[priority]; ok {
		policy.windowMinutes = value
	}
	return normalizeAuthRequestLimitPolicy(policy)
}

func (s *authScheduler) requestLimitPolicyForPriority(priority int) authRequestLimitPolicy {
	if s == nil {
		return normalizeAuthRequestLimitPolicy(authRequestLimitPolicy{})
	}
	s.mu.RLock()
	policy := s.requestLimitPolicyForPriorityLocked(priority)
	s.mu.RUnlock()
	return policy
}

func (s *authScheduler) requestLimitPolicyForAuthLocked(auth *Auth) authRequestLimitPolicy {
	policy, _ := s.resolveRequestLimitsLocked(auth, authPriority(auth))
	return policy
}

// resolveRequestLimitsLocked resolves policy and source positions from one snapshot.
func (s *authScheduler) resolveRequestLimitsLocked(auth *Auth, priority int) (authRequestLimitPolicy, [2]int) {
	policy := s.requestLimitPolicyForPriorityLocked(priority)
	index := s.prioritySubscriptionRules[priority]
	if index == nil {
		return policy, [2]int{-1, -1}
	}
	matches := index.match(auth)
	return applyRoutingSubscriptionRequestLimitPolicy(policy, index.rules, matches), matches
}

func (s *authScheduler) requestLimitPolicyForAuth(auth *Auth) authRequestLimitPolicy {
	if s == nil {
		return normalizeAuthRequestLimitPolicy(authRequestLimitPolicy{})
	}
	s.mu.RLock()
	policy := s.requestLimitPolicyForAuthLocked(auth)
	s.mu.RUnlock()
	return policy
}
