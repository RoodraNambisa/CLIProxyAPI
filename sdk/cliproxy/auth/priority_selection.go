package auth

import (
	"context"
	"sync"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// prioritySelection owns no credential state. A request may retain its
// selector rules while admission still checks live limits on every pick.
type prioritySelection struct {
	policy   *routingRequestPolicy
	selector Selector
	pool     *prioritySelectorCache
}

func (m *Manager) prioritySelection(ctx context.Context) prioritySelection {
	policy := m.priorityPolicy(ctx)
	return prioritySelection{policy: policy, selector: policy.requestSelector(ctx), pool: &m.prioritySelectors}
}

func (m *Manager) priorityPolicy(contexts ...context.Context) *routingRequestPolicy {
	if policy := m.selectionPolicy(contexts...); policy != nil {
		return policy
	}
	// Only an uninitialized SDK manager needs this path.
	var routing internalconfig.RoutingConfig
	if cfg := m.currentConfig(); cfg != nil {
		routing = cfg.Routing
	}
	return newRoutingRequestPolicy(&RoundRobinSelector{}, routing)
}

func (p prioritySelection) forAvailable(available []*Auth) (Selector, bool) {
	if len(available) == 0 {
		return nil, false
	}
	priority := authPriority(available[0])
	strategy, override := p.policy.strategies[priority]
	if !override {
		strategy = selectorStrategy(p.selector)
	}
	size := 1
	if strategy == schedulerStrategyFillFirst {
		size = p.policy.rangeForPriority(priority)
		if p.policy.rpmForPriority(priority) > 0 || !override && size <= 1 {
			return nil, false
		}
	} else if !override {
		return nil, false
	}
	return p.pool.choose(p.selector, priority, strategy, size), true
}

func (p prioritySelection) pick(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, available []*Auth, accept func(*Auth) bool) (*Auth, error) {
	if len(available) == 0 {
		return nil, &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	pick := func(selector Selector) (*Auth, error) {
		candidates := available
		if model == "" && isBuiltInSelector(selector) {
			candidates = preparedAuthsForEmptyModelSelection(available)
		}
		if weighted, ok := selector.(*WeightedRoundRobinSelector); ok {
			return weighted.pickAccepted(ctx, provider, model, opts, candidates, accept)
		}
		return selector.Pick(ctx, provider, model, opts, candidates)
	}
	if selector, ok := p.selector.(*SessionAffinitySelector); ok && selector != nil {
		fallback, hasOverride := p.forAvailable(available)
		if !hasOverride {
			fallback = selector.fallback
		}
		selected, _, err := selector.pickWithPreparedFallbackDeferredBinding(ctx, provider, model, opts, available, func() (*Auth, error) {
			return pick(fallback)
		})
		return selected, err
	}
	if !isBuiltInSelector(p.selector) {
		return pick(p.selector)
	}
	selector, hasOverride := p.forAvailable(available)
	if !hasOverride {
		selector = p.selector
	}
	return pick(selector)
}

type prioritySelectorCache struct{ entries sync.Map }
type prioritySelectorKey struct {
	priority  int
	strategy  schedulerStrategy
	fillRange int
}

func (c *prioritySelectorCache) choose(selected Selector, priority int, strategy schedulerStrategy, fillFirstRange int) Selector {
	fillFirstRange = normalizeFillFirstRangeValue(fillFirstRange)
	base := baseSelector(selected)
	if selectorStrategy(base) == strategy && (strategy != schedulerStrategyFillFirst || fillFirstRangeFromSelector(base) == fillFirstRange) {
		return base
	}
	key := prioritySelectorKey{priority, strategy, fillFirstRange}
	if cached, ok := c.entries.Load(key); ok {
		if selector, okSelector := cached.(Selector); okSelector && selector != nil {
			return selector
		}
	}
	var selector Selector
	switch strategy {
	case schedulerStrategyFillFirst:
		selector = &FillFirstSelector{Range: fillFirstRange}
	case schedulerStrategyRandom:
		selector = &RandomSelector{}
	case schedulerStrategyWeightedRoundRobin:
		selector = &WeightedRoundRobinSelector{}
	default:
		selector = &RoundRobinSelector{}
	}
	actual, _ := c.entries.LoadOrStore(key, selector)
	if stored, ok := actual.(Selector); ok && stored != nil {
		return stored
	}
	return selector
}
