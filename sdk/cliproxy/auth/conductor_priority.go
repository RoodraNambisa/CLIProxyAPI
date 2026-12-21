package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func (m *Manager) availableAuthsForRouteModel(auths []*Auth, provider, routeModel string, opts cliproxyexecutor.Options, now time.Time) ([]*Auth, error) {
	auths = m.weightedEligibleAuths(auths)
	return selectAvailableAuthsForAttempt(auths, provider, routeModel, now, selectionAttemptFromMetadata(opts.Metadata), func(auth *Auth) string {
		return m.modelResolver().selectionModelForAuth(auth, routeModel)
	})
}

func (m *Manager) availableAuthsForRouteModelFiltered(auths []*Auth, provider, routeModel string, opts cliproxyexecutor.Options, now time.Time, pickAllowed func(*Auth) bool) ([]*Auth, error) {
	auths = m.weightedEligibleAuths(auths)
	return selectAvailableAuthsForAttemptFiltered(auths, provider, routeModel, now, selectionAttemptFromMetadata(opts.Metadata), func(auth *Auth) string {
		return m.modelResolver().selectionModelForAuth(auth, routeModel)
	}, pickAllowed)
}

func (m *Manager) availableAuthsForRouteModelFilteredForContext(ctx context.Context, auths []*Auth, provider, routeModel string, opts cliproxyexecutor.Options, now time.Time, pickAllowed func(*Auth) bool) ([]*Auth, error) {
	return m.availableAuthsForRouteModelWithPreference(ctx, auths, provider, routeModel, opts, now, pickAllowed, "")
}

func (m *Manager) availableAuthsForRouteModelWithPreference(ctx context.Context, auths []*Auth, provider, routeModel string, opts cliproxyexecutor.Options, now time.Time, pickAllowed func(*Auth) bool, preferred string) ([]*Auth, error) {
	auths = m.weightedEligibleAuths(auths, ctx)
	if shouldPreferCodexWebsocket(ctx, provider) {
		websocketAuths := make([]*Auth, 0, len(auths))
		hasReadyWebsocket := false
		for _, auth := range auths {
			if !authWebsocketsEnabled(auth) {
				continue
			}
			websocketAuths = append(websocketAuths, auth)
			checkModel := m.modelResolver().selectionModelForAuth(auth, routeModel)
			blocked, _, _ := isAuthBlockedForModel(auth, checkModel, now)
			if !blocked && (pickAllowed == nil || pickAllowed(auth)) {
				hasReadyWebsocket = true
			}
		}
		if hasReadyWebsocket {
			return selectAvailableAuthsForAttemptFilteredWithPriority(websocketAuths, provider, routeModel, now, selectionAttemptFromMetadata(opts.Metadata), func(auth *Auth) string {
				return m.modelResolver().selectionModelForAuth(auth, routeModel)
			}, pickAllowed, false, preferred)
		}
	}
	return selectAvailableAuthsForAttemptFilteredWithPriority(auths, provider, routeModel, now, selectionAttemptFromMetadata(opts.Metadata), func(auth *Auth) string {
		return m.modelResolver().selectionModelForAuth(auth, routeModel)
	}, pickAllowed, true, preferred)
}

// Keep bound selection separate from fallback tier selection. A bound auth can
// have different routing and limiter rules than the tier used after failover.
func (m *Manager) pickBoundAcrossPriorities(ctx context.Context, auths []*Auth, provider, model string, opts cliproxyexecutor.Options, now time.Time, pickAllowed func(*Auth) bool) (*Auth, bool, error) {
	selector, ok := m.selectorForContext(ctx).(*SessionAffinitySelector)
	if !ok || selector == nil {
		return nil, false, nil
	}
	// A State outage may move a session to a lower priority. Keep its healthy
	// binding after recovery instead of forcing that session back to the old tier.
	if !selector.acrossPriorities && !m.models.ModelHasAvailabilityGate(canonicalModelKey(model)) {
		return nil, false, nil
	}
	preferred := selector.cachedAuthID(provider, model, opts, ctx)
	if preferred == "" {
		return nil, false, nil
	}
	available, err := m.availableAuthsForRouteModelWithPreference(ctx, auths, provider, model, opts, now, pickAllowed, preferred)
	if err != nil || len(available) != 1 || available[0].ID != preferred {
		return nil, false, nil
	}
	bound := available[0]
	priority := authPriority(bound)
	if m.routingStrategyForPriority(priority, ctx) == schedulerStrategyFillFirst && m.routingAuthRequestLimitPolicyForAuth(bound).limit == 0 {
		rpm := m.routingFillFirstPerAuthRPMForPriority(priority, ctx)
		if rpm > 0 && !m.fillFirstLimiter().tryAcquireAt(bound.ID, rpm, now) {
			if !selector.failover && selector.cachedStrictAuthID(ctx, provider, model, opts) == bound.ID {
				return nil, true, newAuthRPMLimitedError(fillFirstRPMRetryAfterAt(m.fillFirstLimiter(), now), authPriority(bound))
			}
			return nil, false, nil
		}
	}
	return bound, true, nil
}

func selectionArgForSelector(selector Selector, routeModel string) string {
	if isBuiltInSelector(selector) {
		return ""
	}
	return routeModel
}

func (m *Manager) routingStrategyOverrideForPriority(priority int, contexts ...context.Context) (schedulerStrategy, bool) {
	if p := m.selectionPolicy(contexts...); p != nil {
		strategy, ok := p.strategies[priority]
		return strategy, ok
	}
	if m == nil {
		return schedulerStrategyRoundRobin, false
	}
	cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config)
	if cfg == nil {
		return schedulerStrategyRoundRobin, false
	}
	for _, override := range cfg.Routing.PriorityOverrides {
		if override.Priority != priority || strings.TrimSpace(override.Strategy) == "" {
			continue
		}
		strategy, ok := schedulerStrategyFromName(override.Strategy)
		return strategy, ok
	}
	return schedulerStrategyRoundRobin, false
}

func (m *Manager) routingFillFirstRangeOverrideForPriority(priority int) (int, bool) {
	if m == nil {
		return 1, false
	}
	cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config)
	if cfg == nil {
		return 1, false
	}
	for _, override := range cfg.Routing.PriorityOverrides {
		if override.Priority != priority || override.FillFirstRange == nil {
			continue
		}
		return normalizeFillFirstRangeValue(*override.FillFirstRange), true
	}
	return 1, false
}

func (m *Manager) routingFillFirstRangeForPriority(priority int, contexts ...context.Context) int {
	if p := m.selectionPolicy(contexts...); p != nil {
		return p.rangeForPriority(priority)
	}
	if m == nil {
		return 1
	}
	if value, ok := m.routingFillFirstRangeOverrideForPriority(priority); ok {
		return value
	}
	cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config)
	if cfg == nil {
		return 1
	}
	return normalizeFillFirstRangeValue(cfg.Routing.FillFirstRange)
}

func (m *Manager) routingFillFirstPerAuthRPMOverrideForPriority(priority int) (int, bool) {
	if m == nil {
		return 0, false
	}
	cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config)
	if cfg == nil {
		return 0, false
	}
	for _, override := range cfg.Routing.PriorityOverrides {
		if override.Priority != priority || override.FillFirstPerAuthRPM == nil {
			continue
		}
		return normalizeFillFirstPerAuthRPMValue(*override.FillFirstPerAuthRPM), true
	}
	return 0, false
}

func (m *Manager) routingFillFirstPerAuthRPMForPriority(priority int, contexts ...context.Context) int {
	if p := m.selectionPolicy(contexts...); p != nil {
		return p.rpmForPriority(priority)
	}
	if m == nil {
		return 0
	}
	if value, ok := m.routingFillFirstPerAuthRPMOverrideForPriority(priority); ok {
		return value
	}
	cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config)
	if cfg == nil {
		return 0
	}
	return normalizeFillFirstPerAuthRPMValue(cfg.Routing.FillFirstPerAuthRPM)
}

func (m *Manager) fillFirstLimiter() *fillFirstMinuteLimiter {
	if m == nil || m.scheduler == nil {
		return nil
	}
	return m.scheduler.fillFirstLimiter
}

func (m *Manager) routingAuthRequestLimitPolicyForPriority(priority int) authRequestLimitPolicy {
	if m == nil {
		return normalizeAuthRequestLimitPolicy(authRequestLimitPolicy{})
	}
	if m.scheduler != nil {
		return m.scheduler.requestLimitPolicyForPriority(priority)
	}
	cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config)
	if cfg == nil {
		return normalizeAuthRequestLimitPolicy(authRequestLimitPolicy{})
	}
	return authRequestLimitPolicyForRouting(cfg.Routing, priority)
}

func (m *Manager) routingAuthRequestLimitPolicyForAuth(auth *Auth) authRequestLimitPolicy {
	if m == nil {
		return normalizeAuthRequestLimitPolicy(authRequestLimitPolicy{})
	}
	if m.scheduler != nil {
		return m.scheduler.requestLimitPolicyForAuth(auth)
	}
	cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config)
	if cfg == nil {
		return normalizeAuthRequestLimitPolicy(authRequestLimitPolicy{})
	}
	return authRequestLimitPolicyForRoutingAuth(cfg.Routing, auth)
}

func (m *Manager) authRequestLimiter() *authRequestWindowLimiter {
	if m == nil || m.scheduler == nil {
		return nil
	}
	return m.scheduler.requestLimiter
}

func preferAuthRequestLimitError(err error, block authRequestLimitBlock) error {
	if !block.limited() {
		return err
	}
	if resetIn, isAvailabilityBlocker := availabilityBlockerResetIn(err); isAvailabilityBlocker {
		if resetIn <= block.resetIn {
			return err
		}
		return newAuthRequestLimitedError(block)
	}
	var authErr *Error
	if err == nil || (errors.As(err, &authErr) && authErr != nil && (authErr.Code == "auth_not_found" || authErr.Code == "auth_unavailable" || authErr.Code == "session_bound_auth_unavailable")) {
		return newAuthRequestLimitedError(block)
	}
	return err
}

func availabilityBlockerResetIn(err error) (time.Duration, bool) {
	var requestLimitErr *authRequestLimitedError
	if errors.As(err, &requestLimitErr) && requestLimitErr != nil {
		return requestLimitErr.resetIn, true
	}
	var cooldownErr *modelCooldownError
	if errors.As(err, &cooldownErr) && cooldownErr != nil {
		return cooldownErr.resetIn, true
	}
	var rpmLimitErr *authRPMLimitedError
	if errors.As(err, &rpmLimitErr) && rpmLimitErr != nil {
		return rpmLimitErr.resetIn, true
	}
	if statusCodeFromError(err) == http.StatusTooManyRequests {
		if retryAfter := retryAfterFromError(err); retryAfter != nil && *retryAfter > 0 {
			return *retryAfter, true
		}
	}
	return 0, false
}

func earlierAvailabilityBlocker(current, candidate error) error {
	candidateReset, candidateOK := availabilityBlockerResetIn(candidate)
	if !candidateOK {
		return current
	}
	currentReset, currentOK := availabilityBlockerResetIn(current)
	if !currentOK || candidateReset < currentReset {
		return candidate
	}
	return current
}

func (m *Manager) preferEarlierRoundAvailabilityError(selectionErr error, roundState *requestRoundState) error {
	if roundState == nil || roundState.lastErr == nil {
		return selectionErr
	}
	if roundState.lastErrAuthID != "" {
		auth, ok := m.GetByID(roundState.lastErrAuthID)
		if !ok || auth == nil {
			return selectionErr
		}
		limiter := m.authRequestLimiter()
		if limiter != nil {
			now := limiter.nowTime()
			policy := m.routingAuthRequestLimitPolicyForAuth(auth)
			if available, _ := limiter.availableAt(auth.ID, policy, now); !available {
				return selectionErr
			}
		}
	}
	if isAuthRequestLimitedError(selectionErr) {
		if _, isAvailabilityBlocker := availabilityBlockerResetIn(roundState.lastErr); !isAvailabilityBlocker {
			return roundState.lastErr
		}
	}
	return earlierAvailabilityBlocker(selectionErr, roundState.lastErr)
}

func (m *Manager) routingStrategyForPriority(priority int, contexts ...context.Context) schedulerStrategy {
	if strategy, ok := m.routingStrategyOverrideForPriority(priority, contexts...); ok {
		return strategy
	}
	if m == nil {
		return schedulerStrategyRoundRobin
	}
	return selectorStrategy(m.selectorForContext(contexts...))
}

func (m *Manager) legacyPrioritySelector(priority int, strategy schedulerStrategy, fillFirstRange int, contexts ...context.Context) Selector {
	if m == nil {
		return &RoundRobinSelector{}
	}
	return m.prioritySelectors.choose(m.selectorForContext(contexts...), priority, strategy, fillFirstRange)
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

func (m *Manager) prioritySelectorForAvailable(available []*Auth, contexts ...context.Context) (Selector, bool) {
	if len(available) == 0 {
		return nil, false
	}
	priority := authPriority(available[0])
	strategy, ok := m.routingStrategyOverrideForPriority(priority, contexts...)
	fillFirstRange := m.routingFillFirstRangeForPriority(priority, contexts...)
	fillFirstPerAuthRPM := m.routingFillFirstPerAuthRPMForPriority(priority, contexts...)
	if !ok {
		strategy = selectorStrategy(m.selectorForContext(contexts...))
		if strategy != schedulerStrategyFillFirst || (fillFirstRange <= 1 && fillFirstPerAuthRPM <= 0) {
			return nil, false
		}
		if fillFirstPerAuthRPM > 0 {
			return nil, false
		}
		return m.legacyPrioritySelector(priority, strategy, fillFirstRange, contexts...), true
	}
	if strategy != schedulerStrategyFillFirst {
		fillFirstRange = 1
		fillFirstPerAuthRPM = 0
	}
	if fillFirstPerAuthRPM > 0 {
		return nil, false
	}
	return m.legacyPrioritySelector(priority, strategy, fillFirstRange, contexts...), true
}

func (m *Manager) pickLegacyFillFirstRangeAuth(ctx context.Context, provider, routeModel string, opts cliproxyexecutor.Options, candidates []*Auth, pickAllowed func(*Auth) bool) (*Auth, bool, error) {
	auth, handled, bind, err := m.pickLegacyFillFirstRangeAuthWithDeferredBinding(ctx, provider, routeModel, opts, candidates, pickAllowed)
	if err == nil && bind != nil {
		bind()
	}
	return auth, handled, err
}

func (m *Manager) pickLegacyFillFirstRangeAuthWithDeferredBinding(ctx context.Context, provider, routeModel string, opts cliproxyexecutor.Options, candidates []*Auth, pickAllowed func(*Auth) bool) (*Auth, bool, func(), error) {
	if len(candidates) == 0 || m == nil {
		return nil, false, nil, nil
	}
	sessionSelector, hasSessionSelector := m.selectorForContext(ctx).(*SessionAffinitySelector)
	if !isBuiltInSelector(m.selectorForContext(ctx)) && !hasSessionSelector {
		return nil, false, nil, nil
	}
	available, errAvailable := m.availableAuthsForRouteModelFilteredForContext(ctx, candidates, provider, routeModel, opts, time.Now(), pickAllowed)
	if errAvailable != nil {
		return nil, true, nil, errAvailable
	}
	if len(available) == 0 {
		return nil, true, nil, &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	priority := authPriority(available[0])
	strategy := m.routingStrategyForPriority(priority, ctx)
	if strategy != schedulerStrategyFillFirst {
		return nil, false, nil, nil
	}
	fillFirstRange := m.routingFillFirstRangeForPriority(priority, ctx)
	fillFirstPerAuthRPM := m.routingFillFirstPerAuthRPMForPriority(priority, ctx)
	if fillFirstRange <= 1 && fillFirstPerAuthRPM <= 0 {
		return nil, false, nil, nil
	}
	fillFirstRangeForPriority := func(priority int) int {
		if m.routingStrategyForPriority(priority, ctx) != schedulerStrategyFillFirst {
			return 1
		}
		return m.routingFillFirstRangeForPriority(priority, ctx)
	}
	fillFirstPerAuthRPMForPriority := func(priority int) int {
		if m.routingStrategyForPriority(priority, ctx) != schedulerStrategyFillFirst {
			return 0
		}
		return m.routingFillFirstPerAuthRPMForPriority(priority, ctx)
	}
	pickFallback := func() (*Auth, error) {
		return selectFillFirstAuthsForContextWithPolicy(ctx, candidates, provider, routeModel, time.Now(), selectionAttemptFromMetadata(opts.Metadata), fillFirstRangeForPriority, fillFirstPerAuthRPMForPriority, m.fillFirstLimiter(), func(auth *Auth) bool {
			return m.routingAuthRequestLimitPolicyForAuth(auth).limit > 0
		}, func(auth *Auth) string {
			return m.modelResolver().selectionModelForAuth(auth, routeModel)
		}, pickAllowed)
	}
	useSessionSelector := hasSessionSelector && sessionSelector != nil
	if useSessionSelector && fillFirstPerAuthRPM > 0 {
		if cachedAuthID := sessionSelector.cachedAuthID(provider, routeModel, opts, ctx); cachedAuthID != "" {
			cachedAuth := authFromListByID(available, cachedAuthID)
			if cachedAuth == nil || m.routingAuthRequestLimitPolicyForAuth(cachedAuth).limit == 0 {
				useSessionSelector = false
			}
		}
	}
	if useSessionSelector {
		selected, bind, errPick := sessionSelector.pickWithPreparedFallbackDeferredBinding(ctx, provider, routeModel, opts, available, pickFallback)
		if errPick == nil && selected != nil && fillFirstPerAuthRPM > 0 && m.routingAuthRequestLimitPolicyForAuth(selected).limit == 0 {
			bind = nil
		}
		return selected, true, bind, errPick
	}
	selected, errPick := pickFallback()
	return selected, true, nil, errPick
}

func (m *Manager) pickAvailableAuthWithPriorityPolicy(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, available []*Auth, acceptors ...func(*Auth) bool) (*Auth, error) {
	if len(available) == 0 {
		return nil, &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	if m == nil {
		return nil, &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	var accept func(*Auth) bool
	if len(acceptors) > 0 {
		accept = acceptors[0]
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
	if selector, ok := m.selectorForContext(ctx).(*SessionAffinitySelector); ok && selector != nil {
		fallback, hasOverride := m.prioritySelectorForAvailable(available, ctx)
		if !hasOverride {
			fallback = selector.fallback
		}
		selected, _, err := selector.pickWithPreparedFallbackDeferredBinding(ctx, provider, model, opts, available, func() (*Auth, error) {
			return pick(fallback)
		})
		return selected, err
	}
	if !isBuiltInSelector(m.selectorForContext(ctx)) {
		return pick(m.selectorForContext(ctx))
	}
	selector, hasOverride := m.prioritySelectorForAvailable(available, ctx)
	if !hasOverride {
		selector = m.selectorForContext(ctx)
	}
	return pick(selector)
}

func authFromListByID(auths []*Auth, authID string) *Auth {
	if authID == "" {
		return nil
	}
	for _, auth := range auths {
		if auth != nil && auth.ID == authID {
			return auth
		}
	}
	return nil
}

func setSelectionAttemptMetadata(opts cliproxyexecutor.Options, selectionAttempt int) cliproxyexecutor.Options {
	if selectionAttempt < 0 {
		selectionAttempt = 0
	}
	if len(opts.Metadata) == 0 {
		opts.Metadata = map[string]any{cliproxyexecutor.SelectionAttemptMetadataKey: selectionAttempt}
		return opts
	}
	meta := make(map[string]any, len(opts.Metadata)+1)
	for key, value := range opts.Metadata {
		meta[key] = value
	}
	meta[cliproxyexecutor.SelectionAttemptMetadataKey] = selectionAttempt
	opts.Metadata = meta
	return opts
}

// AuthSupportsRouteModel checks declared model capability, including local
// prefixes and OAuth aliases. It does not select, reserve or authorize a request.
func (m *Manager) AuthSupportsRouteModel(auth *Auth, routeModel string) bool {
	return m != nil && auth != nil && strings.TrimSpace(routeModel) != "" &&
		m.authSupportsRouteModel(auth, routeModel)
}

func (m *Manager) authSupportsRouteModel(auth *Auth, routeModel string) bool {
	if m == nil || m.models == nil || auth == nil {
		return false
	}
	routeKey := canonicalModelKey(routeModel)
	if routeKey == "" {
		return true
	}
	if m.models.ClientSupportsModel(auth.ID, routeKey) {
		return true
	}
	selectionKey := m.modelResolver().selectionModelKeyForAuth(auth, routeModel)
	return selectionKey != "" && selectionKey != routeKey && m.models.ClientSupportsModel(auth.ID, selectionKey)
}
