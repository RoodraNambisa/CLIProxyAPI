package auth

import (
	"context"
	"time"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// A legacy selector may call back into the SDK. Keep model aliases, priority
// rules and selector choice stable through a pick. Live rate and concurrency
// limits are still enforced by the scheduler at reservation time.
type compatibilitySelection struct {
	prioritySelection
	routes    modelLookup
	models    schedulingModels
	scheduler *authScheduler
}

func (m *Manager) compatibilitySelection(ctx context.Context) compatibilitySelection {
	return compatibilitySelection{
		prioritySelection: m.prioritySelection(ctx),
		routes:            m.modelResolver().modelLookup,
		models:            m.models,
		scheduler:         m.scheduler,
	}
}

func (p compatibilitySelection) availableAuthsForRouteModelFiltered(auths []*Auth, provider, routeModel string, opts cliproxyexecutor.Options, now time.Time, pickAllowed func(*Auth) bool) ([]*Auth, error) {
	auths = p.policy.weightedEligibleAuths(auths)
	return selectAvailableAuthsForAttemptFiltered(auths, provider, routeModel, now, selectionAttemptFromMetadata(opts.Metadata), func(auth *Auth) string {
		return p.routes.selectionModelForAuth(auth, routeModel)
	}, pickAllowed)
}

func (p compatibilitySelection) availableAuthsForRouteModelFilteredForContext(ctx context.Context, auths []*Auth, provider, routeModel string, opts cliproxyexecutor.Options, now time.Time, pickAllowed func(*Auth) bool) ([]*Auth, error) {
	return p.availableAuthsForRouteModelWithPreference(ctx, auths, provider, routeModel, opts, now, pickAllowed, "")
}

func (p compatibilitySelection) availableAuthsForRouteModelWithPreference(ctx context.Context, auths []*Auth, provider, routeModel string, opts cliproxyexecutor.Options, now time.Time, pickAllowed func(*Auth) bool, preferred string) ([]*Auth, error) {
	auths = p.policy.weightedEligibleAuths(auths)
	if shouldPreferCodexWebsocket(ctx, provider) {
		websocketAuths := make([]*Auth, 0, len(auths))
		hasReadyWebsocket := false
		for _, auth := range auths {
			if !authWebsocketsEnabled(auth) {
				continue
			}
			websocketAuths = append(websocketAuths, auth)
			checkModel := p.routes.selectionModelForAuth(auth, routeModel)
			blocked, _, _ := isAuthBlockedForModel(auth, checkModel, now)
			if !blocked && (pickAllowed == nil || pickAllowed(auth)) {
				hasReadyWebsocket = true
			}
		}
		if hasReadyWebsocket {
			return selectAvailableAuthsForAttemptFilteredWithPriority(websocketAuths, provider, routeModel, now, selectionAttemptFromMetadata(opts.Metadata), func(auth *Auth) string {
				return p.routes.selectionModelForAuth(auth, routeModel)
			}, pickAllowed, false, preferred)
		}
	}
	return selectAvailableAuthsForAttemptFilteredWithPriority(auths, provider, routeModel, now, selectionAttemptFromMetadata(opts.Metadata), func(auth *Auth) string {
		return p.routes.selectionModelForAuth(auth, routeModel)
	}, pickAllowed, true, preferred)
}

// Keep bound selection separate from fallback tier selection. A bound auth can
// have different routing and limiter rules than the tier used after failover.
func (p compatibilitySelection) pickBoundAcrossPriorities(ctx context.Context, auths []*Auth, provider, model string, opts cliproxyexecutor.Options, now time.Time, pickAllowed func(*Auth) bool) (*Auth, bool, error) {
	selector, ok := p.selector.(*SessionAffinitySelector)
	if !ok || selector == nil {
		return nil, false, nil
	}
	// A State outage may move a session to a lower priority. Keep its healthy
	// binding after recovery instead of forcing that session back to the old tier.
	if !selector.acrossPriorities && !p.models.ModelHasAvailabilityGate(canonicalModelKey(model)) {
		return nil, false, nil
	}
	preferred := selector.cachedAuthID(provider, model, opts, ctx)
	if preferred == "" {
		return nil, false, nil
	}
	available, err := p.availableAuthsForRouteModelWithPreference(ctx, auths, provider, model, opts, now, pickAllowed, preferred)
	if err != nil || len(available) != 1 || available[0].ID != preferred {
		return nil, false, nil
	}
	bound := available[0]
	priority := authPriority(bound)
	if p.policy.strategyForPriority(priority) == schedulerStrategyFillFirst && p.scheduler.requestLimitPolicyForAuth(bound).limit == 0 {
		rpm := p.policy.rpmForPriority(priority)
		if rpm > 0 && !p.scheduler.fillFirstLimiter.tryAcquireAt(bound.ID, rpm, now) {
			if !selector.failover && selector.cachedStrictAuthID(ctx, provider, model, opts) == bound.ID {
				return nil, true, newAuthRPMLimitedError(fillFirstRPMRetryAfterAt(p.scheduler.fillFirstLimiter, now), authPriority(bound))
			}
			return nil, false, nil
		}
	}
	return bound, true, nil
}

func (p compatibilitySelection) pickLegacyFillFirstRangeAuthWithDeferredBinding(ctx context.Context, provider, routeModel string, opts cliproxyexecutor.Options, candidates []*Auth, pickAllowed func(*Auth) bool) (*Auth, bool, func(), error) {
	if len(candidates) == 0 || p.scheduler == nil {
		return nil, false, nil, nil
	}
	sessionSelector, hasSessionSelector := p.selector.(*SessionAffinitySelector)
	if !isBuiltInSelector(p.selector) && !hasSessionSelector {
		return nil, false, nil, nil
	}
	available, errAvailable := p.availableAuthsForRouteModelFilteredForContext(ctx, candidates, provider, routeModel, opts, time.Now(), pickAllowed)
	if errAvailable != nil {
		return nil, true, nil, errAvailable
	}
	if len(available) == 0 {
		return nil, true, nil, &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	priority := authPriority(available[0])
	strategy := p.policy.strategyForPriority(priority)
	if strategy != schedulerStrategyFillFirst {
		return nil, false, nil, nil
	}
	fillFirstRange := p.policy.rangeForPriority(priority)
	fillFirstPerAuthRPM := p.policy.rpmForPriority(priority)
	if fillFirstRange <= 1 && fillFirstPerAuthRPM <= 0 {
		return nil, false, nil, nil
	}
	fillFirstRangeForPriority := func(priority int) int {
		if p.policy.strategyForPriority(priority) != schedulerStrategyFillFirst {
			return 1
		}
		return p.policy.rangeForPriority(priority)
	}
	fillFirstPerAuthRPMForPriority := func(priority int) int {
		if p.policy.strategyForPriority(priority) != schedulerStrategyFillFirst {
			return 0
		}
		return p.policy.rpmForPriority(priority)
	}
	pickFallback := func() (*Auth, error) {
		return selectFillFirstAuthsForContextWithPolicy(ctx, candidates, provider, routeModel, time.Now(), selectionAttemptFromMetadata(opts.Metadata), fillFirstRangeForPriority, fillFirstPerAuthRPMForPriority, p.scheduler.fillFirstLimiter, func(auth *Auth) bool {
			return p.scheduler.requestLimitPolicyForAuth(auth).limit > 0
		}, func(auth *Auth) string {
			return p.routes.selectionModelForAuth(auth, routeModel)
		}, pickAllowed)
	}
	useSessionSelector := hasSessionSelector && sessionSelector != nil
	if useSessionSelector && fillFirstPerAuthRPM > 0 {
		if cachedAuthID := sessionSelector.cachedAuthID(provider, routeModel, opts, ctx); cachedAuthID != "" {
			cachedAuth := authFromListByID(available, cachedAuthID)
			if cachedAuth == nil || p.scheduler.requestLimitPolicyForAuth(cachedAuth).limit == 0 {
				useSessionSelector = false
			}
		}
	}
	if useSessionSelector {
		selected, bind, errPick := sessionSelector.pickWithPreparedFallbackDeferredBinding(ctx, provider, routeModel, opts, available, pickFallback)
		if errPick == nil && selected != nil && fillFirstPerAuthRPM > 0 && p.scheduler.requestLimitPolicyForAuth(selected).limit == 0 {
			bind = nil
		}
		return selected, true, bind, errPick
	}
	selected, errPick := pickFallback()
	return selected, true, nil, errPick
}
