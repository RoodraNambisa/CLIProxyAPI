package auth

import (
	"context"
	"time"

	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// A route is local to one selection attempt. A queue pin does not change
// the caller's request metadata or imply an authenticated target.
type legacyRoute struct {
	provider, model string
	opts            cliproxyexecutor.Options
	tried           map[string]struct{}
	allowed         func(*Auth) bool
	pin             string
	trackPin        bool
	video           *codexVideoRoute
}

// Take the auth and executor snapshots under the same read lock. Registry
// lookups, user predicates and selectors run only after releasing it.
func (m *Manager) legacyCandidatesLocked(ctx context.Context, route *legacyRoute, executors map[string]ProviderExecutor) []*Auth {
	eligible := func(candidate *Auth) bool {
		if candidate == nil || candidate.Disabled || m.credentials.selectionBlockedLocked(candidate.ID) {
			return false
		}
		provider := candidate.ExecutionProvider()
		if executors == nil {
			if provider != route.provider {
				return false
			}
		} else if executors[provider] == nil {
			return false
		}
		return credentialSupportsModelFormat(m.models, candidate, route.opts.SourceFormat, route.model) && clientKeyPriorityAllowed(ctx, candidate) &&
			(route.video == nil || route.video.allows(candidate, m.currentConfig()))
	}
	// Only the weighted selector needs all eligible credentials for debt accounting.
	if route.pin != "" && !route.trackPin {
		candidate := m.credentials.get(route.pin)
		if candidate == nil || candidate.ID != route.pin || !eligible(candidate) {
			return nil
		}
		return []*Auth{cloneAuthForRequestSelection(candidate, route.opts)}
	}
	candidates := make([]*Auth, 0, m.credentials.count())
	for _, candidate := range m.credentials.all {
		if eligible(candidate) {
			candidates = append(candidates, cloneAuthForRequestSelection(candidate, route.opts))
		}
	}
	return candidates
}

// Both single-provider and mixed compatibility routes must use the same
// target, affinity, weight and capacity accounting, including policy retries.
func (m *Manager) selectLegacyCandidate(ctx context.Context, candidates []*Auth, route *legacyRoute) (*Auth, error) {
	selectorProvider, model, opts := route.provider, route.model, route.opts
	target := authenticatedModelTarget(ctx, opts)
	if canonicalModelKey(model) != "" {
		registryRef := m.models
		filtered := candidates[:0]
		for _, candidate := range candidates {
			if target == candidate.ID || (m.authSupportsRouteModel(candidate, model) && registryRef.ClientModelAvailable(candidate.ID, m.modelResolver().selectionModelForAuth(candidate, model))) {
				filtered = append(filtered, candidate)
			}
		}
		candidates = filtered
	}
	candidates = m.weightedEligibleAuths(candidates, ctx)
	var pinPool []*Auth
	if route.trackPin {
		pinPool = candidates
		candidates = nil
		if pinned := authFromListByID(pinPool, route.pin); pinned != nil {
			candidates = []*Auth{pinned}
		}
	}
	if len(candidates) == 0 {
		return nil, &Error{Code: "auth_not_found", Message: "no auth available"}
	}

	if target != "" && !sdkaccess.CredentialTargetRespectsRequestLimit(ctx) {
		available, err := m.availableAuthsForRouteModelFiltered(candidates, selectorProvider, model, opts, time.Now(), route.allowed)
		if err != nil {
			return nil, err
		}
		if err = m.reserveTargetConcurrency(available[0], opts); err != nil {
			return nil, err
		}
		return m.selectionCounters().cloneSelectedAuth(available[0]), nil
	}
	requestLimiter := m.authRequestLimiter()
	selector := m.selectorForContext(ctx)
	strictBoundAuthID := ""
	if sessionSelector, ok := selector.(*SessionAffinitySelector); ok && sessionSelector != nil && !sessionSelector.failover {
		strictBoundAuthID = sessionSelector.cachedStrictAuthID(ctx, selectorProvider, selectionArgForSelector(selector, model), opts)
		// The fill-first RPM path can select without invoking the session
		// selector. Keep an established strict binding authoritative there too.
		if route.video != nil && strictBoundAuthID != "" && target == "" {
			bound := authFromListByID(candidates, strictBoundAuthID)
			if bound == nil {
				return nil, newStrictSessionAffinityError("session bound auth cannot serve this video request")
			}
			candidates = []*Auth{bound}
		}
		for _, candidate := range candidates {
			if candidate == nil || candidate.ID != strictBoundAuthID {
				continue
			}
			now := requestLimiter.nowTime()
			if blocked, _, _ := isAuthBlockedForModel(candidate, m.modelResolver().selectionModelForAuth(candidate, model), now); blocked {
				break
			}
			policy := m.routingAuthRequestLimitPolicyForAuth(candidate)
			if available, block := requestLimiter.availableAt(candidate.ID, policy, now); !available {
				return nil, newAuthRequestLimitedError(block)
			}
			break
		}
	}

	return m.reserveLegacyCandidate(ctx, candidates, pinPool, route, strictBoundAuthID, requestLimiter)
}

func (m *Manager) reserveLegacyCandidate(ctx context.Context, candidates, pinPool []*Auth, route *legacyRoute, strictBoundAuthID string, requestLimiter *authRequestWindowLimiter) (*Auth, error) {
	selectorProvider, model, opts := route.provider, route.model, route.opts
	tried, pickAllowed := route.tried, route.allowed
	requestBlocked := authRequestLimitBlock{}
	selection := m.prioritySelection(ctx)
	routes := m.modelResolver().modelLookup
	dynamicallyLimited := make(map[string]struct{})
	for {
		now := requestLimiter.nowTime()
		reservation := weightedRequestReservation{scheduler: m.scheduler, options: opts, now: now, blocked: &requestBlocked, rejected: dynamicallyLimited}
		pickAllowedForSelection := func(auth *Auth) bool {
			if auth == nil {
				return false
			}
			if _, used := tried[auth.ID]; used {
				return false
			}
			if _, limited := dynamicallyLimited[auth.ID]; limited {
				return false
			}
			if pickAllowed != nil && !pickAllowed(auth) {
				return false
			}
			if strictBoundAuthID != "" && auth.ID != strictBoundAuthID {
				return true
			}
			if strictBoundAuthID != "" {
				if blocked, _, _ := isAuthBlockedForModel(auth, m.modelResolver().selectionModelForAuth(auth, model), now); blocked {
					return true
				}
			}
			policy := m.routingAuthRequestLimitPolicyForAuth(auth)
			available, block := requestLimiter.availableAt(auth.ID, policy, now)
			if !available {
				requestBlocked = earlierAuthRequestLimitBlock(requestBlocked, block)
			}
			return available
		}

		var selected *Auth
		if bound, handled, errPick := m.pickBoundAcrossPriorities(ctx, candidates, selectorProvider, model, opts, now, pickAllowedForSelection); handled {
			if errPick != nil {
				return nil, preferAuthRequestLimitError(errPick, requestBlocked)
			}
			selected = bound
			reservation.chargeAcross(ctx, selection, routes, selectorProvider, model, bound, candidates, pickAllowedForSelection)
		} else if picked, handled, _, errPick := m.pickLegacyFillFirstRangeAuthWithDeferredBinding(ctx, selectorProvider, model, opts, candidates, pickAllowedForSelection); handled {
			if errPick != nil {
				return nil, preferAuthRequestLimitError(errPick, requestBlocked)
			}
			selected = picked
		} else {
			available, errAvailable := m.availableAuthsForRouteModelFilteredForContext(ctx, candidates, selectorProvider, model, opts, now, pickAllowedForSelection)
			if errAvailable != nil {
				return nil, preferAuthRequestLimitError(errAvailable, requestBlocked)
			}
			var errPick error
			selected, errPick = reservation.pick(ctx, selection, selectorProvider, model, available)
			if isBuiltInSelector(m.selectorForContext(ctx)) {
				errPick = restoreModelCooldownErrorModel(errPick, model)
			}
			if reservation.stalePolicy {
				requestBlocked = authRequestLimitBlock{}
				clear(dynamicallyLimited)
				continue
			}
			if errPick != nil {
				return nil, preferAuthRequestLimitError(errPick, requestBlocked)
			}
			if selected != nil {
				selected = authFromListByID(available, selected.ID)
			}
			if selected == nil {
				return nil, &Error{Code: "auth_not_found", Message: "selector returned unavailable auth"}
			}
		}
		if selected == nil {
			return nil, preferAuthRequestLimitError(&Error{Code: "auth_not_found", Message: "selector returned no auth"}, requestBlocked)
		}
		if len(pinPool) > 1 {
			reservation.chargeAcross(ctx, selection, routes, selectorProvider, model, selected, pinPool, pickAllowedForSelection)
		}
		if !reservation.acquire(selected) {
			if reservation.stalePolicy {
				requestBlocked = authRequestLimitBlock{}
				clear(dynamicallyLimited)
				continue
			}
			continue
		}

		return m.copySelectedAuth(selected), nil
	}
}

// Never supply a different installation if a credential was replaced between
// selection and lazy index initialization.
func (m *Manager) copySelectedAuth(selected *Auth) *Auth {
	authCopy := m.selectionCounters().cloneSelectedAuth(selected)
	if !selected.indexAssigned {
		m.mu.Lock()
		if current := m.credentials.get(authCopy.ID); current != nil &&
			current.instanceID == selected.instanceID &&
			!current.indexAssigned {
			current.EnsureIndex()
			authCopy = current.Clone()
		}
		m.mu.Unlock()
	}

	return authCopy
}
