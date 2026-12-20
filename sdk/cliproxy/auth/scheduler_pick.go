package auth

import (
	"context"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func schedulerContextError(ctx context.Context) error {
	if ctx != nil {
		return ctx.Err()
	}
	return nil
}

// pickSingle returns the next auth for a single provider/model request using scheduler state.
func (s *authScheduler) pickSingle(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, tried map[string]struct{}, authAllowed ...func(*Auth) bool) (*Auth, error) {
	return s.pickSingleWithSession(ctx, provider, model, opts, tried, nil, authAllowed...)
}

func (s *authScheduler) pickSingleWithSession(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, tried map[string]struct{}, session *indexedSession, authAllowed ...func(*Auth) bool) (*Auth, error) {
	if err := schedulerContextError(ctx); err != nil {
		return nil, err
	}
	if s == nil {
		return nil, &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	providerKey := strings.ToLower(strings.TrimSpace(provider))
	modelKey := canonicalModelKey(model)
	pinnedAuthID := pinnedAuthIDFromMetadata(opts.Metadata)
	preferWebsocket := shouldPreferCodexWebsocket(ctx, providerKey) && pinnedAuthID == ""
	selectionAttempt := 0
	lockStarted := time.Now()
	s.mu.RLock()
	observeSelectionTime(&selectionRuntime.schedulerLockWait, lockStarted)
	defer s.mu.RUnlock()
	providerState := s.providers[providerKey]
	if err := schedulerContextError(ctx); err != nil {
		return nil, err
	}
	strategyForPriority := s.strategyForPriorityLocked
	fillFirstRangeForPriority := s.fillFirstRangeForPriorityLocked
	fillFirstPerAuthRPMForPriority := s.fillFirstPerAuthRPMForPriorityLocked
	if policy := routingPolicyFromContext(ctx); policy != nil && policy.manager.scheduler == s {
		strategyForPriority = policy.strategyForPriority
		fillFirstRangeForPriority = policy.rangeForPriority
		fillFirstPerAuthRPMForPriority = policy.rpmForPriority
	}
	baseRequestLimitForAuth := s.requestLimitPolicyForAuthLocked
	requestLimitForAuth := func(auth *Auth) authRequestLimitPolicy {
		policy := baseRequestLimitForAuth(auth)
		policy.checkBusyFirst = session != nil
		policy.requestSlot = opts.AuthRequestSlot
		return policy
	}
	fillFirstLimiter := s.fillFirstLimiter
	requestLimiter := s.requestLimiter
	selectionAttempt = selectionAttemptFromMetadata(opts.Metadata)
	if providerState == nil {
		return nil, &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	lockStarted = time.Now()
	providerState.mu.Lock()
	observeSelectionTime(&selectionRuntime.providerLockWait, lockStarted)
	defer providerState.mu.Unlock()
	if err := schedulerContextError(ctx); err != nil {
		return nil, err
	}
	shard := providerState.ensureModelLocked(modelKey, time.Now(), cliproxyexecutor.ChatGPTWebUploadRequired(opts))
	if shard == nil {
		return nil, &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	priorityPredicate := func(entry *scheduledAuth) bool {
		if entry == nil || entry.auth == nil {
			return false
		}
		if !credentialSupportsModelFormat(entry.auth, opts.SourceFormat, modelKey) || !clientKeyPriorityAllowed(ctx, entry.auth) || !registry.GetGlobalRegistry().ClientModelAvailable(entry.auth.ID, modelKey) {
			return false
		}
		if strategyForPriority(authPriority(entry.auth)) == schedulerStrategyWeightedRoundRobin && authWeight(entry.auth) <= 0 {
			return false
		}
		if pinnedAuthID != "" && entry.auth.ID != pinnedAuthID {
			return false
		}
		return true
	}
	pickPredicate := func(entry *scheduledAuth) bool {
		if !priorityPredicate(entry) {
			return false
		}
		if len(tried) > 0 {
			if _, ok := tried[entry.auth.ID]; ok {
				return false
			}
		}
		if len(authAllowed) > 0 && authAllowed[0] != nil && !authAllowed[0](entry.auth) {
			return false
		}
		return true
	}
	if pinnedAuthID != "" {
		if selected, err, ok := shard.tryPinnedLocked(pinnedAuthID, priorityPredicate, pickPredicate, strategyForPriority, fillFirstRangeForPriority, fillFirstPerAuthRPMForPriority, requestLimitForAuth, requestLimiter); ok {
			return selected, err
		}
	}
	if session != nil {
		if s.remappedProviders[providerKey] > 0 || !providerState.sessionCatalogMatches(shard) {
			return nil, nil
		}
		return session.pickLocked(ctx, shard, preferWebsocket, pickPredicate, requestLimitForAuth, requestLimiter)
	}
	if picked, errPick := shard.pickReadyLocked(preferWebsocket, strategyForPriority, fillFirstRangeForPriority, fillFirstPerAuthRPMForPriority, fillFirstLimiter, requestLimitForAuth, requestLimiter, selectionAttempt, priorityPredicate, pickPredicate, provider, model, realtimeFillMember(opts.SourceFormat, modelKey, authAllowed)); errPick != nil {
		return nil, errPick
	} else if picked != nil {
		return picked, nil
	}
	return nil, shard.unavailableErrorForAttemptLocked(provider, model, preferWebsocket, selectionAttempt, priorityPredicate, pickPredicate)
}

// triedPredicate builds a filter that excludes auths already attempted for the current request.
func triedPredicate(tried map[string]struct{}, authAllowed ...func(*Auth) bool) func(*scheduledAuth) bool {
	allowed := func(auth *Auth) bool {
		return len(authAllowed) == 0 || authAllowed[0] == nil || authAllowed[0](auth)
	}
	if len(tried) == 0 {
		return func(entry *scheduledAuth) bool { return entry != nil && entry.auth != nil && allowed(entry.auth) }
	}
	return func(entry *scheduledAuth) bool {
		if entry == nil || entry.auth == nil {
			return false
		}
		_, ok := tried[entry.auth.ID]
		return !ok && allowed(entry.auth)
	}
}

// normalizeProviderKeys lowercases, trims, and de-duplicates provider keys while preserving order.
func normalizeProviderKeys(providers []string) []string {
	seen := make(map[string]struct{}, len(providers))
	out := make([]string, 0, len(providers))
	for _, provider := range providers {
		providerKey := strings.ToLower(strings.TrimSpace(provider))
		if providerKey == "" {
			continue
		}
		if _, ok := seen[providerKey]; ok {
			continue
		}
		seen[providerKey] = struct{}{}
		out = append(out, providerKey)
	}
	return out
}

// containsProvider reports whether provider is present in the normalized provider list.
func containsProvider(providers []string, provider string) bool {
	for _, candidate := range providers {
		if candidate == provider {
			return true
		}
	}
	return false
}

// pickReadyLocked selects the next ready auth from the target priority bucket for the request attempt.
func (m *modelScheduler) pickReadyLocked(preferWebsocket bool, strategyForPriority func(int) schedulerStrategy, fillFirstRangeForPriority func(int) int, fillFirstPerAuthRPMForPriority func(int) int, rpmLimiter *fillFirstMinuteLimiter, requestLimitForAuth func(*Auth) authRequestLimitPolicy, requestLimiter *authRequestWindowLimiter, selectionAttempt int, priorityPredicate func(*scheduledAuth) bool, pickPredicate func(*scheduledAuth) bool, provider, model string, groupMember ...func(*scheduledAuth) bool) (*Auth, error) {
	if m == nil {
		return nil, nil
	}
	now := time.Now()
	m.promoteExpiredLocked(now)
	priorities, restrictWebsocket := m.candidatePrioritiesAndWebsocketRestrictionLocked(preferWebsocket, priorityPredicate, pickPredicate)
	if len(priorities) == 0 {
		return nil, nil
	}
	pickFromPriorities := func(candidatePriorities []int, onlyWebsocket bool) (*Auth, bool, authRequestLimitBlock) {
		rpmLimited := false
		requestLimited := authRequestLimitBlock{}
		for _, priorityReady := range selectionPrioritiesForAttempt(candidatePriorities, selectionAttempt) {
			strategy := schedulerStrategyRoundRobin
			if strategyForPriority != nil {
				strategy = strategyForPriority(priorityReady)
			}
			fillFirstRange := 1
			if fillFirstRangeForPriority != nil {
				fillFirstRange = fillFirstRangeForPriority(priorityReady)
			}
			fillFirstPerAuthRPM := 0
			if fillFirstPerAuthRPMForPriority != nil {
				fillFirstPerAuthRPM = fillFirstPerAuthRPMForPriority(priorityReady)
			}
			picked, limited, requestBlock := m.pickReadyAtPriorityLocked(onlyWebsocket, priorityReady, strategy, fillFirstRange, fillFirstPerAuthRPM, rpmLimiter, requestLimitForAuth, requestLimiter, priorityPredicate, pickPredicate, groupMember...)
			if picked != nil {
				return picked, false, authRequestLimitBlock{}
			}
			rpmLimited = rpmLimited || limited
			requestLimited = earlierAuthRequestLimitBlock(requestLimited, requestBlock)
		}
		return nil, rpmLimited, requestLimited
	}
	picked, rpmLimited, requestLimited := pickFromPriorities(priorities, restrictWebsocket)
	if picked != nil {
		return picked, nil
	}
	if restrictWebsocket && (rpmLimited || requestLimited.limited()) {
		fallbackPriorities := m.candidatePrioritiesForAllLocked(priorityPredicate)
		picked, fallbackRPMLimited, fallbackRequestLimited := pickFromPriorities(fallbackPriorities, false)
		if picked != nil {
			return picked, nil
		}
		priorities = fallbackPriorities
		restrictWebsocket = false
		rpmLimited = rpmLimited || fallbackRPMLimited
		requestLimited = earlierAuthRequestLimitBlock(requestLimited, fallbackRequestLimited)
	}
	if requestLimited.limited() {
		requestNow := requestLimiter.nowTime()
		if rpmLimited {
			rpmRetryAfter := fillFirstRPMRetryAfterAt(rpmLimiter, requestNow)
			if rpmRetryAfter < requestLimited.resetIn {
				if earliest := m.blockedEarliestForAttemptLocked(restrictWebsocket, priorities, selectionAttempt, pickPredicate); cooldownBeforeRPMReset(earliest, rpmRetryAfter, requestNow) {
					return nil, WithStoredAuthFailure(newModelCooldownErrorUntil(model, provider, earliest, requestNow), m.candidateFailuresLocked(restrictWebsocket, selectionPrioritiesForAttempt(priorities, selectionAttempt), pickPredicate).latest())
				}
				return nil, newAuthRPMLimitedError(rpmRetryAfter, priorities...)
			}
		}
		if earliest := m.blockedEarliestForAttemptLocked(restrictWebsocket, priorities, selectionAttempt, pickPredicate); cooldownBeforeRPMReset(earliest, requestLimited.resetIn, requestNow) {
			return nil, WithStoredAuthFailure(newModelCooldownErrorUntil(model, provider, earliest, requestNow), m.candidateFailuresLocked(restrictWebsocket, selectionPrioritiesForAttempt(priorities, selectionAttempt), pickPredicate).latest())
		}
		return nil, newAuthRequestLimitedError(requestLimited)
	}
	if rpmLimited {
		rpmNow := fillFirstLimiterNow(rpmLimiter)
		rpmRetryAfter := fillFirstRPMRetryAfterAt(rpmLimiter, rpmNow)
		if earliest := m.blockedEarliestForAttemptLocked(restrictWebsocket, priorities, selectionAttempt, pickPredicate); cooldownBeforeRPMReset(earliest, rpmRetryAfter, rpmNow) {
			return nil, WithStoredAuthFailure(newModelCooldownErrorUntil(model, provider, earliest, rpmNow), m.candidateFailuresLocked(restrictWebsocket, selectionPrioritiesForAttempt(priorities, selectionAttempt), pickPredicate).latest())
		}
		return nil, newAuthRPMLimitedError(rpmRetryAfter, priorities...)
	}
	return nil, nil
}
