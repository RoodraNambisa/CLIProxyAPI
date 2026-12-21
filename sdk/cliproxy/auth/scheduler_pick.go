package auth

import (
	"context"
	"strings"
	"time"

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
	lockStarted := time.Now()
	s.mu.RLock()
	observeSelectionTime(&s.requestLimiter.counters().schedulerLockWait, lockStarted)
	defer s.mu.RUnlock()
	providerState := s.providers[providerKey]
	if err := schedulerContextError(ctx); err != nil {
		return nil, err
	}
	attempt := s.attemptLocked(ctx, modelKey, opts, tried, authAllowed)
	attempt.checkBusyFirst = session != nil
	preferWebsocket := shouldPreferCodexWebsocket(ctx, providerKey) && attempt.pinned == ""
	if providerState == nil {
		return nil, &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	rules := attempt.candidates()
	if session == nil {
		rules.groupMember = realtimeFillMember(s.models, opts.SourceFormat, modelKey, authAllowed)
	}
	upload := cliproxyexecutor.ChatGPTWebUploadRequired(opts)
	lockStarted = time.Now()
	providerState.mu.Lock()
	observeSelectionTime(&s.requestLimiter.counters().providerLockWait, lockStarted)
	defer providerState.mu.Unlock()
	if err := schedulerContextError(ctx); err != nil {
		return nil, err
	}
	shard := providerState.ensureModelLocked(modelKey, time.Now(), upload)
	if shard == nil {
		return nil, &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	if attempt.pinned != "" {
		if selected, err, ok := shard.tryPinnedLocked(&attempt, rules); ok {
			return selected, err
		}
	}
	if session != nil {
		if s.remappedProviders[providerKey] > 0 || !providerState.sessionCatalogMatches(shard) {
			return nil, nil
		}
		return session.pickLocked(ctx, shard, preferWebsocket, rules.allowed, rules.policy, s.requestLimiter)
	}
	return shard.selectForAttemptLocked(provider, model, preferWebsocket, &attempt, rules)
}

// Used by diagnostics without a request-specific model or protocol filter.
func triedPredicate(tried map[string]struct{}) func(*scheduledAuth) bool {
	return func(entry *scheduledAuth) bool {
		if entry == nil || entry.auth == nil {
			return false
		}
		_, seen := tried[entry.auth.ID]
		return !seen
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

func (m *modelScheduler) selectForAttemptLocked(provider, model string, preferWebsocket bool, attempt *schedulerAttempt, rules candidateRules) (*Auth, error) {
	picked, err := m.pickReadyLocked(provider, model, preferWebsocket, attempt, rules)
	if err != nil || picked != nil {
		return picked, err
	}
	return nil, m.unavailableErrorForAttemptLocked(provider, model, preferWebsocket, attempt.number, rules.member, rules.allowed)
}

// pickReadyLocked keeps the original priority membership across retries.
func (m *modelScheduler) pickReadyLocked(provider, model string, preferWebsocket bool, attempt *schedulerAttempt, rules candidateRules) (*Auth, error) {
	if m == nil {
		return nil, nil
	}
	// ensureModelLocked also checks deadlines. Only a shard with timers can
	// have changed while preparing the request filters.
	if len(m.expiring) > 0 || len(m.blocked) > 0 {
		m.promoteExpiredLocked(time.Now())
	}
	priorities, restrictWebsocket := m.candidatePrioritiesAndWebsocketRestrictionLocked(preferWebsocket, rules.member, rules.allowed)
	if len(priorities) == 0 {
		return nil, nil
	}
	picked, rpmLimited, requestLimited := m.pickPrioritiesLocked(priorities, restrictWebsocket, attempt, rules)
	if picked != nil {
		return picked, nil
	}
	if restrictWebsocket && (rpmLimited || requestLimited.limited()) {
		priorities = m.candidatePrioritiesFromIndexesLocked(false, rules.member)
		restrictWebsocket = false
		fallback, limited, block := m.pickPrioritiesLocked(priorities, false, attempt, rules)
		if fallback != nil {
			return fallback, nil
		}
		rpmLimited = rpmLimited || limited
		requestLimited = earlierAuthRequestLimitBlock(requestLimited, block)
	}
	if !rpmLimited && !requestLimited.limited() {
		return nil, nil
	}
	wait, now, useRPM := selectionReset(requestLimited, rpmLimited, attempt.scheduler.limiters())
	earliest := m.blockedEarliestForAttemptLocked(restrictWebsocket, priorities, attempt.number, rules.allowed)
	if cooldownBeforeRPMReset(earliest, wait, now) {
		triedTiers := selectionPrioritiesForAttempt(priorities, attempt.number)
		failure := m.candidateFailuresLocked(restrictWebsocket, triedTiers, rules.allowed).latest()
		return nil, WithStoredAuthFailure(newModelCooldownErrorUntil(model, provider, earliest, now), failure)
	}
	if useRPM {
		return nil, newAuthRPMLimitedError(wait, priorities...)
	}
	return nil, newAuthRequestLimitedError(requestLimited)
}

func (m *modelScheduler) pickPrioritiesLocked(priorities []int, ws bool, attempt *schedulerAttempt, rules candidateRules) (*Auth, bool, authRequestLimitBlock) {
	var rpmLimited bool
	var requestLimited authRequestLimitBlock
	for _, priority := range selectionPrioritiesForAttempt(priorities, attempt.number) {
		picked, limited, block := m.pickReadyAtPriorityLocked(ws, priority, attempt.tier(priority), rules, attempt.scheduler.limiters())
		if picked != nil {
			return picked, false, authRequestLimitBlock{}
		}
		rpmLimited = rpmLimited || limited
		requestLimited = earlierAuthRequestLimitBlock(requestLimited, block)
	}
	return nil, rpmLimited, requestLimited
}

// The first available capacity wins. Equal resets retain the more specific
// request limit. Call only if at least one limit has blocked the attempt.
func selectionReset(block authRequestLimitBlock, rpmLimited bool, limits selectionLimiters) (time.Duration, time.Time, bool) {
	if !block.limited() {
		now := fillFirstLimiterNow(limits.rpm)
		return fillFirstRPMRetryAfterAt(limits.rpm, now), now, true
	}
	now := limits.requests.nowTime()
	if rpmLimited {
		if wait := fillFirstRPMRetryAfterAt(limits.rpm, now); wait < block.resetIn {
			return wait, now, true
		}
	}
	return block.resetIn, now, false
}
