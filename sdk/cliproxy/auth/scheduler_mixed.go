package auth

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// pickMixed returns the next auth and provider for a mixed-provider request.
func (s *authScheduler) pickMixed(ctx context.Context, providers []string, model string, opts cliproxyexecutor.Options, tried map[string]struct{}, authAllowed ...func(*Auth) bool) (*Auth, string, error) {
	if err := schedulerContextError(ctx); err != nil {
		return nil, "", err
	}
	if s == nil {
		return nil, "", &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	normalized := normalizeProviderKeys(providers)
	if len(normalized) == 0 {
		return nil, "", &Error{Code: "provider_not_found", Message: "no provider supplied"}
	}
	if len(normalized) == 1 {
		// When a single provider is eligible, reuse pickSingle so provider-specific preferences
		// (for example Codex websocket transport) are applied consistently.
		providerKey := normalized[0]
		picked, errPick := s.pickSingle(ctx, providerKey, model, opts, tried, authAllowed...)
		if errPick != nil {
			return nil, "", errPick
		}
		if picked == nil {
			return nil, "", &Error{Code: "auth_not_found", Message: "no auth available"}
		}
		return picked, providerKey, nil
	}
	modelKey := canonicalModelKey(model)
	lockStarted := time.Now()
	s.mu.RLock()
	observeSelectionTime(&s.requestLimiter.counters().schedulerLockWait, lockStarted)
	defer s.mu.RUnlock()
	if err := schedulerContextError(ctx); err != nil {
		return nil, "", err
	}
	attempt := s.attemptLocked(ctx, modelKey, opts, tried, authAllowed)
	rules := attempt.candidates()
	rules.groupMember = realtimeFillMember(s.models, opts.SourceFormat, modelKey, authAllowed)
	pinnedAuthID := attempt.pinned
	if pinnedAuthID != "" {
		providerKey := s.authProviders[pinnedAuthID]
		providerState := s.providers[providerKey]
		if providerKey == "" || !containsProvider(normalized, providerKey) {
			return nil, "", &Error{Code: "auth_not_found", Message: "no auth available"}
		}
		if providerState == nil {
			return nil, "", &Error{Code: "auth_not_found", Message: "no auth available"}
		}
		lockStarted = time.Now()
		providerState.mu.Lock()
		observeSelectionTime(&s.requestLimiter.counters().providerLockWait, lockStarted)
		defer providerState.mu.Unlock()
		if err := schedulerContextError(ctx); err != nil {
			return nil, "", err
		}
		shard := providerState.ensureModelLocked(modelKey, time.Now(), cliproxyexecutor.ChatGPTWebUploadRequired(opts))
		if selected, err, ok := shard.tryPinnedLocked(&attempt, rules); ok {
			if err != nil {
				return nil, "", err
			}
			return selected, providerKey, nil
		}
		picked, err := shard.selectForAttemptLocked("mixed", model, false, &attempt, rules)
		if err != nil {
			return nil, "", err
		}
		return picked, providerKey, nil
	}
	providerStates := make(map[string]*providerScheduler, len(normalized))
	for _, providerKey := range normalized {
		if providerState := s.providers[providerKey]; providerState != nil {
			providerStates[providerKey] = providerState
		}
	}

	candidateShards := make([]*modelScheduler, len(normalized))
	prioritySet := make(map[int]struct{})
	lockStarted = time.Now()
	lockedProviders := lockProviderSchedulers(providerStates)
	observeSelectionTime(&s.requestLimiter.counters().providerLockWait, lockStarted)
	defer unlockProviderSchedulers(lockedProviders)
	if err := schedulerContextError(ctx); err != nil {
		return nil, "", err
	}
	// Token and cooldown deadlines can pass while waiting for a provider.
	// Evaluate all shards against one instant after the last lock is held.
	now := time.Now()
	for providerIndex, providerKey := range normalized {
		providerState := providerStates[providerKey]
		if providerState == nil {
			continue
		}
		shard := providerState.ensureModelLocked(modelKey, now, cliproxyexecutor.ChatGPTWebUploadRequired(opts))
		candidateShards[providerIndex] = shard
		if shard == nil {
			continue
		}
		for _, priority := range shard.candidatePrioritiesLocked(false, rules.member) {
			prioritySet[priority] = struct{}{}
		}
	}

	prioritiesToTry := selectionPrioritiesForAttempt(sortedPrioritySet(prioritySet), attempt.number)
	if len(prioritiesToTry) == 0 {
		return nil, "", mixedUnavailableErrorFromShardsWithPredicate(normalized, candidateShards, model, rules.allowed)
	}

	cursor := strings.Join(normalized, ",") + ":" + modelKey
	round := mixedRound{providers: normalized, shards: candidateShards}
	rpmLimited := false
	for _, priority := range prioritiesToTry {
		var picked *Auth
		var provider string
		tier := attempt.tier(priority)
		switch tier.strategy {
		case schedulerStrategyWeightedRoundRobin:
			var err error
			picked, provider, err = round.weighted(ctx, s, cursor, priority, rules)
			if err != nil {
				return nil, "", err
			}
		case schedulerStrategyRandom:
			picked, provider = round.random(priority, rules, s.requestLimiter)
		case schedulerStrategyFillFirst:
			var limited bool
			var block authRequestLimitBlock
			picked, provider, limited, block = pickMixedFillFirstAtPriorityLocked(normalized, candidateShards, priority, tier, rules, s.limiters())
			rpmLimited = rpmLimited || limited
			round.noteBlock(block)
		default:
			picked, provider = round.roundRobin(s, cursor, priority, rules)
		}
		if picked != nil {
			return picked, provider, nil
		}
	}
	if rpmLimited || round.blocked.limited() {
		return nil, "", round.limitError(model, prioritiesToTry, rpmLimited, rules.allowed, s.limiters())
	}
	return nil, "", mixedUnavailableErrorFromShardsForAttempt(normalized, candidateShards, model, rules.member, rules.allowed, attempt.number)
}

// mixedRound borrows the provider shards only while the scheduler read lock
// and all provider locks are held. Only cursor updates take mixedCursorMu.
type mixedRound struct {
	providers []string
	shards    []*modelScheduler
	blocked   authRequestLimitBlock
}

func (r *mixedRound) noteBlock(b authRequestLimitBlock) {
	r.blocked = earlierAuthRequestLimitBlock(r.blocked, b)
}

func (r *mixedRound) random(priority int, f candidateRules, limiter *authRequestWindowLimiter) (*Auth, string) {
	views := make([]mixedRandomReadyView, 0, len(r.providers))
	for i, shard := range r.shards {
		if shard == nil {
			continue
		}
		if bucket := shard.readyByPriority[priority]; bucket != nil {
			views = append(views, mixedRandomReadyView{provider: r.providers[i], view: &bucket.all})
		}
	}
	auth, provider, block := pickMixedRandomWithRequestLimits(views, f.allowed, f.policy, limiter)
	r.noteBlock(block)
	return auth, provider
}

func (r *mixedRound) weighted(ctx context.Context, s *authScheduler, cursor string, priority int, f candidateRules) (*Auth, string, error) {
	candidates := make([]*Auth, 0)
	owners := make(map[string]int)
	for i, shard := range r.shards {
		if shard == nil {
			continue
		}
		ready, blocked := shard.readyEntriesAtPriorityLocked(false, priority, f.allowed)
		r.noteBlock(blocked)
		for _, entry := range ready {
			if entry != nil && entry.auth != nil && authWeight(entry.auth) > 0 {
				candidates = append(candidates, entry.auth)
				owners[entry.auth.ID] = i
			}
		}
	}
	orderWeightedCandidates(candidates)
	s.mixedCursorMu.Lock()
	defer s.mixedCursorMu.Unlock()
	if err := schedulerContextError(ctx); err != nil {
		return nil, "", err
	}
	if s.mixedWeightedStates == nil {
		s.mixedWeightedStates = make(map[string]*smoothWeightedState)
	}
	stateKey := cursor + ":" + fmt.Sprint(priority)
	if s.mixedWeightedStates[stateKey] == nil {
		if len(s.mixedWeightedStates) >= 4096 {
			clear(s.mixedWeightedStates)
		}
		s.mixedWeightedStates[stateKey] = &smoothWeightedState{}
	}
	state := s.mixedWeightedStates[stateKey]

	picked := state.pickAccepted(candidates, func(candidate *Auth) bool {
		acquired, block := s.requestLimiter.tryAcquireAt(candidate.ID, f.policy(candidate), s.requestLimiter.nowTime())
		r.noteBlock(block)
		if !acquired && block.limited() {
			shard := r.shards[owners[candidate.ID]]
			if bucket := shard.readyByPriority[priority]; bucket != nil {
				bucket.all.requestLimitIndex(s.requestLimiter, s.requestLimiter.nowTime()).exclude(shard.entries[candidate.ID], block, s.requestLimiter.nowTime())
			}
		}
		return acquired
	})
	if picked == nil {
		return nil, "", nil
	}
	return picked, r.providers[owners[picked.ID]], nil
}

func (r *mixedRound) readyCount(shard *modelScheduler, limiter *authRequestWindowLimiter, priority int, allowed func(*scheduledAuth) bool) int {
	if shard == nil {
		return 0
	}
	bucket := shard.readyByPriority[priority]
	if bucket == nil || bucket.all.limited == nil {
		return shard.readyCountAtPriorityLocked(false, priority, allowed)
	}
	index := bucket.all.requestLimitIndex(limiter, limiter.nowTime())
	r.noteBlock(index.earliestBlock(allowed, limiter.nowTime()))
	count := 0
	for _, entry := range index.available {
		if allowed == nil || allowed(entry) {
			count++
		}
	}
	return count
}

// One prefix sum encodes the weight and both endpoints of every provider's
// segment. Empty or missing providers own no slots, even after wrapping.
func (r *mixedRound) roundRobin(s *authScheduler, cursor string, priority int, f candidateRules) (*Auth, string) {
	bounds := make([]int, len(r.shards)+1)
	for i, shard := range r.shards {
		bounds[i+1] = bounds[i] + r.readyCount(shard, s.requestLimiter, priority, f.allowed)
	}
	total := bounds[len(r.shards)]
	if total == 0 {
		return nil, ""
	}
	s.mixedCursorMu.Lock()
	defer s.mixedCursorMu.Unlock()
	slot := s.mixedCursors[cursor] % total
	first := sort.Search(len(r.shards), func(i int) bool { return slot < bounds[i+1] })
	for offset := range r.shards {
		i := (first + offset) % len(r.shards)
		if bounds[i] == bounds[i+1] {
			continue
		}
		if i != first {
			slot = bounds[i]
		}
		picked, _, block := r.shards[i].pickReadyAtPriorityLocked(false, priority, tierSelection{strategy: schedulerStrategyRoundRobin}, f, s.limiters())
		r.noteBlock(block)
		if picked != nil {
			s.mixedCursors[cursor] = slot + 1
			return picked, r.providers[i]
		}
	}
	return nil, ""
}

// Honor the earliest reset. An earlier cooldown supersedes a rate-limit
// response, and equal request and RPM resets prefer the request limit.
func (r *mixedRound) limitError(model string, priorities []int, rpmLimited bool, allowed func(*scheduledAuth) bool, limits selectionLimiters) error {
	wait, now, useRPM := selectionReset(r.blocked, rpmLimited, limits)
	earliest := mixedBlockedEarliestAtPrioritiesLocked(r.shards, priorities, allowed)
	if cooldownBeforeRPMReset(earliest, wait, now) {
		return WithStoredAuthFailure(newModelCooldownErrorUntil(model, "", earliest, now), mixedCandidateFailuresLocked(r.shards, priorities, allowed).latest())
	}
	if useRPM {
		return newAuthRPMLimitedError(wait, priorities...)
	}
	return newAuthRequestLimitedError(r.blocked)
}

type mixedFillFirstEntry struct {
	entry       *scheduledAuth
	providerKey string
}

func pickMixedFillFirstAtPriorityLocked(providers []string, shards []*modelScheduler, priority int, tier tierSelection, rules candidateRules, limits selectionLimiters) (*Auth, string, bool, authRequestLimitBlock) {
	if !tier.grouped() {
		return pickMixedOrderedFillHead(providers, shards, priority, rules, limits.requests)
	}
	return pickOrderedFillGroup(providers, shards, priority, false, tier, rules, limits)
}

func mixedBlockedEarliestAtPrioritiesLocked(candidateShards []*modelScheduler, priorities []int, predicate func(*scheduledAuth) bool) time.Time {
	var earliest time.Time
	for _, priority := range priorities {
		for _, shard := range candidateShards {
			if shard == nil {
				continue
			}
			if next, okNext := shard.blockedEarliestAtPriorityLocked(false, priority, predicate); okNext && (earliest.IsZero() || next.Before(earliest)) {
				earliest = next
			}
		}
	}
	return earliest
}

// mixedUnavailableErrorFromShards synthesizes the mixed-provider cooldown or unavailable error.
func mixedUnavailableErrorFromShards(providers []string, candidateShards []*modelScheduler, model string, tried map[string]struct{}) error {
	return mixedUnavailableErrorFromShardsWithPredicate(providers, candidateShards, model, triedPredicate(tried))
}

func mixedUnavailableErrorFromShardsWithPredicate(providers []string, candidateShards []*modelScheduler, model string, predicate func(*scheduledAuth) bool) error {
	now := time.Now()
	total := 0
	cooldownCount := 0
	earliest := time.Time{}
	for providerIndex, providerKey := range providers {
		_ = providerKey
		var shard *modelScheduler
		if providerIndex < len(candidateShards) {
			shard = candidateShards[providerIndex]
		}
		if shard == nil {
			continue
		}
		localTotal, localCooldownCount, localEarliest := shard.availabilitySummaryLocked(predicate)
		total += localTotal
		cooldownCount += localCooldownCount
		if !localEarliest.IsZero() && (earliest.IsZero() || localEarliest.Before(earliest)) {
			earliest = localEarliest
		}
	}
	if total == 0 {
		return &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	failures := mixedCandidateFailuresLocked(candidateShards, nil, predicate)
	if cooldownCount == total && !earliest.IsZero() {
		resetIn := earliest.Sub(now)
		if resetIn < 0 {
			resetIn = 0
		}
		return WithStoredAuthFailure(newModelCooldownError(model, "", resetIn), failures.latest())
	}
	return WithStoredAuthFailure(&Error{Code: "auth_unavailable", Message: "no auth available"}, failures.latest())
}

func mixedUnavailableErrorFromShardsForAttempt(providers []string, candidateShards []*modelScheduler, model string, priorityPredicate func(*scheduledAuth) bool, pickPredicate func(*scheduledAuth) bool, selectionAttempt int) error {
	prioritySet := make(map[int]struct{})
	for _, shard := range candidateShards {
		if shard == nil {
			continue
		}
		for _, priority := range shard.candidatePrioritiesLocked(false, priorityPredicate) {
			prioritySet[priority] = struct{}{}
		}
	}
	if len(prioritySet) == 0 {
		return mixedUnavailableErrorFromShardsWithPredicate(providers, candidateShards, model, pickPredicate)
	}
	priorities := make([]int, 0, len(prioritySet))
	for priority := range prioritySet {
		priorities = append(priorities, priority)
	}
	sort.Slice(priorities, func(i, j int) bool {
		return priorities[i] > priorities[j]
	})
	prioritiesToTry := selectionPrioritiesForAttempt(priorities, selectionAttempt)
	if len(prioritiesToTry) == 0 {
		return mixedUnavailableErrorFromShardsWithPredicate(providers, candidateShards, model, pickPredicate)
	}
	failures := mixedCandidateFailuresLocked(candidateShards, prioritiesToTry, pickPredicate)
	now := time.Now()
	var earliest time.Time
	for _, priority := range prioritiesToTry {
		for _, shard := range candidateShards {
			if shard == nil {
				continue
			}
			if next, okNext := shard.blockedEarliestAtPriorityLocked(false, priority, pickPredicate); okNext && (earliest.IsZero() || next.Before(earliest)) {
				earliest = next
			}
		}
	}
	if !earliest.IsZero() {
		resetIn := earliest.Sub(now)
		if resetIn < 0 {
			resetIn = 0
		}
		return WithStoredAuthFailure(newModelCooldownError(model, "", resetIn), failures.latest())
	}
	return WithStoredAuthFailure(&Error{Code: "auth_unavailable", Message: "no auth available"}, failures.latest())
}
