package auth

import (
	"container/heap"
	"slices"
	"time"
)

// upsertEntryLocked updates or inserts one auth entry and rebuilds indexes when ordering changes.
func (m *modelScheduler) upsertEntryLocked(meta *scheduledAuthMeta, now time.Time) {
	if m == nil || meta == nil || meta.auth == nil {
		return
	}
	entry, ok := m.entries[meta.auth.ID]
	if !ok || entry == nil {
		entry = &scheduledAuth{}
		m.entries[meta.auth.ID] = entry
	}
	previous := *entry
	previousState := entry.state
	previousNextRetryAt := entry.nextRetryAt
	previousPriority := 0
	previousWebsocketEnabled := false
	var previousExpiry time.Time
	previousHasExpiry := false
	if entry.meta != nil {
		previousPriority = entry.meta.priority
		previousWebsocketEnabled = entry.meta.websocketEnabled
		previousExpiry = entry.meta.accessTokenExpiresAt
		previousHasExpiry = entry.meta.hasAccessTokenExpiry
	}

	entry.applyMeta(meta, m.modelKey, now, m.requiresUpload)

	stableOrder := ok && previousPriority == meta.priority && previousWebsocketEnabled == meta.websocketEnabled && sameFillRank(previous.auth, entry.auth)
	if stableOrder && previousState == entry.state && previousNextRetryAt.Equal(entry.nextRetryAt) {
		if bucket := m.readyByPriority[meta.priority]; bucket != nil {
			bucket.all.invalidateRequestLimit(meta.auth.ID)
			bucket.ws.invalidateRequestLimit(meta.auth.ID)
			bucket.fill.invalidateRequestLimit(meta.auth.ID)
			bucket.fillWS.invalidateRequestLimit(meta.auth.ID)
		}
		if previousHasExpiry != meta.hasAccessTokenExpiry || !previousExpiry.Equal(meta.accessTokenExpiresAt) {
			m.updateTokenExpiryLocked(entry)
		}
		return
	}
	if stableOrder && m.updateTimedBlockLocked(previous, entry) {
		return
	}
	m.rebuildIndexesLocked()
}

func buildScheduledAuth(meta *scheduledAuthMeta, modelKey string, now time.Time, upload ...bool) *scheduledAuth {
	if meta == nil || meta.auth == nil {
		return nil
	}
	entry := &scheduledAuth{}
	entry.applyMeta(meta, modelKey, now, len(upload) > 0 && upload[0])
	return entry
}

func (e *scheduledAuth) applyMeta(meta *scheduledAuthMeta, modelKey string, now time.Time, upload ...bool) {
	if e == nil || meta == nil || meta.auth == nil {
		return
	}
	e.meta = meta
	e.auth = meta.auth
	e.nextRetryAt = time.Time{}
	blocked, reason, next := isAuthBlockedForModelWithExpiry(meta.auth, modelKey, now, meta.accessTokenExpiresAt, meta.hasAccessTokenExpiry)
	if len(upload) > 0 && upload[0] {
		blocked, reason, next = withChatGPTWebUploadBlock(blocked, reason, next, meta.uploadCooldownUntil, now)
	}
	switch {
	case !blocked:
		e.state = scheduledStateReady
	case reason == blockReasonCooldown:
		e.state = scheduledStateCooldown
		e.nextRetryAt = next
	case reason == blockReasonDisabled:
		e.state = scheduledStateDisabled
	default:
		e.state = scheduledStateBlocked
		e.nextRetryAt = next
	}
}

// removeEntryLocked deletes one auth entry and rebuilds the shard indexes if needed.
func (m *modelScheduler) removeEntryLocked(authID string) {
	if m == nil || authID == "" {
		return
	}
	if _, ok := m.entries[authID]; !ok {
		return
	}
	delete(m.entries, authID)
	m.rebuildIndexesLocked()
}

// promoteExpiredLocked checks only due tokens and cooldowns. With no due work,
// expiry maintenance is constant time regardless of the credential count.
func (m *modelScheduler) promoteExpiredLocked(now time.Time) {
	if m == nil {
		return
	}
	changed := false
	for len(m.expiring) > 0 && !m.expiring[0].meta.accessTokenExpiresAt.After(now) {
		entry := heap.Pop(&m.expiring).(*scheduledAuth)
		entry.state = scheduledStateBlocked
		entry.nextRetryAt = time.Time{}
		changed = true
	}
	// One timer firing is the common case. Keep batch expiry on one
	// rebuild rather than repeatedly shifting an entire tier.
	if !changed && len(m.blocked) > 0 && blockDue(m.blocked[0], now) &&
		(len(m.blocked) == 1 || !blockDue(m.blocked[1], now)) {
		entry := m.blocked[0]
		previous := *entry
		entry.applyMeta(entry.meta, m.modelKey, now, m.requiresUpload)
		if !m.updateTimedBlockLocked(previous, entry) {
			m.rebuildIndexesLocked()
		}
		return
	}
	for _, entry := range m.blocked {
		if entry == nil || entry.auth == nil {
			continue
		}
		if entry.nextRetryAt.IsZero() || entry.nextRetryAt.After(now) {
			break
		}
		entry.applyMeta(entry.meta, m.modelKey, now, m.requiresUpload)
		changed = true
	}
	if changed {
		m.rebuildIndexesLocked()
	}
}

// readyPrioritiesLocked borrows the already sorted index until the provider
// lock is released. Allocate only if filtering leaves a non-contiguous result.
// Callers must not mutate the returned priorities.
func (m *modelScheduler) readyPrioritiesLocked(websocket bool, predicate func(*scheduledAuth) bool) []int {
	if m == nil {
		return nil
	}
	var out []int
	prefix := 0
	for index, priority := range m.priorityOrder {
		bucket := m.readyByPriority[priority]
		if bucket == nil {
			continue
		}
		view := &bucket.all
		if websocket {
			view = &bucket.ws
		}
		if view.pickFirst(predicate) == nil {
			continue
		}
		if index == prefix {
			prefix++
			continue
		}
		if out == nil {
			out = make([]int, prefix, len(m.priorityOrder))
			copy(out, m.priorityOrder[:prefix])
		}
		out = append(out, priority)
	}
	if out != nil {
		return out
	}
	return m.priorityOrder[:prefix:prefix]
}

func (m *modelScheduler) candidatePrioritiesLocked(preferWebsocket bool, predicate func(*scheduledAuth) bool) []int {
	priorities, _ := m.candidatePrioritiesAndWebsocketRestrictionLocked(preferWebsocket, predicate, predicate)
	return priorities
}

func (m *modelScheduler) candidatePrioritiesAndWebsocketRestrictionLocked(preferWebsocket bool, priorityPredicate, pickPredicate func(*scheduledAuth) bool) ([]int, bool) {
	if m == nil {
		return nil, false
	}
	if preferWebsocket {
		// A cooling WebSocket credential alone must not exclude a ready HTTP one.
		if ready := m.readyPrioritiesLocked(true, pickPredicate); len(ready) > 0 {
			return m.includeTimedPrioritiesLocked(ready, true, pickPredicate), true
		}
	}
	return m.candidatePrioritiesFromIndexesLocked(false, priorityPredicate), false
}

func (m *modelScheduler) candidatePrioritiesFromIndexesLocked(websocket bool, predicate func(*scheduledAuth) bool) []int {
	return m.includeTimedPrioritiesLocked(m.readyPrioritiesLocked(websocket, predicate), websocket, predicate)
}

func (m *modelScheduler) includeTimedPrioritiesLocked(ready []int, websocket bool, predicate func(*scheduledAuth) bool) []int {
	if m.requiresUpload {
		if len(m.uploadBlockedByPriority) == 0 {
			return ready
		}
	} else if len(m.blocked) == 0 || m.blocked[0].nextRetryAt.IsZero() {
		return ready
	}
	prioritySet := make(map[int]struct{}, len(ready))
	for _, priority := range ready {
		prioritySet[priority] = struct{}{}
	}
	// Timed blocks still define retry tiers, but permanent/expired blocks at
	// the end of this sorted queue cannot contribute any candidate priority.
	if m.requiresUpload {
		// Reuse the capability index instead of walking a large upload-limited
		// pool when an eligible credential already exists at that priority.
		for priority, entries := range m.uploadBlockedByPriority {
			if _, found := prioritySet[priority]; found {
				continue
			}
			for _, entry := range entries {
				if websocket && !entry.meta.websocketEnabled {
					continue
				}
				if entryCandidateForPriority(entry, predicate) {
					prioritySet[priority] = struct{}{}
					break
				}
			}
		}
		return sortedPrioritySet(prioritySet)
	}
	for _, entry := range m.blocked {
		if entry.nextRetryAt.IsZero() {
			break
		}
		if _, found := prioritySet[entry.meta.priority]; found || websocket && !entry.meta.websocketEnabled {
			continue
		}
		if !entryCandidateForPriority(entry, predicate) {
			continue
		}
		prioritySet[entry.meta.priority] = struct{}{}
	}
	return sortedPrioritySet(prioritySet)
}

func entryCandidateForPriority(entry *scheduledAuth, predicate func(*scheduledAuth) bool) bool {
	if entry == nil || entry.auth == nil || entry.meta == nil {
		return false
	}
	if predicate != nil && !predicate(entry) {
		return false
	}
	switch entry.state {
	case scheduledStateReady:
		return true
	case scheduledStateCooldown, scheduledStateBlocked:
		return !entry.nextRetryAt.IsZero()
	default:
		return false
	}
}

func sortedPrioritySet(prioritySet map[int]struct{}) []int {
	if len(prioritySet) == 0 {
		return nil
	}
	priorities := make([]int, 0, len(prioritySet))
	for priority := range prioritySet {
		priorities = append(priorities, priority)
	}
	slices.Sort(priorities)
	slices.Reverse(priorities)
	return priorities
}

// pickReadyAtPriorityLocked selects the next ready auth from a specific priority bucket.
// The caller must ensure expired entries are already promoted when needed.
func (m *modelScheduler) pickReadyAtPriorityLocked(preferWebsocket bool, priority int, tier tierSelection, rules candidateRules, limits selectionLimiters) (*Auth, bool, authRequestLimitBlock) {
	if m == nil {
		return nil, false, authRequestLimitBlock{}
	}
	if tier.strategy == schedulerStrategyFillFirst && tier.grouped() {
		return m.pickFillFirstAtPriorityLocked(preferWebsocket, priority, tier, rules, limits)
	}
	strategy := tier.strategy
	bucket := m.readyByPriority[priority]
	if bucket == nil {
		return nil, false, authRequestLimitBlock{}
	}
	view := &bucket.all
	if preferWebsocket {
		view = &bucket.ws
	}
	if strategy == schedulerStrategyFillFirst {
		view = &bucket.fill
		if preferWebsocket {
			view = &bucket.fillWS
		}
	}
	picked, requestBlock := view.pickWithRequestLimit(strategy, rules.allowed, rules.policy, limits.requests)
	if picked == nil || picked.auth == nil {
		return nil, false, requestBlock
	}
	return picked.auth, false, authRequestLimitBlock{}
}

func (m *modelScheduler) pickFillFirstAtPriorityLocked(preferWebsocket bool, priority int, tier tierSelection, rules candidateRules, limits selectionLimiters) (*Auth, bool, authRequestLimitBlock) {
	if m == nil {
		return nil, false, authRequestLimitBlock{}
	}
	requestLimiter := limits.requests
	var capacityView *readyView
	if bucket := m.readyByPriority[priority]; bucket != nil {
		capacityView = &bucket.fill
		if preferWebsocket {
			capacityView = &bucket.fillWS
		}
		if capacityView.limited != nil {
			index := capacityView.requestLimitIndex(requestLimiter, requestLimiter.nowTime())
			if len(index.available) == 0 {
				return nil, false, index.earliestBlock(rules.allowed, requestLimiter.nowTime())
			}
		}
	}
	if capacityView != nil && !tier.grouped() {
		entry, block := capacityView.pickWithRequestLimit(schedulerStrategyFillFirst, rules.allowed, rules.policy, requestLimiter)
		if entry != nil {
			return entry.auth, false, authRequestLimitBlock{}
		}
		return nil, false, block
	}
	a, _, rpmLimited, block := pickOrderedFillGroup([]string{""}, []*modelScheduler{m}, priority, preferWebsocket, tier, rules, limits)
	return a, rpmLimited, block
}

func (m *modelScheduler) readyCountAtPriorityLocked(preferWebsocket bool, priority int, predicate func(*scheduledAuth) bool) int {
	if m == nil {
		return 0
	}
	bucket := m.readyByPriority[priority]
	if bucket == nil {
		return 0
	}
	view := &bucket.all
	if preferWebsocket {
		view = &bucket.ws
	}
	count := 0
	for _, entry := range view.flat {
		if predicate == nil || predicate(entry) {
			count++
		}
	}
	return count
}

func (m *modelScheduler) readyEntriesAtPriorityLocked(preferWebsocket bool, priority int, predicate func(*scheduledAuth) bool) ([]*scheduledAuth, authRequestLimitBlock) {
	if m == nil {
		return nil, authRequestLimitBlock{}
	}
	bucket := m.readyByPriority[priority]
	if bucket == nil {
		return nil, authRequestLimitBlock{}
	}
	view := &bucket.all
	if preferWebsocket {
		view = &bucket.ws
	}
	eligible := view.flat
	var blocked authRequestLimitBlock
	if view.limited != nil {
		now := view.limited.limiter.nowTime()
		index := view.requestLimitIndex(view.limited.limiter, now)
		eligible = index.available
		blocked = index.earliestBlock(predicate, now)
	}
	out := make([]*scheduledAuth, 0, len(eligible))
	for _, entry := range eligible {
		if predicate != nil && !predicate(entry) {
			continue
		}
		out = append(out, entry)
	}
	return out, blocked
}

// unavailableErrorLocked returns the correct unavailable or cooldown error for the shard.
func (m *modelScheduler) unavailableErrorLocked(provider, model string, predicate func(*scheduledAuth) bool) error {
	now := time.Now()
	total, cooldownCount, earliest := m.availabilitySummaryLocked(predicate)
	if total == 0 {
		return &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	failures := m.candidateFailuresLocked(false, nil, predicate)
	if cooldownCount == total && !earliest.IsZero() {
		providerForError := provider
		if providerForError == "mixed" {
			providerForError = ""
		}
		resetIn := earliest.Sub(now)
		if resetIn < 0 {
			resetIn = 0
		}
		return WithStoredAuthFailure(newModelCooldownError(model, providerForError, resetIn), failures.latest())
	}
	return WithStoredAuthFailure(&Error{Code: "auth_unavailable", Message: "no auth available"}, failures.latest())
}

func (m *modelScheduler) unavailableErrorForAttemptLocked(provider, model string, preferWebsocket bool, selectionAttempt int, priorityPredicate func(*scheduledAuth) bool, pickPredicate func(*scheduledAuth) bool) error {
	now := time.Now()
	priorities, restrictWebsocket := m.candidatePrioritiesAndWebsocketRestrictionLocked(preferWebsocket, priorityPredicate, pickPredicate)
	if len(priorities) == 0 {
		return m.unavailableErrorLocked(provider, model, pickPredicate)
	}
	failures := m.candidateFailuresLocked(restrictWebsocket, selectionPrioritiesForAttempt(priorities, selectionAttempt), pickPredicate)
	earliest := m.blockedEarliestForAttemptLocked(restrictWebsocket, priorities, selectionAttempt, pickPredicate)
	if !earliest.IsZero() {
		return WithStoredAuthFailure(newModelCooldownErrorUntil(model, provider, earliest, now), failures.latest())
	}
	return WithStoredAuthFailure(&Error{Code: "auth_unavailable", Message: "no auth available"}, failures.latest())
}

func (m *modelScheduler) blockedEarliestForAttemptLocked(preferWebsocket bool, priorities []int, selectionAttempt int, predicate func(*scheduledAuth) bool) time.Time {
	var earliest time.Time
	for _, priority := range selectionPrioritiesForAttempt(priorities, selectionAttempt) {
		if next, okNext := m.blockedEarliestAtPriorityLocked(preferWebsocket, priority, predicate); okNext && (earliest.IsZero() || next.Before(earliest)) {
			earliest = next
		}
	}
	return earliest
}

func (m *modelScheduler) blockedEarliestAtPriorityLocked(preferWebsocket bool, priority int, predicate func(*scheduledAuth) bool) (time.Time, bool) {
	if m == nil {
		return time.Time{}, false
	}
	// The blocked queue is already ordered by retry time with permanent
	// exclusions last. Ready credentials cannot contribute a recovery time.
	for _, entry := range m.blocked {
		if entry == nil || entry.auth == nil || entry.meta == nil {
			continue
		}
		if entry.nextRetryAt.IsZero() {
			break
		}
		if entry.meta.priority != priority {
			continue
		}
		if preferWebsocket && !entry.meta.websocketEnabled {
			continue
		}
		if predicate != nil && !predicate(entry) {
			continue
		}
		if entry.state != scheduledStateCooldown && entry.state != scheduledStateBlocked {
			continue
		}
		return entry.nextRetryAt, true
	}
	return time.Time{}, false
}

// availabilitySummaryLocked summarizes total candidates, cooldown count, and earliest retry time.
func (m *modelScheduler) availabilitySummaryLocked(predicate func(*scheduledAuth) bool) (int, int, time.Time) {
	if m == nil {
		return 0, 0, time.Time{}
	}
	total := 0
	cooldownCount := 0
	earliest := time.Time{}
	for _, entry := range m.entries {
		if predicate != nil && !predicate(entry) {
			continue
		}
		total++
		if entry == nil || entry.auth == nil {
			continue
		}
		if entry.state != scheduledStateCooldown {
			continue
		}
		cooldownCount++
		if !entry.nextRetryAt.IsZero() && (earliest.IsZero() || entry.nextRetryAt.Before(earliest)) {
			earliest = entry.nextRetryAt
		}
	}
	return total, cooldownCount, earliest
}
