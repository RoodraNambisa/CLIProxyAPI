package auth

import (
	"container/heap"
	"sort"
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

func (m *modelScheduler) readyPrioritiesLocked(preferWebsocket bool, predicate func(*scheduledAuth) bool) []int {
	if m == nil {
		return nil
	}
	if preferWebsocket {
		priorities := make([]int, 0, len(m.priorityOrder))
		// When downstream is websocket and Codex supports websocket transport, prefer websocket-enabled
		// credentials even if they are in a lower priority tier than HTTP-only credentials.
		for _, priority := range m.priorityOrder {
			bucket := m.readyByPriority[priority]
			if bucket == nil {
				continue
			}
			if bucket.ws.pickFirst(predicate) != nil {
				priorities = append(priorities, priority)
			}
		}
		if len(priorities) > 0 {
			return priorities
		}
	}
	priorities := make([]int, 0, len(m.priorityOrder))
	for _, priority := range m.priorityOrder {
		bucket := m.readyByPriority[priority]
		if bucket == nil {
			continue
		}
		if bucket.all.pickFirst(predicate) != nil {
			priorities = append(priorities, priority)
		}
	}
	return priorities
}

func (m *modelScheduler) candidatePrioritiesLocked(preferWebsocket bool, predicate func(*scheduledAuth) bool) []int {
	priorities, _ := m.candidatePrioritiesAndWebsocketRestrictionLocked(preferWebsocket, predicate, predicate)
	return priorities
}

func (m *modelScheduler) candidatePrioritiesAndWebsocketRestrictionLocked(preferWebsocket bool, priorityPredicate func(*scheduledAuth) bool, pickPredicate func(*scheduledAuth) bool) ([]int, bool) {
	if m == nil {
		return nil, false
	}
	if preferWebsocket {
		if readyPriorities := m.readyWebsocketPrioritiesLocked(pickPredicate); len(readyPriorities) > 0 {
			priorities := m.candidatePrioritiesForWebsocketLocked(pickPredicate)
			if len(priorities) > 0 {
				return priorities, true
			}
		}
	}
	return m.candidatePrioritiesForAllLocked(priorityPredicate), false
}

func (m *modelScheduler) readyWebsocketPrioritiesLocked(predicate func(*scheduledAuth) bool) []int {
	if m == nil {
		return nil
	}
	prioritySet := make(map[int]struct{})
	for priority, bucket := range m.readyByPriority {
		if bucket != nil && bucket.ws.pickFirst(predicate) != nil {
			prioritySet[priority] = struct{}{}
		}
	}
	return sortedPrioritySet(prioritySet)
}

func (m *modelScheduler) candidatePrioritiesForWebsocketLocked(predicate func(*scheduledAuth) bool) []int {
	return m.candidatePrioritiesFromIndexesLocked(true, predicate)
}

func (m *modelScheduler) candidatePrioritiesForAllLocked(predicate func(*scheduledAuth) bool) []int {
	return m.candidatePrioritiesFromIndexesLocked(false, predicate)
}

func (m *modelScheduler) candidatePrioritiesFromIndexesLocked(websocket bool, predicate func(*scheduledAuth) bool) []int {
	prioritySet := make(map[int]struct{})
	for priority, bucket := range m.readyByPriority {
		if bucket == nil {
			continue
		}
		view := &bucket.all
		if websocket {
			view = &bucket.ws
		}
		if view.pickFirst(predicate) != nil {
			prioritySet[priority] = struct{}{}
		}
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
	sort.Slice(priorities, func(i, j int) bool {
		return priorities[i] > priorities[j]
	})
	return priorities
}

// pickReadyAtPriorityLocked selects the next ready auth from a specific priority bucket.
// The caller must ensure expired entries are already promoted when needed.
func (m *modelScheduler) pickReadyAtPriorityLocked(preferWebsocket bool, priority int, strategy schedulerStrategy, fillFirstRange int, fillFirstPerAuthRPM int, rpmLimiter *fillFirstMinuteLimiter, requestLimitForAuth func(*Auth) authRequestLimitPolicy, requestLimiter *authRequestWindowLimiter, membershipPredicate func(*scheduledAuth) bool, pickPredicate func(*scheduledAuth) bool, groupMember ...func(*scheduledAuth) bool) (*Auth, bool, authRequestLimitBlock) {
	if m == nil {
		return nil, false, authRequestLimitBlock{}
	}
	if strategy == schedulerStrategyFillFirst &&
		(normalizeFillFirstRangeValue(fillFirstRange) > 1 ||
			normalizeFillFirstPerAuthRPMValue(fillFirstPerAuthRPM) > 0) {
		return m.pickFillFirstAtPriorityLocked(preferWebsocket, priority, fillFirstRange, fillFirstPerAuthRPM, rpmLimiter, requestLimitForAuth, requestLimiter, membershipPredicate, pickPredicate, groupMember...)
	}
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
	picked, requestBlock := view.pickWithRequestLimit(strategy, pickPredicate, requestLimitForAuth, requestLimiter)
	if picked == nil || picked.auth == nil {
		return nil, false, requestBlock
	}
	return picked.auth, false, authRequestLimitBlock{}
}

func (m *modelScheduler) pickFillFirstAtPriorityLocked(preferWebsocket bool, priority int, fillFirstRange int, fillFirstPerAuthRPM int, rpmLimiter *fillFirstMinuteLimiter, requestLimitForAuth func(*Auth) authRequestLimitPolicy, requestLimiter *authRequestWindowLimiter, membershipPredicate func(*scheduledAuth) bool, pickPredicate func(*scheduledAuth) bool, groupMember ...func(*scheduledAuth) bool) (*Auth, bool, authRequestLimitBlock) {
	if m == nil {
		return nil, false, authRequestLimitBlock{}
	}
	var capacityView *readyView
	if bucket := m.readyByPriority[priority]; bucket != nil {
		capacityView = &bucket.fill
		if preferWebsocket {
			capacityView = &bucket.fillWS
		}
		if capacityView.limited != nil {
			index := capacityView.requestLimitIndex(requestLimiter, requestLimiter.nowTime())
			if len(index.available) == 0 {
				return nil, false, index.earliestBlock(pickPredicate, requestLimiter.nowTime())
			}
		}
	}
	if capacityView != nil && normalizeFillFirstRangeValue(fillFirstRange) == 1 && normalizeFillFirstPerAuthRPMValue(fillFirstPerAuthRPM) == 0 {
		entry, block := capacityView.pickWithRequestLimit(schedulerStrategyFillFirst, pickPredicate, requestLimitForAuth, requestLimiter)
		if entry != nil {
			return entry.auth, false, authRequestLimitBlock{}
		}
		return nil, false, block
	}
	a, _, rpmLimited, block := pickOrderedFillGroup([]string{""}, []*modelScheduler{m}, priority, preferWebsocket, fillFirstRange, fillFirstPerAuthRPM, rpmLimiter, requestLimitForAuth, requestLimiter, membershipPredicate, pickPredicate, groupMember...)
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
