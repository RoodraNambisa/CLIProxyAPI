package auth

import (
	"container/heap"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"time"
)

// rebuildIndexesLocked reconstructs ready and blocked views from the current entry map.
func (m *modelScheduler) rebuildIndexesLocked() {
	cursorStates := make(map[int]readyBucketCursorState, len(m.readyByPriority))
	for priority, bucket := range m.readyByPriority {
		if bucket == nil {
			continue
		}
		cursorStates[priority] = readyBucketCursorState{
			all: snapshotReadyViewCursors(bucket.all),
			ws:  snapshotReadyViewCursors(bucket.ws),
		}
	}

	m.readyByPriority = make(map[int]*readyBucket)
	m.priorityOrder = m.priorityOrder[:0]
	m.blocked = m.blocked[:0]
	clear(m.expiring)
	m.expiring = m.expiring[:0]
	priorityBuckets := make(map[int][]*scheduledAuth)
	m.fillMembers = make(map[int][]*scheduledAuth)
	m.fillMembersWS = make(map[int][]*scheduledAuth)
	for _, entry := range m.entries {
		if entry == nil || entry.auth == nil {
			continue
		}
		if entryCandidateForPriority(entry, nil) {
			m.fillMembers[entry.meta.priority] = append(m.fillMembers[entry.meta.priority], entry)
		}
		entry.expiryIndex = -1
		switch entry.state {
		case scheduledStateReady:
			if entry.meta.hasAccessTokenExpiry {
				entry.expiryIndex = len(m.expiring)
				m.expiring = append(m.expiring, entry)
			}
			priority := entry.meta.priority
			priorityBuckets[priority] = append(priorityBuckets[priority], entry)
		case scheduledStateCooldown, scheduledStateBlocked:
			m.blocked = append(m.blocked, entry)
		}
	}
	for priority, entries := range m.fillMembers {
		sort.Slice(entries, func(i, j int) bool { return fillOrderLess(entries[i].auth, entries[j].auth) })
		for _, entry := range entries {
			if entry.meta.websocketEnabled {
				m.fillMembersWS[priority] = append(m.fillMembersWS[priority], entry)
			}
		}
	}
	heap.Init(&m.expiring)
	for priority, entries := range priorityBuckets {
		sort.Slice(entries, func(i, j int) bool {
			return entries[i].auth.ID < entries[j].auth.ID
		})
		bucket := buildReadyBucket(entries)
		if cursorState, ok := cursorStates[priority]; ok && bucket != nil {
			restoreReadyViewCursors(&bucket.all, cursorState.all)
			restoreReadyViewCursors(&bucket.ws, cursorState.ws)
		}
		m.readyByPriority[priority] = bucket
		m.priorityOrder = append(m.priorityOrder, priority)
	}
	sort.Slice(m.priorityOrder, func(i, j int) bool {
		return m.priorityOrder[i] > m.priorityOrder[j]
	})
	sort.Slice(m.blocked, func(i, j int) bool { return cooldownBefore(m.blocked[i], m.blocked[j]) })
	if m.requiresUpload {
		m.uploadBlockedByPriority = make(map[int][]*scheduledAuth)
		for _, entry := range m.blocked {
			if entry.nextRetryAt.IsZero() {
				break
			}
			priority := entry.meta.priority
			m.uploadBlockedByPriority[priority] = append(m.uploadBlockedByPriority[priority], entry)
		}
	}
}

// buildReadyBucket prepares the general and websocket-only ready views for one priority bucket.
func buildReadyBucket(entries []*scheduledAuth) *readyBucket {
	bucket := &readyBucket{}
	bucket.all = buildReadyView(entries)
	wsEntries := make([]*scheduledAuth, 0, len(entries))
	for _, entry := range entries {
		if entry != nil && entry.meta != nil && entry.meta.websocketEnabled {
			wsEntries = append(wsEntries, entry)
		}
	}
	bucket.ws = buildReadyView(wsEntries)
	fill := append([]*scheduledAuth(nil), entries...)
	sort.Slice(fill, func(i, j int) bool { return fillOrderLess(fill[i].auth, fill[j].auth) })
	bucket.fill = buildReadyView(fill)
	fillWS := append([]*scheduledAuth(nil), wsEntries...)
	sort.Slice(fillWS, func(i, j int) bool { return fillOrderLess(fillWS[i].auth, fillWS[j].auth) })
	bucket.fillWS = buildReadyView(fillWS)
	return bucket
}

// buildReadyView creates a flat selection view.
func buildReadyView(entries []*scheduledAuth) readyView {
	return readyView{flat: append([]*scheduledAuth(nil), entries...)}
}

// pickFirst returns the first ready entry that satisfies predicate without advancing cursors.
func (v *readyView) pickFirst(predicate func(*scheduledAuth) bool) *scheduledAuth {
	for _, entry := range v.flat {
		if predicate == nil || predicate(entry) {
			return entry
		}
	}
	return nil
}

// pickRoundRobin returns the next ready entry using flat round-robin traversal.
func (v *readyView) pickRoundRobin(predicate func(*scheduledAuth) bool) *scheduledAuth {
	if len(v.flat) == 0 {
		return nil
	}
	start := v.successorIndex()
	for offset := 0; offset < len(v.flat); offset++ {
		index := (start + offset) % len(v.flat)
		entry := v.flat[index]
		if predicate != nil && !predicate(entry) {
			continue
		}
		v.lastPicked, v.lastPosition = entry.auth.ID, index
		return entry
	}
	return nil
}

// Positions are only a hint. After a rebuild, a cooldown edit or an explicit
// selection the previous ID still determines the correct successor.
func (v *readyView) successorIndex() int {
	if v.lastPicked != "" && v.lastPosition >= 0 && v.lastPosition < len(v.flat) && v.flat[v.lastPosition].auth.ID == v.lastPicked {
		return (v.lastPosition + 1) % len(v.flat)
	}
	return scheduledSuccessorIndex(v.flat, v.lastPicked)
}

func scheduledSuccessorIndex(entries []*scheduledAuth, lastID string) int {
	if lastID == "" {
		return 0
	}
	index := sort.Search(len(entries), func(i int) bool { return entries[i].auth.ID > lastID })
	if index == len(entries) {
		return 0
	}
	return index
}

func (v *readyView) pickRandom(predicate func(*scheduledAuth) bool) *scheduledAuth {
	if len(v.flat) == 0 {
		return nil
	}
	candidates := make([]*scheduledAuth, 0, len(v.flat))
	for _, entry := range v.flat {
		if predicate != nil && !predicate(entry) {
			continue
		}
		candidates = append(candidates, entry)
	}
	if len(candidates) == 0 {
		return nil
	}
	return candidates[rand.IntN(len(candidates))]
}

func (v *readyView) pickWithRequestLimit(strategy schedulerStrategy, predicate func(*scheduledAuth) bool, requestLimitForAuth func(*Auth) authRequestLimitPolicy, limiter *authRequestWindowLimiter) (*scheduledAuth, authRequestLimitBlock) {
	if v == nil || len(v.flat) == 0 {
		return nil, authRequestLimitBlock{}
	}
	started := time.Now()
	now := started
	if limiter != nil && limiter.now != nil {
		now = limiter.now()
	}
	defer observeSelectionTime(&limiter.counters().candidateNanos, started)
	requestLimited := authRequestLimitBlock{}
	var index *requestLimitReadyIndex
	if v.limited != nil {
		index = v.requestLimitIndex(limiter, now)
	}
	if index != nil && len(index.available) == 0 {
		return nil, index.earliestBlock(predicate, now)
	}
	tryEntry := func(entry *scheduledAuth) bool {
		limiter.counters().candidates.Add(1)
		if entry == nil || entry.auth == nil || (predicate != nil && !predicate(entry)) {
			return false
		}
		policy := authRequestLimitPolicy{}
		if requestLimitForAuth != nil {
			policy = requestLimitForAuth(entry.auth)
		}
		acquired, block, exhaustedUntil := limiter.tryAcquireIndexedAt(entry.auth.ID, policy, now)
		if !acquired {
			requestLimited = earlierAuthRequestLimitBlock(requestLimited, block)
			if block.limited() {
				if index == nil {
					index = v.requestLimitIndex(limiter, now)
				}
				index.exclude(entry, block, now)
			}
		} else if !exhaustedUntil.IsZero() {
			if index == nil {
				index = v.requestLimitIndex(limiter, now)
			}
			index.exclude(entry, limiter.requestBlock(entry.auth.ID, policy, exhaustedUntil.Sub(now)), now)
		}
		return acquired
	}
	switch strategy {
	case schedulerStrategyWeightedRoundRobin:
		if picked := v.pickWeightedCandidate(index, predicate, tryEntry); picked != nil {
			return picked, authRequestLimitBlock{}
		}
	case schedulerStrategyFillFirst:
		for position := 0; position < len(v.flat); {
			if index != nil {
				position = index.nextOrdered(position, false)
				if position < 0 {
					break
				}
			}
			entry := v.flat[position]
			position++
			if tryEntry(entry) {
				return entry, authRequestLimitBlock{}
			}
		}
	case schedulerStrategyRandom:
		// Rejection sampling stays uniform and avoids copying a large ready
		// pool for the common case. The bounded fallback handles sparse pools.
		for attemptsWithoutExclusion := 0; attemptsWithoutExclusion < 8; {
			available := v.flat
			if index != nil {
				available = index.available
			}
			if len(available) == 0 {
				break
			}
			entry := available[rand.IntN(len(available))]
			if tryEntry(entry) {
				return entry, authRequestLimitBlock{}
			}
			// An authoritative exclusion makes progress without copying the
			// remaining pool. Only request-local rejection needs a fallback.
			if index == nil || len(index.available) >= len(available) {
				attemptsWithoutExclusion++
			}
		}
		available := v.flat
		if index != nil {
			available = index.available
		}
		candidates := make([]*scheduledAuth, 0, len(available))
		for _, entry := range available {
			if entry != nil && entry.auth != nil && (predicate == nil || predicate(entry)) {
				candidates = append(candidates, entry)
			}
		}
		for len(candidates) > 0 {
			index := rand.IntN(len(candidates))
			entry := candidates[index]
			if tryEntry(entry) {
				return entry, authRequestLimitBlock{}
			}
			candidates[index] = candidates[len(candidates)-1]
			candidates = candidates[:len(candidates)-1]
		}
		requestLimited = earlierAuthRequestLimitBlock(requestLimited, index.earliestBlock(predicate, now))
	default:
		start := v.successorIndex()
		count := len(v.flat)
		if index != nil {
			count = len(index.available)
		}
		for attempt, position := 0, start; attempt < count; attempt++ {
			if index != nil {
				position = index.nextOrdered(position, true)
				if position < 0 {
					break
				}
			}
			entry := v.flat[position]
			if tryEntry(entry) {
				v.lastPicked, v.lastPosition = entry.auth.ID, position
				return entry, authRequestLimitBlock{}
			}
			position = (position + 1) % len(v.flat)
		}
	}
	return nil, earlierAuthRequestLimitBlock(requestLimited, index.earliestBlock(predicate, now))
}

// Equal scores use ID order even when capacity changes have swapped available
// entries. Only sort the private candidate slice, preserving index positions.
func orderWeightedCandidates(candidates []*Auth) {
	byID := func(a, b *Auth) int { return strings.Compare(a.ID, b.ID) }
	if !slices.IsSortedFunc(candidates, byID) {
		slices.SortFunc(candidates, byID)
	}
}

// Keep weighted candidate construction off the stack of the common selectors.
func (v *readyView) pickWeightedCandidate(index *requestLimitReadyIndex, predicate func(*scheduledAuth) bool, tryEntry func(*scheduledAuth) bool) *scheduledAuth {
	eligible := v.flat
	if index != nil {
		eligible = index.available
	}
	candidates := make([]*Auth, 0, len(eligible))
	entries := make(map[string]*scheduledAuth, len(eligible))
	for _, entry := range eligible {
		if entry != nil && entry.auth != nil && authWeight(entry.auth) > 0 && (predicate == nil || predicate(entry)) {
			candidates = append(candidates, entry.auth)
			entries[entry.auth.ID] = entry
		}
	}
	if index != nil {
		orderWeightedCandidates(candidates)
	}
	if picked := v.weighted.pickAccepted(candidates, func(candidate *Auth) bool { return tryEntry(entries[candidate.ID]) }); picked != nil {
		return entries[picked.ID]
	}
	return nil
}
