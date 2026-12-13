package auth

import (
	"slices"
	"sort"
	"time"
)

func blockDue(entry *scheduledAuth, now time.Time) bool {
	return entry != nil && !entry.nextRetryAt.IsZero() && !entry.nextRetryAt.After(now)
}

func cooldownBefore(a, b *scheduledAuth) bool {
	if a.nextRetryAt.Equal(b.nextRetryAt) {
		return a.auth.ID < b.auth.ID
	}
	return !a.nextRetryAt.IsZero() && (b.nextRetryAt.IsZero() || a.nextRetryAt.Before(b.nextRetryAt))
}

func sameFillRank(a, b *Auth) bool {
	if a == nil || b == nil {
		return false
	}
	if a.fillOrderRecord == nil || b.fillOrderRecord == nil {
		return a.fillOrderRecord == b.fillOrderRecord
	}
	return a.fillOrderRecord.Rank == b.fillOrderRecord.Rank
}

// A timed cooldown still contributes to fill groups and retry priorities.
// Only its ready membership, retry position and token timer can change.
// Structural changes and upload-specific views use the complete rebuild.
func (m *modelScheduler) updateTimedBlockLocked(old scheduledAuth, e *scheduledAuth) bool {
	if m.requiresUpload || !entryCandidateForPriority(&old, nil) || !entryCandidateForPriority(e, nil) {
		return false
	}
	if old.state != scheduledStateReady {
		// The element has already been edited in place. Compare it with
		// its old value to search the previous retry order.
		at := sort.Search(len(m.blocked), func(i int) bool { return m.blocked[i] == e || !cooldownBefore(m.blocked[i], &old) })
		if at == len(m.blocked) || m.blocked[at] != e {
			return false
		}
		m.blocked = slices.Delete(m.blocked, at, at+1)
	}
	if e.state != scheduledStateReady {
		at := sort.Search(len(m.blocked), func(i int) bool { return !cooldownBefore(m.blocked[i], e) })
		m.blocked = slices.Insert(m.blocked, at, e)
	}
	if old.state != scheduledStateReady && e.state != scheduledStateReady {
		return true
	}
	m.updateTokenExpiryLocked(e)
	priority := e.meta.priority
	bucket := m.readyByPriority[priority]
	add := e.state == scheduledStateReady
	if bucket == nil {
		if !add {
			return false
		}
		at := sort.Search(len(m.priorityOrder), func(i int) bool { return m.priorityOrder[i] <= priority })
		m.priorityOrder = slices.Insert(m.priorityOrder, at, priority)
		m.readyByPriority[priority] = buildReadyBucket([]*scheduledAuth{e})
		return true
	}
	if !bucket.all.changeReady(e, add, false) || !bucket.fill.changeReady(e, add, true) {
		return false
	}
	if e.meta.websocketEnabled && (!bucket.ws.changeReady(e, add, false) || !bucket.fillWS.changeReady(e, add, true)) {
		return false
	}
	if len(bucket.all.flat) == 0 {
		delete(m.readyByPriority, priority)
		if at := slices.Index(m.priorityOrder, priority); at >= 0 {
			m.priorityOrder = slices.Delete(m.priorityOrder, at, at+1)
		}
	}
	return true
}

// Splice in the same order as buildReadyBucket. The request-limit index
// retains all unrelated denials, release notifications and expiration times.
func (v *readyView) changeReady(e *scheduledAuth, add, byFill bool) bool {
	at := sort.Search(len(v.flat), func(i int) bool {
		if byFill {
			return !fillOrderLess(v.flat[i].auth, e.auth)
		}
		return v.flat[i].auth.ID >= e.auth.ID
	})
	if add {
		v.flat = slices.Insert(v.flat, at, e)
	} else {
		if at == len(v.flat) || v.flat[at] != e {
			return false
		}
		v.flat = slices.Delete(v.flat, at, at+1)
	}
	v.fillRPM = nil
	if v.limited != nil {
		v.limited.changeReady(v.flat, e, at, add)
	}
	return true
}

// The Fenwick prefix before at is unchanged. Rebuild just the shifted
// suffix, without a limiter lookup or a new map for every credential.
func (idx *requestLimitReadyIndex) changeReady(flat []*scheduledAuth, e *scheduledAuth, at int, add bool) {
	id := e.auth.ID
	if add {
		idx.positions[id] = len(idx.available)
		idx.available = append(idx.available, e)
		idx.tree = append(idx.tree, 0)
	} else {
		idx.restore(id)
		pos, last := idx.positions[id], len(idx.available)-1
		idx.available[pos] = idx.available[last]
		idx.positions[idx.available[pos].auth.ID] = pos
		idx.available[last] = nil
		idx.available = idx.available[:last]
		delete(idx.positions, id)
		delete(idx.order, id)
		idx.tree = idx.tree[:len(flat)+1]
	}
	idx.original = flat
	for i := at; i < len(flat); i++ {
		key := flat[i].auth.ID
		idx.order[key] = i
		count := 0
		if _, ok := idx.positions[key]; ok {
			count = 1
		}
		// Node i+1 covers the half-open interval [i & (i+1), i+1).
		for j := i; j > i&(i+1); j &= j - 1 {
			count += idx.tree[j]
		}
		idx.tree[i+1] = count
	}
}
