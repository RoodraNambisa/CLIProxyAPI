package usage

import (
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

const memoryResizeChunk = 512

type memoryRetention struct {
	offsetVersion uint64
	resizing      bool
	limit         int
	age           time.Duration
	nextExpiry    time.Time
	peak          int
}

func defaultMemoryRetention() memoryRetention {
	return memoryRetention{limit: config.DefaultUsageMemoryMaxDetails}
}

func (m *memoryRetention) resetWindow() {
	m.peak = 0
	m.nextExpiry = time.Time{}
}

func (m *memoryRetention) observeLocked(at time.Time) {
	if m.age > 0 && !m.nextExpiry.IsZero() {
		if expiry := at.Add(m.age); expiry.Before(m.nextExpiry) {
			m.nextExpiry = expiry
		}
	}
}

// SetMemoryRetention applies a new window immediately, independently of disk
// persistence. Reducing the window never erases accumulated usage.
func (s *RequestStatistics) SetMemoryRetention(maxDetails, retentionDays int) int {
	if s == nil {
		return 0
	}
	s.flushPending()
	s.retentionMu.Lock()
	defer s.retentionMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	cfg := config.Config{UsageStatisticsMemoryMaxDetails: maxDetails, UsageStatisticsMemoryRetentionDays: retentionDays}
	maxDetails, retentionDays = cfg.UsageMemoryLimits()
	s.memory.limit = maxDetails
	s.memory.age = time.Duration(retentionDays) * 24 * time.Hour
	s.memory.nextExpiry = time.Time{}
	// A large live reduction may retire hundreds of thousands of records.
	// Bound each critical section so readers and the writer can interleave.
	s.memory.resizing = true
	defer func() { s.memory.resizing = false }()
	now := time.Now().UTC()
	total := 0
	for {
		n := s.retainDetailsLocked(now)
		total += n
		if n < memoryResizeChunk {
			s.maybeReleaseHistoryCapacityLocked()
			return total
		}
		s.mu.Unlock()
		s.mu.Lock()
	}
}

func (s *RequestStatistics) sweepMemory(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.window.timeline.pruneLocked(now)
	s.retainDetailsLocked(now)
	if s.archive != nil {
		cells := s.archive.cells
		s.archive.expireHours(now)
		// Coalescing old hours can change a ranged query even when no new
		// request was recorded. Invalidate versioned credential pages.
		if s.archive.cells != cells {
			s.history.changed()
		}
	}
}

func (s *RequestStatistics) retainDetailsLocked(now time.Time) int {
	m := &s.memory
	count := len(s.window.index.locations)
	m.peak = max(m.peak, count)
	if m.limit <= 0 {
		m.limit = config.DefaultUsageMemoryMaxDetails
	}
	if count == 0 || (count <= m.limit && (m.age == 0 || !m.nextExpiry.IsZero() && !now.After(m.nextExpiry))) {
		return 0
	}
	var cutoff time.Time
	if m.age > 0 {
		cutoff = now.Add(-m.age)
	}
	budget := count
	if m.resizing {
		budget = min(count, memoryResizeChunk)
	}
	return s.trimWindowLocked(now, m.limit, cutoff, budget)
}

func (s *RequestStatistics) trimWindowLocked(now time.Time, limit int, cutoff time.Time, budget int) int {
	idx := &s.window.index
	count := len(idx.locations)
	idx.prepareEvictionLocked(max(count-limit, 0), cutoff)
	n := 0
	for n < idx.sorted && n < budget {
		ref := idx.byTime[n]
		if len(idx.locations) <= limit && (cutoff.IsZero() || !ref.Timestamp.Before(cutoff)) {
			break
		}
		if d, loc := s.window.lookupDetailLocked(ref.ID); d != nil {
			s.retireRowLocked(loc, d, now)
		}
		n++
	}
	if n > 0 {
		s.memory.offsetVersion++
		if idx.removePrefixLocked(n) {
			s.queries.generation++
		}
		s.queries.invalidateFailuresLocked()
		s.history.changed()
		if !s.memory.resizing {
			s.maybeReleaseHistoryCapacityLocked()
		}
	}
	s.memory.scheduleExpiryLocked(idx)
	return count - len(idx.locations)
}

func (idx *detailLookup) prepareEvictionLocked(need int, cutoff time.Time) {
	// Deletions by credential leave sparse tombstones. Resolve them once before
	// switching back to prefix eviction so page counts remain exact.
	if idx.tombstones > 0 {
		idx.byTime = idx.compactRefsLocked(idx.byTime)
		idx.attempts = idx.compactRefsLocked(idx.attempts)
		idx.tombstones = 0
		idx.removedDeliveries = nil
		if idx.dirty {
			idx.sorted = 0
			idx.attemptsSorted = 0
		} else {
			idx.sorted = len(idx.byTime)
			idx.attemptsSorted = len(idx.attempts)
		}
	}
	// A completion that arrived out of order normally overlaps only the
	// newest few seconds. Retire the sorted prefix without merging that tail
	// on every write. Query readers still get a fully ordered index.
	if idx.dirty && (idx.tailMin.ID == 0 || need >= idx.sorted ||
		(need > 0 && detailRefCompare(idx.byTime[need-1], idx.tailMin) > 0) ||
		(!cutoff.IsZero() && idx.tailMin.Timestamp.Before(cutoff))) {
		idx.sortLocked()
	}
}

func (idx *detailLookup) removePrefixLocked(n int) bool {
	last := idx.byTime[n-1]
	// Sorting ties in a page also considers API, model, and credential. A
	// split timestamp group may change offsets even in newest-first order.
	split := n < len(idx.byTime) && (idx.byTime[n].Timestamp.Equal(last.Timestamp) ||
		(idx.dirty && idx.tailMin.Timestamp.Equal(last.Timestamp)))
	clear(idx.byTime[:n])
	idx.byTime = shrinkHistorySlice(idx.byTime[n:])
	idx.sorted -= n
	removedAttempts := 0
	for removedAttempts < idx.attemptsSorted && detailRefCompare(idx.attempts[removedAttempts], last) <= 0 {
		removedAttempts++
	}
	clear(idx.attempts[:removedAttempts])
	idx.attempts = shrinkHistorySlice(idx.attempts[removedAttempts:])
	idx.attemptsSorted -= removedAttempts

	return split
}

func (m *memoryRetention) scheduleExpiryLocked(idx *detailLookup) {
	if m.age > 0 && len(idx.byTime) > 0 {
		first := idx.byTime[0].Timestamp
		if idx.dirty && (idx.sorted == 0 || idx.tailMin.Timestamp.Before(first)) {
			first = idx.tailMin.Timestamp
		}
		m.nextExpiry = first.Add(m.age)
	} else {
		m.nextExpiry = time.Time{}
	}
}

// A large live limit reduction can leave sparse maps at their old high water.
func (s *RequestStatistics) maybeReleaseHistoryCapacityLocked() {
	if s.memory.peak < 1024 || len(s.window.index.locations) > s.memory.peak/4 {
		return
	}
	s.memory.peak = len(s.window.index.locations)
	s.window.repackLocked()
}

func (s *retainedWindow) repackLocked() {
	s.index.repackLocked()
	s.timeline.repackLocked()
	s.apis = repackMap(s.apis)
	s.auths = repackMap(s.auths)
	s.models = repackMap(s.models)
	s.sources = repackMap(s.sources)
}

func (s *detailLookup) repackLocked() {
	// A short suffix may pin a large backing array despite reporting a small cap.
	s.byTime = slices.Clone(s.byTime)
	s.attempts = slices.Clone(s.attempts)
	s.locations = repackMap(s.locations)
	s.byAuth = repackMap(s.byAuth)
	if s.byRequest != nil {
		s.byRequest = repackMap(s.byRequest)
	}
	s.strings = repackMap(s.strings)
}

func (s *usageTimeline) repackLocked() {
	s.days = repackTimeBuckets(s.days)
	s.hours = repackTimeBuckets(s.hours)
	s.minutes = repackTimeBuckets(s.minutes)
	s.legacyHours = repackMap(s.legacyHours)
}

func repackTimeBuckets(buckets map[int64]*usageAggregateBucket) map[int64]*usageAggregateBucket {
	// A surviving time bucket can have lost nearly all of its credentials.
	for _, b := range buckets {
		if b.billing != nil {
			b.billing = repackMap(b.billing)
		}
		if b.missingTier != nil {
			b.missingTier = repackMap(b.missingTier)
		}
	}
	return repackMap(buckets)
}

func repackMap[K comparable, V any](old map[K]V) map[K]V {
	fresh := make(map[K]V, len(old))
	maps.Copy(fresh, old)
	return fresh
}

func (s *RequestStatistics) retireRowLocked(loc usageDetailLocation, d *RequestDetail, now time.Time) {
	if s.archive == nil {
		s.archive = newUsageArchive()
	}
	s.archive.add(loc.API, loc.Model, *d, now)
	if s.spooling != nil {
		s.spooling.retire(loc, *d, now)
	}
	s.window.retireLocked(loc, d)
}

func (s *retainedWindow) retireLocked(loc usageDetailLocation, d *RequestDetail) {
	s.unlinkTimeIDsLocked(d, loc)
	if key := strings.TrimSpace(d.AuthIndex); key != "" {
		ids := s.index.unlinkIDLocked(s.index.byAuth[key], loc, authSlot, d.internalID)
		if len(ids) == 0 {
			delete(s.index.byAuth, key)
			delete(s.auths, key)
		} else {
			s.index.byAuth[key] = ids
			a := s.auths[key]
			a.Rows--
			a.Timing.remove(d.performance())
			subtractUsageAggregate(&a.TotalRequests, &a.SuccessCount, &a.FailureCount, &a.TotalTokens, &a.Tokens, d)
			model := a.Models[loc.Model]
			model.Rows--
			if model.Rows == 0 {
				delete(a.Models, loc.Model)
			} else {
				model.removeDetail(loc.Model, *d)
			}
		}
	}
	a := s.apis[loc.API]
	model := a.Models[loc.Model]
	s.removeDetailAggregatesLocked(loc.API, loc.Model, a, model, *d, true)
	s.index.dropRowLocked(model, loc, d.internalID)
	if len(model.Details) == 0 {
		delete(a.Models, loc.Model)
		if len(a.Models) == 0 {
			delete(s.apis, loc.API)
		}
	}
}
