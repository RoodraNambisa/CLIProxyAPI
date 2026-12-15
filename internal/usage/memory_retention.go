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
	tailMin       usageDetailRef
	limit         int
	age           time.Duration
	nextExpiry    time.Time
	peak          int
}

func defaultMemoryRetention() memoryRetention {
	return memoryRetention{limit: config.DefaultUsageMemoryMaxDetails}
}

func (m *memoryRetention) resetWindow() {
	m.tailMin = usageDetailRef{}
	m.peak = 0
	m.nextExpiry = time.Time{}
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
	s.pruneTimeBucketsLocked(now)
	s.retainDetailsLocked(now)
	if s.archive != nil {
		cells := s.archive.cells
		s.archive.expireHours(now)
		// Coalescing old hours can change a ranged query even when no new
		// request was recorded. Invalidate versioned credential pages.
		if s.archive.cells != cells {
			s.markChangedLocked()
		}
	}
}

func (s *RequestStatistics) retainDetailsLocked(now time.Time) int {
	m := &s.memory
	count := len(s.detailLocations)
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
	count := len(s.detailLocations)
	m := &s.memory
	// Deletions by credential leave sparse tombstones. Resolve them once before
	// switching back to prefix eviction so page counts remain exact.
	if s.detailIndexTombstones > 0 {
		s.detailIndex = s.compactRefsLocked(s.detailIndex)
		s.imageAttempts = s.compactRefsLocked(s.imageAttempts)
		s.detailIndexTombstones = 0
		s.removedDeliveries = nil
		if s.detailIndexDirty {
			s.detailIndexSorted = 0
			s.imageAttemptsSorted = 0
		} else {
			s.detailIndexSorted = len(s.detailIndex)
			s.imageAttemptsSorted = len(s.imageAttempts)
		}
	}
	// A completion that arrived out of order normally overlaps only the
	// newest few seconds. Retire the sorted prefix without merging that tail
	// on every write. Query readers still get a fully ordered index.
	if s.detailIndexDirty {
		need := max(count-limit, 0)
		if m.tailMin.ID == 0 || need >= s.detailIndexSorted ||
			(need > 0 && detailRefCompare(s.detailIndex[need-1], m.tailMin) > 0) ||
			(!cutoff.IsZero() && m.tailMin.Timestamp.Before(cutoff)) {
			s.sortDetailIndexLocked()
		}
	}
	n := 0
	for n < s.detailIndexSorted && n < budget {
		ref := s.detailIndex[n]
		if len(s.detailLocations) <= limit && (cutoff.IsZero() || !ref.Timestamp.Before(cutoff)) {
			break
		}
		if d, loc := s.lookupDetailLocked(ref.ID); d != nil {
			s.retireRowLocked(loc, *d, now)
		}
		n++
	}
	if n > 0 {
		last := s.detailIndex[n-1]
		m.offsetVersion++
		// Sorting ties in a page also considers API, model, and credential. A
		// split timestamp group may change offsets even in newest-first order.
		if n < len(s.detailIndex) && (s.detailIndex[n].Timestamp.Equal(last.Timestamp) ||
			(s.detailIndexDirty && m.tailMin.Timestamp.Equal(last.Timestamp))) {
			s.queryGeneration++
		}
		clear(s.detailIndex[:n])
		s.detailIndex = shrinkHistorySlice(s.detailIndex[n:])
		s.detailIndexSorted -= n
		removedAttempts := 0
		for removedAttempts < s.imageAttemptsSorted && detailRefCompare(s.imageAttempts[removedAttempts], last) <= 0 {
			removedAttempts++
		}
		clear(s.imageAttempts[:removedAttempts])
		s.imageAttempts = shrinkHistorySlice(s.imageAttempts[removedAttempts:])
		s.imageAttemptsSorted -= removedAttempts
		s.invalidateFailuresLocked()
		s.markChangedLocked()
		if !m.resizing {
			s.maybeReleaseHistoryCapacityLocked()
		}
	}
	if m.age > 0 && len(s.detailIndex) > 0 {
		first := s.detailIndex[0].Timestamp
		if s.detailIndexDirty && (s.detailIndexSorted == 0 || m.tailMin.Timestamp.Before(first)) {
			first = m.tailMin.Timestamp
		}
		m.nextExpiry = first.Add(m.age)
	} else {
		m.nextExpiry = time.Time{}
	}
	return count - len(s.detailLocations)
}

// A large live limit reduction can leave sparse maps at their old high water.
func (s *RequestStatistics) maybeReleaseHistoryCapacityLocked() {
	if s.memory.peak < 1024 || len(s.detailLocations) > s.memory.peak/4 {
		return
	}
	s.memory.peak = len(s.detailLocations)
	// A short suffix may pin a large backing array despite reporting a small cap.
	s.detailIndex = slices.Clone(s.detailIndex)
	s.imageAttempts = slices.Clone(s.imageAttempts)
	s.detailLocations = repackMap(s.detailLocations)
	s.authDetailIDs = repackMap(s.authDetailIDs)
	if len(s.requestDetailIDs) > 0 {
		s.requestDetailIDs = repackMap(s.requestDetailIDs)
	}
	s.stringPool = repackMap(s.stringPool)
	s.apis = repackMap(s.apis)
	s.auths = repackMap(s.auths)
	s.models = repackMap(s.models)
	s.sources = repackMap(s.sources)
	s.dayBuckets = repackTimeBuckets(s.dayBuckets)
	s.hourBuckets = repackTimeBuckets(s.hourBuckets)
	s.minuteBuckets = repackTimeBuckets(s.minuteBuckets)
	s.legacyHourBuckets = repackMap(s.legacyHourBuckets)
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

func (s *RequestStatistics) retireRowLocked(loc usageDetailLocation, d RequestDetail, now time.Time) {
	if s.archive == nil {
		s.archive = newUsageArchive()
	}
	s.archive.add(loc.API, loc.Model, d, now)
	if s.spooling != nil {
		s.spooling.retire(loc, d, now)
	}
	s.unlinkTimeIDsLocked(&d, loc)
	if key := strings.TrimSpace(d.AuthIndex); key != "" {
		ids := s.unlinkIDLocked(s.authDetailIDs[key], loc, authSlot, d.internalID)
		if len(ids) == 0 {
			delete(s.authDetailIDs, key)
			delete(s.auths, key)
		} else {
			s.authDetailIDs[key] = ids
			a := s.auths[key]
			a.Rows--
			a.Timing.remove(d.performance())
			subtractUsageAggregate(&a.TotalRequests, &a.SuccessCount, &a.FailureCount, &a.TotalTokens, &a.Tokens, &d)
			model := a.Models[loc.Model]
			model.Rows--
			if model.Rows == 0 {
				delete(a.Models, loc.Model)
			} else {
				model.removeDetail(loc.Model, d)
			}
		}
	}
	a := s.apis[loc.API]
	model := a.Models[loc.Model]
	s.removeDetailAggregatesLocked(loc.API, loc.Model, a, model, d, true)
	s.dropRowLocked(model, loc, d.internalID)
	if len(model.Details) == 0 {
		delete(a.Models, loc.Model)
		if len(a.Models) == 0 {
			delete(s.apis, loc.API)
		}
	}
}
