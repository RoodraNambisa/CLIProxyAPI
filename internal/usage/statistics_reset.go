package usage

import (
	"time"
)

// HasPendingPersistence reports whether there are in-memory changes that have
// not been written to the snapshot file yet.
func (s *RequestStatistics) HasPendingPersistence() bool {
	if s == nil {
		return false
	}
	s.flushPending()
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.changeCount != s.persistedCount
}

// MarkPersisted advances the persisted counter to the provided snapshot
// version. Newer in-memory changes remain pending.
func (s *RequestStatistics) MarkPersisted(version uint64) {
	if s == nil {
		return
	}
	s.flushPending()
	s.mu.Lock()
	defer s.mu.Unlock()
	if version > s.changeCount {
		version = s.changeCount
	}
	if version > s.persistedCount {
		s.persistedCount = version
	}
}

// MarkAllPersisted marks the current in-memory state as already persisted.
func (s *RequestStatistics) MarkAllPersisted() {
	if s == nil {
		return
	}
	s.flushPending()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.persistedCount = s.changeCount
}

// Clear removes all in-memory request statistics and marks the store changed.
func (s *RequestStatistics) Clear() StatisticsSnapshot {
	previous, _, _ := s.clearWithState()
	return previous
}

func (s *RequestStatistics) clearWithState() (StatisticsSnapshot, StatisticsSnapshot, uint64) {
	if s == nil {
		return StatisticsSnapshot{}, StatisticsSnapshot{}, 0
	}
	s.flushPending()
	s.mu.Lock()
	defer s.mu.Unlock()

	previous := s.snapshotLocked()
	s.resetLocked()
	s.historyGeneration++
	s.markChangedLocked()
	return previous, s.snapshotLocked(), s.changeCount
}

func (s *RequestStatistics) clearMetaWithState() (MetaSnapshot, uint64) {
	if s == nil {
		return MetaSnapshot{}, 0
	}
	s.flushPending()
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	previous := s.metaLocked(now)
	s.resetLocked()
	s.historyGeneration++
	s.markChangedLocked()
	return previous, s.changeCount
}

func (s *RequestStatistics) resetLocked() {
	s.archive = nil
	s.consumedPending = ""
	s.disk = diskWindowState{}
	s.memory.resetWindow()
	s.invalidateFailuresLocked()
	s.queryGeneration++
	s.totalRequests = 0
	s.successCount = 0
	s.failureCount = 0
	s.totalTokens = 0
	s.tokens = TokenStats{}
	s.apis = make(map[string]*apiStats)
	s.auths = make(map[string]*authStats)
	s.models = make(map[string]*aggregateStats)
	s.sources = make(map[string]*aggregateStats)
	s.oldestAt = time.Time{}
	s.newestAt = time.Time{}
	s.dayOnlyFutureOldest = time.Time{}
	s.dayOnlyFutureNewest = time.Time{}
	s.requestsByDay = make(map[string]int64)
	s.requestsByHour = make(map[int]int64)
	s.tokensByDay = make(map[string]int64)
	s.tokensByHour = make(map[int]int64)
	s.tokenRowsByDay = make(map[string]int64)
	s.tokenRowsByHour = make(map[int]int64)
	s.minuteBuckets = make(map[int64]*usageAggregateBucket)
	s.hourBuckets = make(map[int64]*usageAggregateBucket)
	s.dayBuckets = make(map[int64]*usageAggregateBucket)
	s.legacyHourBuckets = make(map[legacyHourKey]*legacyHourStats)
	s.detailIndex = nil
	s.imageAttempts = nil
	s.imageAttemptsSorted = 0
	s.detailIndexDirty = false
	s.detailIndexSorted = 0
	s.detailLocations = make(map[uint64]usageDetailLocation)
	s.detailIndexTombstones = 0
	s.removedDeliveries = nil
	s.nextDetailID = 0
	s.authDetailIDs = make(map[string][]uint64)
	s.requestDetailIDs = nil
	s.stringPool = make(map[string]internEntry)
	s.lastPrunedMinute = 0
}
