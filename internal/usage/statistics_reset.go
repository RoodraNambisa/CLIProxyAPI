package usage

import "time"

// HasPendingPersistence reports whether there are in-memory changes that have
// not been written to the snapshot file yet.
func (s *RequestStatistics) HasPendingPersistence() bool {
	if s == nil {
		return false
	}
	s.flushPending()
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.history.version != s.history.saved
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
	if version > s.history.version {
		version = s.history.version
	}
	if version > s.history.saved {
		s.history.saved = version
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
	s.history.saved = s.history.version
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
	s.history.generation++
	s.history.changed()
	return previous, s.snapshotLocked(), s.history.version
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
	s.history.generation++
	s.history.changed()
	return previous, s.history.version
}

func (s *RequestStatistics) resetLocked() {
	s.archive = nil
	s.history.consumedPending = ""
	s.history.disk = diskWindowState{}
	s.memory.resetWindow()
	s.queries.resetLocked()
	s.window = newRetainedWindow(nil)
}
