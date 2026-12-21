package usage

import "time"

// HistoryGeneration returns the destructive-mutation generation used to
// prevent a delayed restore from resurrecting cleared or pruned history.
func (s *RequestStatistics) HistoryGeneration() uint64 {
	if s == nil {
		return 0
	}
	s.flushPending()
	s.mu.RLock()
	generation := s.history.generation
	s.mu.RUnlock()
	return generation
}

// DetailCount returns the number of retained request detail rows.
func (s *RequestStatistics) DetailCount() int {
	if s == nil {
		return 0
	}
	s.flushPending()
	s.mu.RLock()
	count := len(s.window.index.locations)
	s.mu.RUnlock()
	return count
}

// PruneBefore discards only old details. Explicit cleanup invalidates pending
// restores; automatic retention uses the same operation without advancing it.
func (s *RequestStatistics) PruneBefore(cutoff time.Time) int {
	if s == nil || cutoff.IsZero() {
		return 0
	}
	return s.pruneWindow(0, cutoff.UTC())
}

// PruneOldest retires up to limit rows, ordered by request time and record ID.
func (s *RequestStatistics) PruneOldest(limit int) int {
	if s == nil || limit <= 0 {
		return 0
	}
	return s.pruneWindow(limit, time.Time{})
}

func (s *RequestStatistics) pruneWindow(limit int, cutoff time.Time) int {
	s.flushPending()
	s.mu.Lock()
	defer s.mu.Unlock()
	count := len(s.window.index.locations)
	n := s.trimWindowLocked(time.Now().UTC(), max(0, count-limit), cutoff, count)
	if n > 0 {
		s.history.generation++
	}
	return n
}

// BeginRestore tracks explicit credential deletions only during the bounded
// asynchronous restore. Unrelated credentials still participate in the merge.
func (s *RequestStatistics) BeginRestore() (uint64, func()) {
	s.flushPending()
	s.mu.Lock()
	s.history.restoreRemovals = make(map[string]struct{})
	generation := s.history.generation
	s.mu.Unlock()
	return generation, func() { s.mu.Lock(); s.history.restoreRemovals = nil; s.mu.Unlock() }
}
