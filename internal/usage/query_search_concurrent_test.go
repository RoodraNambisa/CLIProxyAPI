package usage

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"testing"
	"time"
)

// The visitor still holds the read lock when it queues the writer. A failed
// TryRLock means the writer is waiting and must run at the next batch boundary.
func visitSearchWithWriter(t *testing.T, ctx context.Context, s *RequestStatistics, from time.Time, write func()) ([]uint64, error) {
	t.Helper()
	if err := s.queryReadLock(ctx, true); err != nil {
		t.Fatal(err)
	}
	lock := detailReadScope{stats: s, held: true}
	defer lock.release()
	q := normalizeDetailQuery(DetailQuery{Search: NewDetailSearch("model"), TimeRange: TimeRange{From: from}})
	start, end := s.window.index.queryIndexBoundsLocked(q.TimeRange)
	var visited []uint64
	err := lock.visitSearch(ctx, &q, s.window.index.nextID, start, end, func(id uint64) bool {
		visited = append(visited, id)
		if len(visited) == usageQueryBatchSize {
			done := make(chan struct{})
			go func() {
				defer close(done)
				write()
			}()
			t.Cleanup(func() {
				<-done
				if !s.mu.TryLock() {
					t.Fatal("search left the statistics lock held after cleanup")
				}
				s.mu.Unlock()
			})
			deadline := time.Now().Add(2 * time.Second)
			for s.mu.TryRLock() {
				s.mu.RUnlock()
				if time.Now().After(deadline) {
					t.Fatal("writer did not queue behind the search")
				}
				runtime.Gosched()
			}
		}
		return false
	})
	if errors.Is(err, context.Canceled) && lock.held {
		t.Error("canceled search reclaimed the read lock while the writer held it")
	}
	return visited, err
}

func searchWindowRow(at time.Time) preparedUsageRecord {
	return preparedUsageRecord{apiName: "test-api", modelName: "test-model", detail: RequestDetail{Timestamp: at}}
}

func TestSearchRecomputesLowerBoundWithUnmovedCursor(t *testing.T) {
	s := queryPerformanceFixture(usageQueryBatchSize + 2)
	s.SetMemoryRetention(len(s.window.index.byTime), 0)
	first, lower := s.window.index.byTime[0], s.window.index.byTime[1]
	// An insertion before the window and one just inside it evict the
	// first two rows after sorting. The cursor stays put, but lower moves
	// from position 1 to 0. The new row inside the window is above high.
	visited, err := visitSearchWithWriter(t, t.Context(), s, lower.Timestamp, func() {
		s.recordPreparedBatch([]preparedUsageRecord{
			searchWindowRow(first.Timestamp.Add(-time.Millisecond)),
			searchWindowRow(lower.Timestamp.Add(time.Nanosecond)),
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(visited) != usageQueryBatchSize+1 || visited[len(visited)-1] != lower.ID {
		t.Fatalf("visited %d rows, expected one full batch followed by lower-bound ID %d", len(visited), lower.ID)
	}
}

func TestSearchExpiresWhenEvictionReachesCountedCursor(t *testing.T) {
	s := queryPerformanceFixture(usageQueryBatchSize + 1)
	s.SetMemoryRetention(len(s.window.index.byTime), 0)
	latest := s.window.timeline.newestAt
	// Evict both the one unvisited row and the last row already counted.
	// A successful scan would otherwise report a total from neither window.
	_, err := visitSearchWithWriter(t, t.Context(), s, time.Time{}, func() {
		s.recordPreparedBatch([]preparedUsageRecord{
			searchWindowRow(latest.Add(time.Millisecond)),
			searchWindowRow(latest.Add(2 * time.Millisecond)),
		})
	})
	if !errors.Is(err, ErrDetailSnapshotExpired) {
		t.Fatalf("evicted cursor: got %v, want snapshot expiration", err)
	}
}

// The sort owns the write lock. Once the first late arrival reaches the
// front, the merged index has replaced the original prefix.
type cancelOnDetailMerge struct {
	context.Context
	cancel context.CancelFunc
	stats  *RequestStatistics
	high   uint64
}

func (c cancelOnDetailMerge) Err() error {
	if c.stats.window.index.byTime[0].ID > c.high {
		c.cancel()
	}
	return c.Context.Err()
}

func TestSearchRejectsStalePrefixAfterCanceledMerge(t *testing.T) {
	s := queryPerformanceFixture(usageQueryBatchSize + 1)
	high, oldest := s.window.index.nextID, s.window.index.byTime[0]
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	visited, err := visitSearchWithWriter(t, t.Context(), s, time.Time{}, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		now := time.Now().UTC()
		for i := usageQueryBatchSize + 1; i > 0; i-- {
			s.recordPreparedLocked(searchWindowRow(oldest.Timestamp.Add(-time.Duration(i)*time.Millisecond)), now)
		}
		sortErr := s.window.index.sortContextLocked(cancelOnDetailMerge{ctx, cancel, s, high})
		if !errors.Is(sortErr, context.Canceled) {
			t.Errorf("overlapping merge did not observe cancellation: %v", sortErr)
		}
		// If a prefix is still advertised, every pre-merge ID must be in it.
		if n := s.window.index.sorted; n > 0 && slices.ContainsFunc(s.window.index.byTime[n:], func(ref usageDetailRef) bool {
			return ref.ID <= high
		}) {
			t.Errorf("canceled merge left original rows outside the searchable prefix of %d", n)
		}
	})
	if errors.Is(err, ErrDetailSnapshotExpired) {
		return
	}
	if err != nil || len(visited) != usageQueryBatchSize+1 || !slices.Contains(visited, oldest.ID) {
		t.Fatalf("search lost the oldest retained row without expiring: visited=%d err=%v", len(visited), err)
	}
}

func TestSearchCancelsWhileReacquiringReadLock(t *testing.T) {
	s := queryPerformanceFixture(usageQueryBatchSize + 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	returned := make(chan struct{})
	defer close(returned)
	_, err := visitSearchWithWriter(t, ctx, s, time.Time{}, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		cancel()
		select {
		case <-returned:
		case <-time.After(2 * time.Second):
			t.Error("canceled search waited for the writer to unlock")
		}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("waiting for the search read lock: got %v, want cancellation", err)
	}
}
