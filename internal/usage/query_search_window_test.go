package usage

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"
)

// The scan checks cancellation under the read lock and again before
// reacquiring it. Run one write in that gap without racing the scheduler.
type writeOnSearchYield struct {
	context.Context
	stats   *RequestStatistics
	reading bool
	write   func()
}

func (c *writeOnSearchYield) Err() error {
	if c.write != nil {
		if !c.stats.mu.TryLock() {
			c.reading = true
		} else {
			c.stats.mu.Unlock()
			if c.reading {
				write := c.write
				c.write = nil
				write()
			}
		}
	}
	return c.Context.Err()
}

func fillSearchWindow(s *RequestStatistics) time.Time {
	from := time.Now().UTC().Add(-time.Hour)
	for i := range usageQueryBatchSize + 1 {
		addWindowSample(s, from.Add(time.Duration(i)*time.Millisecond), strconv.Itoa(i), false)
	}
	return from
}

func TestDetailSearchTombstoneCompactionKeepsLastPage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewRequestStatistics()
		s.SetMemoryRetention(0, 1)
		removed := searchWindowRow(time.Now().UTC().Add(-24*time.Hour + time.Second))
		removed.detail.AuthIndex = "removed"
		s.recordPreparedBatch([]preparedUsageRecord{removed})
		from := fillSearchWindow(s)
		if s.RemoveAuthIndexes([]string{"removed"}) != 1 {
			t.Fatal("expected one deletion before the time range")
		}
		time.Sleep(2 * time.Second) // Advance the fake clock past the deleted row's expiry.

		q := DetailQuery{Search: NewDetailSearch("m"), TimeRange: TimeRange{From: from}, Limit: 1, Snapshot: "new"}
		first, err := s.DetailsContext(t.Context(), q)
		if err != nil || first.Total != usageQueryBatchSize+1 || first.Snapshot == "" {
			t.Fatalf("initial search total=%d err=%v", first.Total, err)
		}
		// Compaction moves the lower bound left. A late insertion restores
		// the cursor's position but must stay outside the original snapshot.
		q.Snapshot, q.Offset = first.Snapshot, first.Total-1
		ctx := &writeOnSearchYield{Context: t.Context(), stats: s, write: func() {
			addWindowSample(s, from.Add(time.Nanosecond), "late", false)
		}}
		last, err := s.DetailsContext(ctx, q)
		if ctx.write != nil {
			t.Fatal("scan did not yield to the late insertion")
		}
		if err != nil || last.Total != first.Total || last.HasMore || len(last.Items) != 1 || last.Items[0].RequestID != "0" {
			t.Fatalf("last page total=%d rows=%d err=%v, want the original oldest row", last.Total, len(last.Items), err)
		}
	})
}

func TestDetailSearchAscendingFirstPageDuringEviction(t *testing.T) {
	s := NewRequestStatistics()
	s.SetMemoryRetention(usageQueryBatchSize+1, 0)
	from := fillSearchWindow(s)
	ctx := &writeOnSearchYield{Context: t.Context(), stats: s, write: func() {
		addWindowSample(s, from.Add(time.Hour), "newest", false)
	}}
	q := DetailQuery{API: "api", SortOrder: SortOrderAsc, Limit: 2, Snapshot: "new"}
	page, err := s.DetailsContext(ctx, q)
	if ctx.write != nil {
		t.Fatal("scan did not yield to the eviction")
	}
	if err != nil || page.Total != usageQueryBatchSize+1 || len(page.Items) != 2 || page.Snapshot == "" || page.NextOffset != 2 {
		t.Fatalf("ascending first page total=%d rows=%d err=%v", page.Total, len(page.Items), err)
	}
	if page.Items[0].RequestID != "1" || page.Items[1].RequestID != "2" {
		t.Fatalf("expected the first retained rows after eviction, got %q and %q", page.Items[0].RequestID, page.Items[1].RequestID)
	}
}
