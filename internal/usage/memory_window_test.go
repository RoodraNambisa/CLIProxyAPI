package usage

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

func addWindowSample(s *RequestStatistics, at time.Time, id string, attempt bool) {
	d := RequestDetail{Timestamp: at, RequestID: id, AuthIndex: "a", Tokens: TokenStats{InputTokens: 1, TotalTokens: 1}}
	if attempt {
		d.ImageAggregation.Role = "attempt"
	}
	s.recordPreparedBatch([]preparedUsageRecord{{"api", "m", d}})
}

func TestWindowPreservesHalfHourLocalCalendar(t *testing.T) {
	s := NewRequestStatistics()
	base := time.Now().UTC().Truncate(24 * time.Hour).Add(-48*time.Hour + 18*time.Hour).In(time.FixedZone("local", 19800))
	addWindowSample(s, base.Add(10*time.Minute), "1", false)
	addWindowSample(s, base.Add(40*time.Minute), "2", false)
	before := s.Summary()
	s.PruneOldest(2)
	after := s.Summary()
	if before.TotalRequests != after.TotalRequests {
		t.Fatal("cumulative count changed")
	}
	if len(after.RequestsByDay) != 2 || len(after.RequestsByHour) != 2 {
		t.Fatal("calendar drift")
	}
}

func TestWindowAscendingPageDoesNotSkipRemainingRows(t *testing.T) {
	s := NewRequestStatistics()
	s.SetMemoryRetention(3, 0)
	base := time.Now().UTC().Add(-time.Hour)
	for i := range 3 {
		addWindowSample(s, base.Add(time.Duration(i)*time.Minute), fmt.Sprint(i), false)
	}
	q := DetailQuery{SortBy: SortByCreatedAt, SortOrder: SortOrderAsc, Limit: 1, Snapshot: "new"}
	p, e := s.DetailsContext(t.Context(), q)
	if e != nil || len(p.Items) != 1 || p.Items[0].RequestID != "0" || p.Snapshot == "" {
		t.Fatal(p, e)
	}
	addWindowSample(s, base.Add(3*time.Minute), "3", false)
	q.Snapshot = p.Snapshot
	q.Offset = 1
	n, e := s.DetailsContext(t.Context(), q)
	if e != ErrDetailSnapshotExpired {
		t.Fatalf("page one=%s total=%d page two=%s total=%d", p.Items[0].RequestID, p.Total, n.Items[0].RequestID, n.Total)
	}
}

type cancelAfterDetailSort struct {
	cancel context.CancelFunc
	context.Context
	s *RequestStatistics
}

func (c cancelAfterDetailSort) Err() error {
	if c.s.window.index.sorted == len(c.s.window.index.byTime) && c.s.window.index.dirty {
		c.cancel()
	}
	return c.Context.Err()
}

func TestWindowCanceledAttemptSortBeforeEviction(t *testing.T) {
	s := NewRequestStatistics()
	s.SetMemoryRetention(3, 0)
	base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	addWindowSample(s, base.Add(time.Second), "1", false)
	addWindowSample(s, base.Add(2*time.Second), "2", false)
	addWindowSample(s, base, "attempt", true)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if _, err := s.DetailsContext(cancelAfterDetailSort{cancel, ctx, s}, DetailQuery{}); err != context.Canceled {
		t.Fatal(err)
	}
	s.SetMemoryRetention(2, 0)
	p, err := s.DetailsContext(t.Context(), DetailQuery{ImageAggregationRole: "delivery"})
	if err != nil {
		t.Fatal(err)
	}
	if p.Total != 2 || len(s.window.index.attempts) != 0 {
		t.Fatalf("active=%d remaining attempts=%v total=%d items=%d", s.DetailCount(), s.window.index.attempts, p.Total, len(p.Items))
	}
}

func TestWindowHealthForArchivedCredential(t *testing.T) {
	s := NewRequestStatistics()
	s.SetMemoryRetention(1, 0)
	at := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	addWindowSample(s, at, "1", false)
	addWindowSample(s, at.Add(time.Minute), "2", false)
	q := HealthQuery{TimeRange: TimeRange{From: at, To: at.Add(time.Hour)}, Bucket: BucketHour, GroupBy: GroupByAuthIndex}
	all := s.Health(q)
	q.AuthIndexes = []string{"a"}
	only := s.Health(q)
	if len(all.Items) != 1 || len(only.Items) != 1 || only.Items[0].Requests != 2 {
		t.Fatalf("unfiltered=%+v filtered=%+v", all.Items, only.Items)
	}
}

func TestWindowUndatedTotalsExcludedFromRange(t *testing.T) {
	s := NewRequestStatistics()
	s.SetMemoryRetention(1, 0)
	_, err := s.ImportSnapshot(StatisticsSnapshot{TotalRequests: 5, SuccessCount: 5, TotalTokens: 15})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)
	addWindowSample(s, base, "1", false)
	r := TimeRange{From: base, To: base.Add(time.Minute)}
	before := s.SummaryForRange(r)
	addWindowSample(s, base.Add(time.Hour), "2", false)
	after := s.SummaryForRange(r)
	if after.TotalRequests != before.TotalRequests {
		t.Fatalf("bounded query for one minute before=%d after=%d; after included legacy=%v", before.TotalRequests, after.TotalRequests, after.Models["(legacy)"])
	}
}

func TestWindowRepeatedImportOfLongDimensions(t *testing.T) {
	src := NewRequestStatistics()
	at := time.Now().UTC().Add(-time.Hour)
	key := strings.Repeat("z", archiveDimensionBytes+1)
	for i := range 2 {
		src.recordPreparedBatch([]preparedUsageRecord{{key, "m", RequestDetail{RequestID: fmt.Sprint(i), AuthIndex: "a", Timestamp: at.Add(time.Duration(i) * time.Minute), Tokens: TokenStats{InputTokens: 1, TotalTokens: 1}}}})
	}
	snap := src.Snapshot()
	dst := NewRequestStatistics()
	dst.SetMemoryRetention(1, 0)
	if _, err := dst.ImportSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	m, e := dst.ImportSnapshot(snap)
	if got := dst.Meta().TotalTokens; got != 2 {
		t.Fatalf("repeat import=%+v err=%v amount=%d expected 2", m, e, got)
	}
}

func TestWindowRestoreRetainsNewestTimestampTie(t *testing.T) {
	at := time.Now().UTC().Add(-time.Hour)
	s := NewRequestStatistics()
	s.SetMemoryRetention(2, 0)
	for _, name := range []string{"A", "B", "C"} {
		addWindowSample(s, at, name, false)
	}
	p := s.Details(DetailQuery{Limit: 2})
	if len(p.Items) != 2 || p.Items[0].RequestID != "C" || p.Items[1].RequestID != "B" {
		t.Fatal("setup", p)
	}
	prepared := NewRequestStatistics()
	addWindowSample(prepared, at.Add(time.Second), "D", false)
	_, ok := s.ApplyPreparedRestore(prepared, s.HistoryGeneration())
	if !ok {
		t.Fatal("apply failed")
	}
	got := s.Details(DetailQuery{Limit: 2})
	if len(got.Items) != 2 || got.Items[0].RequestID != "D" || got.Items[1].RequestID != "C" {
		t.Fatalf("want D,C after restore ordered by request time then insertion; got %s,%s", got.Items[0].RequestID, got.Items[1].RequestID)
	}
}

type peakDetailContext struct {
	context.Context
	s *RequestStatistics
	n int
}

func (c *peakDetailContext) Done() <-chan struct{} {
	c.n = max(c.n, len(c.s.window.index.locations))
	return c.Context.Done()
}

func TestWindowDedupAtEveryImportBatchBoundary(t *testing.T) {
	s := NewRequestStatistics()
	s.SetMemoryRetention(1, 0)
	d := RequestDetail{Timestamp: time.Now().UTC().Add(-time.Hour), AuthIndex: "a", Tokens: TokenStats{InputTokens: 1, TotalTokens: 1}}
	rows := make([]RequestDetail, statisticsStreamBatchSize*8)
	for i := range rows {
		d.RequestID = fmt.Sprint(i)
		if (i+1)%statisticsStreamBatchSize == 0 {
			d.RequestID = "0"
		}
		rows[i] = d
	}
	snap := StatisticsSnapshot{APIs: map[string]APISnapshot{"api": {Models: map[string]ModelSnapshot{"m": {Details: rows}}}}}
	ctx := &peakDetailContext{Context: t.Context(), s: s}
	s.mu.Lock()
	r, err := s.mergeSnapshotLocked(ctx, snap, true)
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if ctx.n > 1+statisticsStreamBatchSize {
		t.Fatalf("memory limit 1, batch %d, observed active %d, final active %d, result=%+v", statisticsStreamBatchSize, ctx.n, s.DetailCount(), r)
	}
}
