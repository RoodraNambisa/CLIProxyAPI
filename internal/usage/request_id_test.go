package usage

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"
)

// Find a real collision without relying on the process-specific hash seed.
func collidingRequestIDs() (string, string) {
	seen := make(map[uint16]string)
	for i := 0; ; i++ {
		id := fmt.Sprintf("%08x", i)
		key := requestIDBucket(id)
		if previous, ok := seen[key]; ok {
			return previous, id
		}
		seen[key] = id
	}
}

func checkRequestIDIndex(t *testing.T, s *RequestStatistics) {
	t.Helper()
	s.mu.RLock()
	defer s.mu.RUnlock()
	for bucket, ids := range s.window.index.byRequest {
		if len(ids) == 0 {
			t.Fatal("empty request bucket retained")
		}
		for pos, id := range ids {
			d, loc := s.window.lookupDetailLocked(id)
			if d == nil || d.RequestID == "" || requestIDBucket(d.RequestID) != bucket || int(loc.positions[requestSlot]) != pos {
				t.Fatalf("stale request index entry for row %d", id)
			}
		}
	}
	for id, loc := range s.window.index.locations {
		d, _ := s.window.lookupDetailLocked(id)
		if d.RequestID == "" {
			continue
		}
		ids := s.window.index.byRequest[requestIDBucket(d.RequestID)]
		pos := int(loc.positions[requestSlot])
		if pos >= len(ids) || ids[pos] != id {
			t.Fatalf("missing request index entry for row %d", id)
		}
	}
}

func TestUsageRequestIDCollisionAndRetention(t *testing.T) {
	a, b := collidingRequestIDs()
	s := NewRequestStatistics()
	s.SetMemoryRetention(128, 1)
	base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	// A live slice position is independent of a long-running store's row ID.
	s.window.index.nextID = 1 << 32
	for i := range 256 {
		d := RequestDetail{
			RequestID: []string{a, b, a, ""}[i%4],
			AuthIndex: fmt.Sprintf("auth-%d", i%5),
			Timestamp: base.Add(time.Duration(i^7) * time.Second),
			Tokens:    TokenStats{InputTokens: 1, TotalTokens: 1},
			Failed:    i%3 == 0,
		}
		s.recordPreparedBatch([]preparedUsageRecord{{"api", fmt.Sprintf("m%d", i%3), d}})
	}
	check := func() {
		t.Helper()
		checkRequestIDIndex(t, s)
		for _, id := range []string{a, b, "missing"} {
			for _, q := range []DetailQuery{
				{Limit: 7, Offset: 1},
				{AuthIndex: "auth-1", SortBy: SortByModel, SortOrder: SortOrderAsc},
				{Model: "m0", Failed: new(true), TimeRange: TimeRange{From: base.Add(150 * time.Second), To: base.Add(225 * time.Second)}},
				{API: "other"}, {Offset: int(^uint(0) >> 1)},
			} {
				q.RequestID = id
				if got, want := s.Details(q), legacyQueryDetails(s, q); !reflect.DeepEqual(got, want) {
					t.Fatalf("request lookup %+v got %d/%d rows, scan got %d/%d", q, len(got.Items), got.Total, len(want.Items), want.Total)
				}
			}
		}
	}
	check()
	s.mu.Lock()
	s.window.index.sortLocked()
	s.mu.Unlock()
	check()
	if s.Details(DetailQuery{RequestID: a}).Total != 64 || s.Details(DetailQuery{RequestID: b}).Total != 32 || s.Meta().TotalTokens != 256 {
		t.Fatal("collision combined distinct IDs or eviction changed accumulated usage")
	}
	s.RemoveAuthIndexes([]string{"auth-0"})
	check()
	s.PruneBefore(base.Add(170 * time.Second))
	s.PruneOldest(3)
	check()
	s.SetMemoryRetention(12, 1)
	check()
	totals := s.Meta()
	s.sweepMemory(base.Add(25 * time.Hour))
	check()
	if len(s.window.index.byRequest) != 0 || s.DetailCount() != 0 || s.Meta().TotalTokens != totals.TotalTokens || s.Meta().TotalRequests != totals.TotalRequests {
		t.Fatal("expiration kept request references or changed lifetime totals")
	}
}

func TestUsageRequestIDRebuildRestoreAndClear(t *testing.T) {
	const id = "273fc451"
	now := time.Now().UTC().Add(-time.Hour)
	source, prepared, live := NewRequestStatistics(), NewRequestStatistics(), NewRequestStatistics()
	addWindowSample(source, now, id, false)
	addWindowSample(source, now.Add(time.Second), id, true)
	addWindowSample(source, now, "unrelated", false)
	if result := prepared.MergeSnapshot(source.Snapshot()); result.Added != 3 {
		t.Fatal("missing imported details")
	}
	checkRequestIDIndex(t, prepared)
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	if saved, err := PersistRequestStatistics(path, prepared); err != nil || !saved {
		t.Fatalf("save imported rows: %v", err)
	}
	loaded, prepared, _, err := PrepareRequestStatistics(t.Context(), path)
	if err != nil || !loaded {
		t.Fatalf("load persisted rows: %v", err)
	}
	checkRequestIDIndex(t, prepared)
	addWindowSample(live, now.Add(2*time.Second), id, false)
	if _, applied := live.ApplyPreparedRestore(prepared, live.HistoryGeneration()); !applied {
		t.Fatal("restore failed")
	}
	check := func() {
		t.Helper()
		checkRequestIDIndex(t, live)
		for role, n := range map[string]int{"": 3, "attempt": 1, "delivery": 2} {
			if p := live.Details(DetailQuery{RequestID: id, ImageAggregationRole: role}); p.Total != n || len(p.Items) != n {
				t.Fatalf("role %q got %d results, want %d", role, p.Total, n)
			}
		}
	}
	check()
	live.mu.Lock()
	live.window.rebuildDetailIndexLocked()
	live.mu.Unlock()
	check()
	live.Clear()
	addWindowSample(live, now, "new-row", false)
	checkRequestIDIndex(t, live)
	if live.Details(DetailQuery{RequestID: id}).Total != 0 {
		t.Fatal("cleared request reappeared after internal ID reuse")
	}
}

func TestUsageRequestIDLookupSkipsHistorySortAndCancels(t *testing.T) {
	s := NewRequestStatistics()
	now := time.Now().UTC()
	for i := range 8 * usageQueryBatchSize {
		addWindowSample(s, now.Add(-time.Duration(i)*time.Millisecond), "repeated", false)
	}
	addWindowSample(s, now.Add(-time.Second), "target", false)
	q := DetailQuery{RequestID: "target", Limit: 1}
	if p := s.Details(q); p.Total != 1 || len(p.Items) != 1 || !s.window.index.dirty {
		t.Fatal("exact lookup missed a late insertion or sorted the entire history")
	}
	ctx := &cancelQueryAfterChecks{Context: t.Context()}
	ctx.remaining.Store(6)
	q.RequestID = "repeated"
	if p, err := s.DetailsContext(ctx, q); !errors.Is(err, context.Canceled) || len(p.Items) != 0 {
		t.Fatal("large bucket lookup ignored cancellation or published a partial page")
	}
}

func TestUsageRequestIDConcurrentEviction(t *testing.T) {
	s := NewRequestStatistics()
	s.SetMemoryRetention(64, 0)
	base := time.Now().UTC().Add(-time.Hour)
	a, b := collidingRequestIDs()
	var wg sync.WaitGroup
	for _, id := range []string{a, b} {
		wg.Go(func() {
			for i := range 400 {
				addWindowSample(s, base.Add(time.Duration(i^7)*time.Millisecond), id, false)
				p := s.Details(DetailQuery{RequestID: id, Limit: 3})
				if len(p.Items) != min(3, p.Total) {
					t.Error("inconsistent page during eviction")
				}
				for _, row := range p.Items {
					if row.RequestID != id {
						t.Error("unrelated row during eviction")
					}
				}
			}
		})
	}
	wg.Wait()
	checkRequestIDIndex(t, s)
	if s.Details(DetailQuery{RequestID: a}).Total != 32 || s.Details(DetailQuery{RequestID: b}).Total != 32 || s.Meta().TotalRequests != 800 {
		t.Fatal("concurrent insertion lost usage or request IDs")
	}
}

// Vary the lookup key across the window. The scan baseline counts matches
// only, without the cost of copying or sorting results.
func BenchmarkUsageRequestID(b *testing.B) {
	for _, n := range []int{100_000, 1_000_000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			s := NewRequestStatistics()
			s.window.apis["fixture"] = &apiStats{Models: map[string]*modelStats{"model": {Details: make([]RequestDetail, 0, n)}}}
			now := time.Now().UTC()
			base := now.Add(-time.Hour)
			id := func(i int) string { return fmt.Sprintf("12345678-1234-4abc-9988-%012x", i) }
			for i := range n {
				d := RequestDetail{RequestID: id(i), Timestamp: base.Add(time.Duration(i) * time.Microsecond)}
				s.recordPreparedLocked(preparedUsageRecord{"fixture", "model", d}, now)
			}
			var hit, miss [4096]string
			for i := range hit {
				index := (i * 7919) % n
				hit[i], miss[i] = id(index), id(index+n)
			}
			for _, test := range []struct {
				name string
				keys []string
				want int
			}{{"hit", hit[:], 1}, {"miss", miss[:], 0}} {
				b.Run(test.name, func(b *testing.B) {
					b.ReportAllocs()
					i := 0
					for b.Loop() {
						page := s.Details(DetailQuery{RequestID: test.keys[i%len(test.keys)]})
						if page.Total != test.want || len(page.Items) != test.want {
							b.Fatal("wrong request page")
						}
						i++
					}
				})
			}
			b.Run("scan", func(b *testing.B) {
				b.ReportAllocs()
				i := 0
				for b.Loop() {
					q := DetailQuery{RequestID: hit[i%len(hit)]}
					count := 0
					s.mu.RLock()
					err := s.window.visitFilteredDetailsLocked(b.Context(), &q, s.window.index.nextID, func(d *RequestDetail, _, _ string) bool {
						if detailMatchesQuery(d, &q) {
							count++
						}
						return false
					})
					s.mu.RUnlock()
					if err != nil || count != 1 {
						b.Fatal("wrong request count")
					}
					i++
				}
			})
		})
	}
}
