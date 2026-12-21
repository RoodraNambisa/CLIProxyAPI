package usage

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	sdk "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func recordWindow(s *RequestStatistics, at time.Time, i int) {
	d := RequestDetail{Timestamp: at, Source: fmt.Sprintf("source-%d", i), AuthIndex: fmt.Sprintf("auth-%d", i%5),
		ClientIP: fmt.Sprintf("192.0.2.%d", i), RequestPath: "/v1/example", RequestMethod: "POST", RequestID: fmt.Sprintf("id-%d", i),
		Failed: i%7 == 1, Tokens: TokenStats{InputTokens: 8, OutputTokens: 3, CachedTokens: int64(i % 4), TotalTokens: 11}}
	if i%11 == 7 {
		d.ImageAggregation.Role = "attempt"
	}
	if i%7 == 3 {
		d.Auxiliary = true
	}
	s.recordPreparedBatch([]preparedUsageRecord{{"client", fmt.Sprintf("m%d", i%3), d}})
}

func checkWindow(t *testing.T, s *RequestStatistics, limit int) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.window.index.sortLocked()
	if len(s.window.index.locations) > limit || len(s.window.index.byTime) > limit || len(s.window.index.attempts) > limit || len(s.window.index.byAuth) > limit || len(s.window.timeline.days) > limit || len(s.window.sources) > limit {
		t.Fatalf("row index overflow: %d %d", len(s.window.index.locations), len(s.window.index.byTime))
	}
	if s.window.index.tombstones == 0 && len(s.window.index.byTime) != len(s.window.index.locations) {
		t.Fatal("missing ref")
	}
	for n, ref := range s.window.index.byTime {
		if n > 0 && detailRefCompare(ref, s.window.index.byTime[n-1]) <= 0 {
			t.Fatal("time order")
		}
		d, loc := s.window.lookupDetailLocked(ref.ID)
		if d == nil {
			if s.window.index.tombstones > 0 {
				continue
			}
			t.Fatal("dangling ID")
		}
		if d.AuthIndex != "" && s.window.index.byAuth[d.AuthIndex][loc.positions[0]] != ref.ID {
			t.Fatal("auth index")
		}
		for i, b := range s.window.timeline.bucketsAtLocked(d.Timestamp) {
			if b != nil && b.detailIDs[loc.positions[i+1]] != ref.ID {
				t.Fatalf("bucket %d, ref %v", i, ref)
			}
		}
	}
	for _, buckets := range []map[int64]*usageAggregateBucket{s.window.timeline.minutes, s.window.timeline.hours, s.window.timeline.days} {
		refs := 0
		for _, b := range buckets {
			refs += len(b.detailIDs)
			if len(b.detailIDs) != int(b.Total.DetailCount) {
				t.Fatal("dangling bucket data")
			}
		}
		if refs > limit {
			t.Fatal("bucket refs not bounded")
		}
	}
	rows := 0
	for _, b := range s.window.timeline.legacyHours {
		rows += b.Rows
	}
	if rows != len(s.window.index.locations) {
		t.Fatal("duplicated hourly records")
	}
	if len(s.window.index.strings) > min(13*limit, maxInternStrings) {
		t.Fatalf("interning grew to %d", len(s.window.index.strings))
	}
}

func TestWindowRetainsTotalsAndNewestRows(t *testing.T) {
	live, ref := NewRequestStatistics(), NewRequestStatistics()
	if live.memory.limit != 1_000_000 || live.memory.age != 0 {
		t.Fatal("default memory policy")
	}
	live.SetMemoryRetention(19, 0)
	now := time.Now().UTC().Truncate(time.Hour).Add(-36 * time.Hour)
	rng := rand.New(rand.NewPCG(3, 2))
	for i := 0; i < 2003; i++ {
		at := now.Add(time.Duration(rng.IntN(500)) * time.Minute)
		recordWindow(live, at, i)
		recordWindow(ref, at, i)
		if i%41 == 0 {
			checkWindow(t, live, 19)
		}
	}
	checkWindow(t, live, 19)
	if len(live.window.auths) > 5 || len(live.window.timeline.legacyHours) > 10 {
		t.Fatal("uncapped legacy index")
	}
	if live.DetailCount() != 19 {
		t.Fatal("wrong window")
	}
	// Retention breaks ties by insertion ID. UI pages also break timestamp ties by model and API.
	ref.window.index.sortLocked()
	if !slices.Equal(live.window.index.byTime, ref.window.index.byTime[len(ref.window.index.byTime)-19:]) {
		t.Fatal("window is not the latest by time and ID")
	}
	if page := live.Details(DetailQuery{Limit: 50}); page.Total != 19 || len(page.Items) != 19 {
		t.Fatalf("page total %d", page.Total)
	}
	a, b := live.SummaryWithoutSources(), ref.SummaryWithoutSources()
	a.Version = b.Version
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("lifetime mismatch: got %+v want %+v", a, b)
	}
	if !reflect.DeepEqual(live.AuthSummaries(), ref.AuthSummaries()) {
		t.Fatal("credential totals")
	}
	for i := 0; i < 5; i++ {
		key := fmt.Sprintf("auth-%d", i)
		av, _ := live.AuthModelSummaries(key)
		bv, _ := ref.AuthModelSummaries(key)
		if !reflect.DeepEqual(av, bv) {
			t.Fatalf("model totals %s", key)
		}
	}
	charges := map[string]ModelPrice{
		"m0": {InputPerMillion: 2, OutputPerMillion: 8, CachedInputPerMillion: .2},
		"m1": {InputPerMillion: 1, OutputPerMillion: 5, CachedInputPerMillion: .1},
		"m2": {InputPerMillion: .4, OutputPerMillion: 2, CachedInputPerMillion: .04},
	}
	_, actual := live.AuthSummariesWithCosts([]string{"auth-1", "auth-4"}, charges)
	_, expected := ref.AuthSummariesWithCosts([]string{"auth-1", "auth-4"}, charges)
	if !reflect.DeepEqual(actual, expected) {
		t.Fatalf("credential cost: %v / %v", actual, expected)
	}
	live.SetMemoryRetention(3, 0)
	checkWindow(t, live, 3)
	if live.DetailCount() != 3 || live.Meta().TotalTokens != int64(2003*11) {
		t.Fatal("shrink lost history")
	}
	live.SetMemoryRetention(0, 0)
	if live.memory.limit != 1_000_000 || live.DetailCount() != 3 {
		t.Fatal("reset resurrected rows")
	}
}

func TestWindowIdleExpirationAndCredentialRemoval(t *testing.T) {
	s := NewRequestStatistics()
	s.SetMemoryRetention(300, 1)
	at := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	for i := 0; i < 50; i++ {
		recordWindow(s, at, i)
	}
	s.sweepMemory(at.Add(24 * time.Hour))
	if s.DetailCount() != 50 {
		t.Fatal("removed exact cutoff")
	}
	s.sweepMemory(at.Add(24*time.Hour + time.Nanosecond))
	checkWindow(t, s, 0)
	if len(s.window.index.strings) != 0 || len(s.window.auths) != 0 || len(s.window.apis) != 0 || s.DetailCount() != 0 || s.Meta().TotalTokens != 550 {
		t.Fatal("idle eviction kept references or lost totals")
	}
	if s.archive == nil || len(s.archive.hours) != 1 {
		t.Fatal("unexpected aggregated clock")
	}
	s.sweepMemory(at.Add(usageHourRetention + time.Hour))
	if len(s.archive.hours) != 0 || s.Meta().TotalTokens != 550 {
		t.Fatal("old clocks not released")
	}
	for i := 0; i < 10; i++ {
		recordWindow(s, time.Now().UTC(), i)
	}
	if n := s.RemoveAuthIndexes([]string{"auth-3"}); n != 12 {
		t.Fatalf("removed %d", n)
	}
	if _, ok := s.AuthSummary("auth-3"); ok || s.Meta().TotalTokens != 48*11 {
		t.Fatal("deleted auth in archive")
	}
	s.PruneAuthIndexes(map[string]struct{}{"auth-0": {}})
	if s.Meta().TotalTokens != 12*11 {
		t.Fatalf("reconcile result %+v", s.Meta())
	}
	s.Clear()
	if s.archive != nil || s.Meta().TotalTokens != 0 || s.memory.limit != 300 || s.memory.age != 24*time.Hour {
		t.Fatal("clear changed policy or kept archive")
	}
}

func TestWindowSnapshotKeepsOnlyAggregateEvidence(t *testing.T) {
	s := NewRequestStatistics()
	s.SetMemoryRetention(7, 0)
	now := time.Now().UTC().Truncate(time.Minute).Add(-3 * time.Hour)
	for i := 0; i < 250; i++ {
		recordWindow(s, now.Add(time.Duration(i)*time.Second), i)
	}
	price := map[string]ModelPrice{
		"m0": {InputPerMillion: 1, OutputPerMillion: 2, CachedInputPerMillion: .2},
		"m1": {InputPerMillion: 2, OutputPerMillion: 3, CachedInputPerMillion: .3},
		"m2": {InputPerMillion: 3, OutputPerMillion: 4, CachedInputPerMillion: .4},
	}
	total := s.Costs(CostQuery{Prices: price}).Total
	path := filepath.Join(t.TempDir(), "stats")
	if _, err := PersistRequestStatistics(path, s); err != nil {
		t.Fatal(err)
	}
	file, _ := os.ReadFile(path)
	if strings.Contains(string(file), "source-123") || strings.Contains(string(file), "192.0.2.123") || strings.Contains(string(file), "id-123") {
		t.Fatal("archived request metadata was persisted")
	}
	for _, limit := range []int{3, 7, 500} {
		loaded, prep, _, err := PrepareRequestStatisticsWithPolicy(t.Context(), path, PersistencePolicy{MemoryMaxDetails: limit})
		if !loaded || err != nil {
			t.Fatal(err)
		}
		dst := prep.Statistics
		checkWindow(t, dst, min(7, limit))
		if dst.Meta().TotalTokens != 2750 || dst.DetailCount() != min(7, limit) || dst.Costs(CostQuery{Prices: price}).Total != total {
			t.Fatalf("roundtrip failed: %+v", dst.Meta())
		}
	}
	exported, err := json.Marshal(s.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	var snap StatisticsSnapshot
	if err := json.Unmarshal(exported, &snap); err != nil {
		t.Fatal(err)
	}
	dst := NewRequestStatistics()
	dst.MergeSnapshot(snap)
	if dst.Meta().TotalTokens != 2750 || dst.Costs(CostQuery{Prices: price}).Total != total {
		t.Fatal("export missing totals")
	}
	dst.MergeSnapshot(snap)
	if dst.Meta().TotalTokens != 2750 {
		t.Fatal("repeated import counted twice")
	}
}

func TestWindowDiskPolicyDoesNotShrinkMemory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stats")
	s := NewRequestStatistics()
	base := time.Now().UTC().Add(-70 * time.Hour)
	for i := 0; i < 20; i++ {
		recordWindow(s, base.Add(time.Duration(i)*3*time.Hour), i)
	}
	result, err := PersistRequestStatisticsWithPolicy(path, s, PersistencePolicy{DetailRetentionDays: 1})
	if err != nil || result.Pruned == 0 || s.DetailCount() != 20 {
		t.Fatalf("disk retention %+v %v", result, err)
	}
	snap, err := LoadSnapshotFile(path)
	if err != nil || snap.TotalTokens != 220 || snapshotDetailCount(snap) != 20-result.Pruned {
		t.Fatalf("disk result %v total %d", err, snap.TotalTokens)
	}
	if _, err = RewriteRequestStatisticsWithPolicy(path, s, PersistencePolicy{MaxBytes: 50}); err == nil {
		t.Fatal("expected budget failure")
	}
	if after, e := LoadSnapshotFile(path); e != nil || after.TotalTokens != 220 || s.DetailCount() != 20 {
		t.Fatal("failed save damaged snapshot")
	}
}

func TestWindowSpoolDuringEviction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stats")
	s := NewRequestStatistics()
	s.SetMemoryRetention(777, 0)
	base := time.Now().UTC().Add(-2 * time.Hour)
	for i := 0; i < 1000; i++ {
		recordWindow(s, base.Add(time.Duration(i)*time.Second), i)
	}
	spool, err := spoolRequestStatisticsWithCapture(path, s, func() {
		for i := 1000; i < 1850; i++ {
			recordWindow(s, base.Add(time.Duration(i)*time.Second), i)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer spool.closeAndRemove()
	trim, err := calculateStatisticsStreamTrim(spool, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err = installStatisticsStream(path, spool, trim); err != nil {
		t.Fatal(err)
	}
	after, err := LoadSnapshotFile(path)
	if err != nil || after.TotalTokens != 11000 || s.Meta().TotalTokens != 1850*11 {
		t.Fatalf("epoch %d %v", after.TotalTokens, err)
	}
}

func TestWindowConcurrentQueriesAndIngestion(t *testing.T) {
	s := NewRequestStatistics()
	s.SetMemoryRetention(130, 0)
	at := time.Now().UTC().Add(-time.Hour)
	var w sync.WaitGroup
	for j := range 4 {
		w.Go(func() {
			for n := range 500 {
				s.Record(context.Background(), sdk.Record{APIKey: "api", Model: "m", AuthIndex: fmt.Sprintf("k%d", j), RequestedAt: at.Add(time.Duration(n) * time.Second), Detail: sdk.Detail{InputTokens: 42}})
				if n%40 == 0 {
					s.Details(DetailQuery{Limit: 40})
					s.AuthSummaries()
					s.SummaryWithoutSources()
					s.Meta()
				}
			}
		})
	}
	w.Wait()
	checkWindow(t, s, 130)
	if s.Meta().TotalRequests != 2000 || s.Meta().TotalTokens != 84000 {
		t.Fatalf("lost concurrent updates %+v", s.Meta())
	}
	if !slices.IsSortedFunc(s.window.index.byTime, detailRefCompare) {
		t.Fatal("invalid sort")
	}
}

func TestWindowResizeWhileCollecting(t *testing.T) {
	s := NewRequestStatistics()
	base := time.Now().UTC().Add(-2 * time.Hour)
	const rows = 8000
	for i := range rows {
		recordWindow(s, base.Add(time.Duration(i)*time.Millisecond), i)
	}
	var w sync.WaitGroup
	w.Go(func() { s.SetMemoryRetention(320, 1) })
	w.Go(func() {
		for i := range 1000 {
			recordWindow(s, base.Add(time.Duration(rows+(i^7))*time.Millisecond), i+rows)
			if i%16 == 0 {
				s.Details(DetailQuery{Limit: 25})
			}
		}
	})
	w.Wait()
	checkWindow(t, s, 320)
	if s.DetailCount() != 320 || s.Meta().TotalTokens != 99000 {
		t.Fatalf("bad resize %d %+v", s.DetailCount(), s.Meta())
	}
}

func TestCompactUsageContextDetachesLargeInputs(t *testing.T) {
	type payload struct{}
	meta := sdk.RequestMetadata{APIIdentifier: "api", ClientIP: "192.0.2.1", Method: "POST", Path: "/v1/responses"}
	parent, cancel := context.WithCancel(context.WithValue(t.Context(), payload{}, make([]byte, 1<<20)))
	ctx := compactUsageContext(sdk.WithRequestMetadata(parent, meta))
	cancel()
	if ctx.Value(payload{}) != nil || ctx.Err() != nil {
		t.Fatal("dispatcher kept parent or cancel tree")
	}
	if got, ok := sdk.RequestMetadataFromContext(ctx); !ok || got != meta {
		t.Fatalf("stripped stable usage fields %+v", got)
	}
}

func TestWindowStringInternBudget(t *testing.T) {
	s := NewRequestStatistics()
	for i := range maxInternStrings + 3 {
		str := fmt.Sprintf("k-%d", i)
		if got := s.window.index.internStringLocked(str); got != str {
			t.Fatal("bypassed string mutated")
		}
	}
	if len(s.window.index.strings) != maxInternStrings {
		t.Fatal("uncapped string table")
	}
	s.window.index.releaseStringsLocked("k-1", "k-2", &RequestDetail{})
	s.window.index.internStringLocked(strings.Repeat("v", maxInternStringBytes+1))
	if len(s.window.index.strings) != maxInternStrings-2 {
		t.Fatal("released strings still pinned or long string interned")
	}
}

func TestWindowArchiveCapacityAndCounters(t *testing.T) {
	a := newUsageArchive()
	base := time.Now().UTC().Truncate(time.Hour).Add(-3 * time.Hour)
	var v archiveValue
	v.First = base
	v.addDetail(RequestDetail{Timestamp: base, Tokens: TokenStats{InputTokens: 2, TotalTokens: 2}})
	for i := range archiveHourCells + 1 {
		at := base.Add(time.Duration(i%2) * time.Hour)
		v.First = at
		v.LastUsedAt = at
		a.addValue(archiveSeries{API: "api", Auth: fmt.Sprintf("auth-%d", i), Model: "standard"}, &v, archiveHour(at), true, time.Now().UTC())
	}
	if a.cells > archiveHourCells || a.total.DetailCount != archiveHourCells+1 || a.total.TotalTokens != 2*(archiveHourCells+1) {
		t.Fatal("archive coverage lost at cell limit")
	}
	count := int64(0)
	a.visit(TimeRange{From: base, To: base.Add(time.Hour)}, func(_ archiveSeries, v *archiveValue) { count += v.DetailCount })
	if count != archiveHourCells/2+1 {
		t.Fatalf("compacted hour %d", count)
	}
}
