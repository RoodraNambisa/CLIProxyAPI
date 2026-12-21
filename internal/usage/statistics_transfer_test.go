package usage

import (
	"reflect"
	"sync"
	"testing"
	"time"
)

func TestPreparedRestoreTransfersIndependentOwnership(t *testing.T) {
	for _, limit := range []int{2, 100} {
		live, prepared := NewRequestStatistics(), NewRequestStatistics()
		live.SetMemoryRetention(limit, 0)
		prepared.SetMemoryRetention(limit, 0)
		now := time.Now().UTC().Add(-time.Minute)
		for i, id := range []string{"a", "b", "c"} {
			addWindowSample(prepared, now.Add(time.Duration(i)*time.Second), id, false)
		}
		addWindowSample(live, now.Add(4*time.Second), "live", false)
		if _, installed := live.ApplyPreparedRestore(prepared, live.HistoryGeneration()); !installed {
			t.Fatal("restore rejected")
		}
		before := live.Snapshot()
		if before.TotalRequests != 4 || before.TotalTokens != 4 {
			t.Fatal("live or archived counters disappeared")
		}
		// Reuse the staging store. Mutating it must not alter data under the
		// live store's independent lock, even for the same API and model.
		addWindowSample(prepared, now.Add(5*time.Second), "staged", false)
		if !reflect.DeepEqual(live.Snapshot(), before) {
			t.Fatalf("staging write leaked into restored store at limit %d", limit)
		}
		if m := prepared.Meta(); m.TotalRequests != 1 || m.TotalTokens != 1 {
			t.Fatal("staging store retained transferred data")
		}
	}
}

func TestRejectedRestorePreservesStagingWindow(t *testing.T) {
	live, prepared := NewRequestStatistics(), NewRequestStatistics()
	addWindowSample(prepared, time.Now().UTC(), "before", false)
	gen := live.HistoryGeneration()
	live.Clear()
	snapshot := prepared.Snapshot()
	if _, ok := live.ApplyPreparedRestore(prepared, gen); ok {
		t.Fatal("accepted a stale restore")
	}
	if !reflect.DeepEqual(prepared.Snapshot(), snapshot) {
		t.Fatal("rejected restore consumed staging data")
	}
}

func TestPreparedRestoreAllowsConcurrentReuse(t *testing.T) {
	live, staging := NewRequestStatistics(), NewRequestStatistics()
	now := time.Now().UTC()
	addWindowSample(staging, now, "original", false)
	if _, installed := live.ApplyPreparedRestore(staging, live.HistoryGeneration()); !installed {
		t.Fatal("restore rejected")
	}
	var writes sync.WaitGroup
	for _, store := range []*RequestStatistics{live, staging} {
		writes.Go(func() {
			store.SetMemoryRetention(8, 0)
			for i := 0; i < 128; i++ {
				addWindowSample(store, now.Add(-time.Duration(i)*time.Second), "same-id", false)
				if i%20 == 0 {
					_ = store.Snapshot()
				}
			}
		})
	}
	writes.Wait()
	for store, want := range map[*RequestStatistics]int64{live: 129, staging: 128} {
		if got := store.Summary(); got.TotalRequests != want || got.TotalTokens != want {
			t.Fatalf("totals = %d/%d, want %d independently", got.TotalRequests, got.TotalTokens, want)
		}
	}
}
