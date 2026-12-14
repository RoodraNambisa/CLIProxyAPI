package usage

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func boundedRows(limit int, hours ...int) *RequestStatistics {
	s := NewRequestStatistics()
	s.SetMemoryRetention(limit, 0)
	at := time.Now().UTC().Truncate(24 * time.Hour).Add(-2 * 24 * time.Hour)
	for _, h := range hours {
		usageTestRecord(s, "s", at.Add(time.Duration(h)*time.Hour), int64(h))
	}
	return s
}

func prepareHistory(t *testing.T, path string) *RequestStatistics {
	t.Helper()
	ok, s, _, err := PrepareRequestStatistics(t.Context(), path)
	if err != nil || !ok {
		t.Fatalf("prepare: %v loaded=%v", err, ok)
	}
	return s
}

func assertLifetime(t *testing.T, s *RequestStatistics, n, tokens int64) {
	t.Helper()
	m := s.Meta()
	if m.TotalRequests != n || m.TotalTokens != tokens {
		t.Errorf("requests/tokens=%d/%d want %d/%d (active=%d)", m.TotalRequests, m.TotalTokens, n, tokens, s.DetailCount())
	}
}

func TestUsageArchivePending(t *testing.T) {
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	live := boundedRows(1, 1, 2)
	assertLifetime(t, live, 2, 3)
	for range 2 {
		if err := PersistPendingRequestStatistics(path, live); err != nil {
			t.Fatal(err)
		}
		assertLifetime(t, prepareHistory(t, path), 2, 3)
	}
}

func TestUsageArchiveRepeatWithSmallerWindow(t *testing.T) {
	incoming := boundedRows(2, 1, 2, 3).Snapshot()
	dst := boundedRows(1)
	for i := 0; i < 2; i++ {
		r, err := dst.ImportSnapshot(incoming)
		if i == 0 && err != nil || i > 0 && err == nil && r.Added > 0 {
			t.Fatalf("import %d: %+v err=%v", i+1, r, err)
		}
		assertLifetime(t, dst, 3, 6)
	}
}

func TestUsageArchivePendingReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	if err := SaveSnapshotFile(path, boundedRows(1, 1).Snapshot()); err != nil {
		t.Fatal(err)
	}
	if err := PersistPendingRequestStatistics(path, boundedRows(1, 2)); err != nil {
		t.Fatal(err)
	}
	merged := prepareHistory(t, path)
	assertLifetime(t, merged, 2, 3)
	// Reproduce a crash between installation of the main file and sidecar removal.
	spool, err := spoolRequestStatistics(path, merged)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.closeAndRemove()
	trim, err := calculateStatisticsStreamTrim(spool, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := installStatisticsStream(path, spool, trim); err != nil {
		t.Fatal(err)
	}
	assertLifetime(t, prepareHistory(t, path), 2, 3)
}

func TestUsageArchiveLegacyTotals(t *testing.T) {
	for _, version := range []int{0, 1, 2, 3} {
		path := filepath.Join(t.TempDir(), StatisticsFileName)
		want := StatisticsSnapshot{TotalRequests: 3, SuccessCount: 2, FailureCount: 1, TotalTokens: 17}
		var b []byte
		switch version {
		case 0:
			b, _ = json.Marshal(want)
		case 1:
			b, _ = json.Marshal(StatisticsFilePayload{Version: 1, Usage: want})
		case 2:
			b = []byte("{\"kind\":\"header\",\"version\":2,\"total_requests\":3,\"success_count\":2,\"failure_count\":1,\"total_tokens\":17}\n{\"kind\":\"footer\"}\n")
		case 3:
			if err := SaveSnapshotFile(path, want); err != nil {
				t.Fatal(err)
			}
		}
		if b != nil {
			if err := os.WriteFile(path, b, 0600); err != nil {
				t.Fatal(err)
			}
		}
		loaded, err := LoadSnapshotFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if loaded.TotalTokens != 17 {
			t.Fatal("totals missing in LoadSnapshotFile")
		}
		t.Log("version", version)
		assertLifetime(t, prepareHistory(t, path), 3, 17)
	}
}

func TestUsageArchiveRestoreReportsConflict(t *testing.T) {
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	if err := SaveSnapshotFile(path, boundedRows(1, 1, 2, 3).Snapshot()); err != nil {
		t.Fatal(err)
	}
	live := boundedRows(1, 1)
	ok, result, err := RestoreRequestStatistics(path, live)
	t.Logf("loaded=%t, result=%+v, error=%v", ok, result, err)
	if err != ErrUsageArchiveOverlap {
		t.Fatal("overlap not reported")
	}
}

func TestUsageArchiveRawSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	data, err := json.Marshal(boundedRows(1, 1, 2).Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	snap, err := LoadSnapshotFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Archive == nil {
		t.Fatal("raw snapshot lost its archive")
	}
	assertLifetime(t, prepareHistory(t, path), 2, 3)
}

func TestUsageArchiveDuplicateArchiveRows(t *testing.T) {
	snap := boundedRows(1, 1, 2).Snapshot()
	snap.Archive.Rows = append(snap.Archive.Rows, snap.Archive.Rows[0])
	dst := NewRequestStatistics()
	result, err := dst.ImportSnapshot(snap)
	t.Logf("result=%+v, error=%v", result, err)
	if err == nil || dst.Meta().TotalRequests != 0 {
		t.Fatal("duplicate aggregate accepted")
	}
}

func TestUsageArchiveDistinctRequestIDs(t *testing.T) {
	src := NewRequestStatistics()
	at := time.Now().UTC().Add(-time.Hour)
	for _, id := range []string{"A", "B"} {
		src.recordPreparedBatch([]preparedUsageRecord{{"api", "m", RequestDetail{Timestamp: at, RequestID: id, Tokens: TokenStats{TotalTokens: 1}}}})
	}
	assertLifetime(t, src, 2, 2)
	dst := NewRequestStatistics()
	r, err := dst.ImportSnapshot(src.Snapshot())
	t.Logf("result=%+v error=%v", r, err)
	assertLifetime(t, dst, 2, 2)
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	if err := PersistPendingRequestStatistics(path, src); err != nil {
		t.Fatal(err)
	}
	assertLifetime(t, prepareHistory(t, path), 2, 2)
}

func TestUsageArchiveDeleteBeforeRestore(t *testing.T) {
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	history := NewRequestStatistics()
	history.SetMemoryRetention(1, 0)
	at := time.Now().UTC().Add(-time.Hour)
	recordWindow(history, at, 0)
	recordWindow(history, at.Add(time.Second), 1)
	if err := SaveSnapshotFile(path, history.Snapshot()); err != nil {
		t.Fatal(err)
	}
	dst := NewRequestStatistics()
	g, stop := dst.BeginRestore()
	defer stop()
	prepared := prepareHistory(t, path)
	n := dst.RemoveAuthIndexes([]string{"auth-0"})
	_, applied := dst.ApplyPreparedRestore(prepared, g)
	_, exists := dst.AuthSummary("auth-0")
	if _, ok := dst.AuthSummary("auth-1"); !ok {
		t.Fatal("unrelated history dropped")
	}
	if exists {
		t.Errorf("removed=%d restore applied=%v auth-0 exists=%v", n, applied, exists)
	}
}

func TestUsageArchiveHourGap(t *testing.T) {
	dst := boundedRows(1, 1, 3, 4)
	incoming := boundedRows(1, 2).Snapshot()
	r, err := dst.ImportSnapshot(incoming)
	t.Logf("result=%+v error=%v", r, err)
	assertLifetime(t, dst, 4, 10)
}

func TestUsageArchiveRangeOlder(t *testing.T) {
	base := time.Now().UTC().Truncate(time.Hour)
	s := NewRequestStatistics()
	s.SetMemoryRetention(1, 0)
	usageTestRecord(s, "old", base.Add(-time.Hour), 1)
	usageTestRecord(s, "future", base.Add(2*time.Hour), 2)
	usageTestRecord(s, "latest", base.Add(3*time.Hour), 3)
	assertLifetime(t, s, 3, 6)
	got := s.SummaryForRange(TimeRange{From: base.Add(time.Hour), To: base.Add(4 * time.Hour)})
	if got.TotalRequests != 2 || got.TotalTokens != 5 {
		t.Errorf("range requests/tokens %d/%d want 2/5", got.TotalRequests, got.TotalTokens)
	}
}

func TestUsageArchiveLongAPIDelete(t *testing.T) {
	s := NewRequestStatistics()
	s.SetMemoryRetention(1, 0)
	at := time.Now().UTC().Add(-time.Hour)
	name := strings.Repeat("a", archiveDimensionBytes+1)
	s.recordPreparedBatch([]preparedUsageRecord{{name, "m", RequestDetail{AuthIndex: "auth", Timestamp: at, Tokens: TokenStats{TotalTokens: 1}}}})
	usageTestRecord(s, "retained", at.Add(time.Minute), 2)
	n := s.RemoveAuthIndexes([]string{"auth"})
	t.Logf("removed=%d overflow=%v", n, s.Snapshot().Archive != nil && s.Snapshot().Archive.Overflow)
	assertLifetime(t, s, 1, 2)
}
