package usage

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestDiskWindowIdleAndCutoff(t *testing.T) {
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	synctest.Test(t, func(t *testing.T) {
		s := NewRequestStatistics()
		now := time.Now().UTC()
		addCheckpointRow(s, now.Add(-48*time.Hour), "expired")
		addCheckpointRow(s, now.Add(-23*time.Hour), "live")
		policy := PersistencePolicy{DetailRetentionDays: 1}
		save := func(saved bool, want int) {
			t.Helper()
			got, err := PersistRequestStatisticsWithPolicy(path, s, policy)
			if err != nil || got.Saved != saved || s.HasPendingPersistence() || s.DetailCount() != 2 {
				t.Fatalf("checkpoint=%+v, want saved=%v, live=%d, error=%v", got, saved, s.DetailCount(), err)
			}
			snapshot, err := LoadSnapshotFile(path)
			if err != nil || snapshotDetailCount(snapshot) != want || snapshot.TotalTokens != 2 {
				t.Fatalf("restored detail count=%d want=%d tokens=%d error=%v", snapshotDetailCount(snapshot), want, snapshot.TotalTokens, err)
			}
		}
		save(true, 1)
		save(false, 1)
		time.Sleep(time.Hour)
		save(false, 1)
		time.Sleep(time.Nanosecond)
		save(true, 0)
		time.Sleep(time.Hour * 24)
		save(false, 0)

		// Relaxing a disk-only policy can recover both still-live details.
		policy.DetailRetentionDays = 0
		save(true, 2)
		save(false, 2)
	})
}

func TestDiskWindowAfterSizeTrim(t *testing.T) {
	s := NewRequestStatistics()
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	at := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)
	for i := range 12 {
		d := RequestDetail{Timestamp: at.Add(time.Duration(i) * time.Minute), Tokens: TokenStats{InputTokens: 1, TotalTokens: 1}, ErrorMessage: strings.Repeat("x", 1024)}
		s.recordPreparedBatch([]preparedUsageRecord{{"a", "m", d}})
	}
	policy := PersistencePolicy{DetailRetentionDays: 1, MaxBytes: 6 * 1024}
	first, err := PersistRequestStatisticsWithPolicy(path, s, policy)
	if err != nil || !first.Saved || first.Pruned == 0 || first.DetailCount == 0 {
		t.Fatalf("initial trim=%+v error=%v", first, err)
	}
	if want := at.Add(time.Duration(first.Pruned) * time.Minute); !s.history.disk.first.Equal(want) {
		t.Fatalf("first retained=%v want=%v", s.history.disk.first, want)
	}
	if got, errSave := PersistRequestStatisticsWithPolicy(path, s, policy); errSave != nil || got.Saved {
		t.Fatalf("repeated byte trim=%+v error=%v", got, errSave)
	}
	bad := policy
	bad.MaxBytes = 1
	for range 2 {
		if _, errSave := PersistRequestStatisticsWithPolicy(path, s, bad); errSave == nil {
			t.Fatal("unsatisfied budget was cached")
		}
	}
	if got, errSave := PruneAndPersistRequestStatistics(path, s, policy); errSave != nil || !got.Saved || s.DetailCount() != first.DetailCount {
		t.Fatalf("manual prune=%+v remaining=%d error=%v", got, s.DetailCount(), errSave)
	}
}

func TestDiskWindowPolicyChangesAndFreshRows(t *testing.T) {
	s := NewRequestStatistics()
	dir := t.TempDir()
	path := filepath.Join(dir, "first")
	policy := PersistencePolicy{DetailRetentionDays: 1}
	addCheckpointRow(s, time.Now().UTC().Add(-48*time.Hour), "old")
	if got, err := PersistRequestStatisticsWithPolicy(path, s, policy); err != nil || !got.Saved || got.DetailCount != 0 {
		t.Fatalf("first save=%+v err=%v", got, err)
	}
	addCheckpointRow(s, time.Now().UTC(), "fresh")
	if got, err := PersistRequestStatisticsWithPolicy(path, s, policy); err != nil || !got.Saved || got.DetailCount != 1 {
		t.Fatalf("fresh save=%+v err=%v", got, err)
	}
	path = filepath.Join(dir, "second")
	if got, err := PersistRequestStatisticsWithPolicy(path, s, policy); err != nil || !got.Saved {
		t.Fatalf("new destination save=%+v err=%v", got, err)
	}
	if got, err := RewriteRequestStatisticsWithPolicy(path, s, policy); err != nil || !got.Saved {
		t.Fatalf("forced rewrite=%+v err=%v", got, err)
	}
}

func TestStreamArchiveCellIdentity(t *testing.T) {
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	local := time.FixedZone("half-hour", 5*3600+1800)
	at := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour).In(local)
	row := func(t time.Time, historical bool) archiveRow {
		r := archiveRow{archiveSeries: archiveSeries{API: "api", Model: "m", Auth: "a"}, Historical: historical}
		r.First = t
		r.addDetail(RequestDetail{Timestamp: t, Tokens: TokenStats{InputTokens: 1, TotalTokens: 1}})
		return r
	}
	a := row(at, false)
	b := row(at.Add(31*time.Minute), false)
	h := row(at, true)
	for _, tc := range []struct {
		name      string
		rows      []archiveRow
		duplicate bool
	}{
		{"local calendar boundary", []archiveRow{a, b, h}, false},
		{"repeated hour", []archiveRow{a, b, a}, true},
		{"same cell different timestamps", []archiveRow{a, row(at.Add(time.Minute), false)}, true},
		{"historical", []archiveRow{h, row(at.Add(-time.Hour), true)}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var raw []byte
			appendLine := func(record statisticsStreamEnvelope) {
				line, err := marshalStatisticsStreamLine(record)
				if err != nil {
					t.Fatal(err)
				}
				raw = append(raw, line...)
			}
			appendLine(statisticsStreamEnvelope{Kind: "header", Version: StatisticsFileVersion})
			for i := range tc.rows {
				appendLine(statisticsStreamEnvelope{Kind: "archive", Rollup: &tc.rows[i]})
			}
			appendLine(statisticsStreamEnvelope{Kind: "footer", Rollups: int64(len(tc.rows))})
			if err := os.WriteFile(path, raw, 0600); err != nil {
				t.Fatal(err)
			}
			loaded, prepared, _, err := PrepareRequestStatistics(t.Context(), path)
			if tc.duplicate {
				if loaded || prepared != nil || err == nil || !strings.Contains(err.Error(), "repeated archive row") {
					t.Fatalf("duplicate accepted: loaded=%v err=%v", loaded, err)
				}
				return
			}
			if err != nil || !loaded || prepared.Meta().TotalTokens != int64(len(tc.rows)) || len(prepared.Snapshot().Archive.Rows) != len(tc.rows) {
				t.Fatalf("distinct archive cells lost: loaded=%v err=%v", loaded, err)
			}
		})
	}
}
