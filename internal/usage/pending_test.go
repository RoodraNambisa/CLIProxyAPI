package usage

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func addCheckpointRow(s *RequestStatistics, at time.Time, id string) {
	s.recordPreparedBatch([]preparedUsageRecord{{
		apiName: "api", modelName: "m",
		detail: RequestDetail{
			RequestID: id, Timestamp: at, AuthIndex: "a",
			Tokens: TokenStats{InputTokens: 1, TotalTokens: 1},
		},
	}})
}

func TestPendingStatisticsPreservesWriters(t *testing.T) {
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	pending := PendingStatisticsFilePath(path)
	at := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	legacy := NewRequestStatistics()
	addCheckpointRow(legacy, at, "previous")
	if err := SaveSnapshotFile(pending, legacy.Snapshot()); err != nil {
		t.Fatal(err)
	}

	save := func(s *RequestStatistics, want int64) {
		t.Helper()
		if err := PersistPendingRequestStatistics(path, s); err != nil {
			t.Fatal(err)
		}
		snapshot, err := LoadSnapshotFile(pending)
		if err != nil || snapshot.TotalRequests != want || snapshot.TotalTokens != want {
			t.Fatalf("pending requests/tokens = %d/%d, want %d, error = %v", snapshot.TotalRequests, snapshot.TotalTokens, want, err)
		}
		loaded, prep, _, err := PrepareRequestStatisticsWithPolicy(t.Context(), path, PersistencePolicy{MemoryMaxDetails: 1})
		if err != nil || !loaded {
			t.Fatalf("restore loaded=%v err=%v", loaded, err)
		}
		stat := prep.Statistics
		if got := stat.Meta(); got.TotalTokens != want || got.TotalRequests != want || stat.DetailCount() != 1 {
			t.Fatalf("restored requests/tokens = %d/%d, want %d, details=%d", got.TotalRequests, got.TotalTokens, want, stat.DetailCount())
		}
		if !stat.HasPendingPersistence() {
			t.Fatal("pending data was marked persisted before the main checkpoint")
		}
	}

	// Both sources generate the same hourly billing cell. Old rows move
	// between the detail window and the ledger between repeated saves.
	a, b := NewRequestStatistics(), NewRequestStatistics()
	a.SetMemoryRetention(1, 0)
	b.SetMemoryRetention(1, 0)
	addCheckpointRow(a, at, "A1")
	save(a, 2)
	addCheckpointRow(a, at, "A2")
	save(a, 3)
	addCheckpointRow(b, at, "B1")
	addCheckpointRow(b, at, "B2")
	save(b, 5)
	addCheckpointRow(a, at, "A3")
	save(a, 6)
	save(b, 6)
	save(a, 6)

	// Simulate a restart without changing any shared process state.
	raw, err := os.ReadFile(pending)
	if err != nil {
		t.Fatal(err)
	}
	raw = bytes.ReplaceAll(raw, []byte(`"pending_source":"`), []byte(`"pending_source":"earlier/`))
	if err = os.WriteFile(pending, raw, 0600); err != nil {
		t.Fatal(err)
	}
	c := NewRequestStatistics()
	c.SetMemoryRetention(1, 0)
	addCheckpointRow(c, at, "C1")
	save(c, 7)
	addCheckpointRow(c, at, "C2")
	save(c, 8)
	raw, err = os.ReadFile(pending)
	if err != nil || bytes.Count(raw, []byte(`"kind":"header"`)) != 2 {
		t.Fatalf("previous process streams were not compacted: %v", err)
	}
	_, combined, _, err := PrepareRequestStatistics(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	if saved, errSave := PersistRequestStatistics(path, combined); errSave != nil || !saved {
		t.Fatalf("checkpoint saved=%v err=%v", saved, errSave)
	}
	if _, errStat := os.Stat(pending); !os.IsNotExist(errStat) {
		t.Fatalf("pending survived checkpoint: %v", errStat)
	}
	if snapshot, errLoad := LoadSnapshotFile(path); errLoad != nil || snapshot.TotalRequests != 8 {
		t.Fatalf("main checkpoint requests=%d err=%v", snapshot.TotalRequests, errLoad)
	}
}

func TestPendingStatisticsProtectsDamagedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	pending := PendingStatisticsFilePath(path)
	s := NewRequestStatistics()
	addCheckpointRow(s, time.Now().UTC(), "A")
	if err := PersistPendingRequestStatistics(path, s); err != nil {
		t.Fatal(err)
	}
	good, err := os.ReadFile(pending)
	if err != nil {
		t.Fatal(err)
	}
	continued := bytes.Replace(good, []byte(`"kind":"header"`), []byte(`"pending_more":true,"kind":"header"`), 1)
	for name, damaged := range map[string][]byte{
		"missing footer":       good[:bytes.LastIndex(good, []byte(`{"kind":"footer"`))],
		"extra stream":         append(bytes.Clone(good), good...),
		"missing continuation": continued,
		"duplicate source":     append(bytes.Clone(continued), good...),
	} {
		t.Run(name, func(t *testing.T) {
			if errWrite := os.WriteFile(pending, damaged, 0600); errWrite != nil {
				t.Fatal(errWrite)
			}
			if _, _, _, errLoad := PrepareRequestStatistics(t.Context(), path); errLoad == nil {
				t.Fatal("damaged pending stream restored")
			}
			if errSave := PersistPendingRequestStatistics(path, s); errSave == nil {
				t.Fatal("damaged pending stream overwritten")
			}
			got, errRead := os.ReadFile(pending)
			if errRead != nil || !bytes.Equal(damaged, got) {
				t.Fatalf("damaged file changed: %v", errRead)
			}
		})
	}
}

type checkpointContext struct {
	context.Context
	afterCapture func()
}

func (c *checkpointContext) Done() <-chan struct{} {
	if f := c.afterCapture; f != nil {
		c.afterCapture = nil
		f()
	}
	return c.Context.Done()
}

func TestPendingStatisticsCaptureDuringRetirement(t *testing.T) {
	source, target := NewRequestStatistics(), NewRequestStatistics()
	at := time.Now().UTC().Add(-time.Hour)
	source.SetMemoryRetention(2, 0)
	for _, id := range []string{"A", "B", "C"} {
		addCheckpointRow(source, at, id)
	}
	ctx := &checkpointContext{Context: t.Context(), afterCapture: func() {
		source.SetMemoryRetention(1, 0)
		addCheckpointRow(source, at.Add(-time.Minute), "late")
		addCheckpointRow(source, at.Add(time.Minute), "later")
	}}
	if err := copyRequestStatisticsRecords(ctx, source, target); err != nil {
		t.Fatal(err)
	}
	if got := target.Meta(); got.TotalTokens != 3 || got.TotalRequests != 3 || target.DetailCount() != 0 || source.spooling != nil {
		t.Fatalf("captured=%+v retained=%d", got, target.DetailCount())
	}
	if source.Meta().TotalTokens != 5 {
		t.Fatal("concurrent rows missing from live store")
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := copyRequestStatisticsRecords(canceled, source, target); err != context.Canceled || source.spooling != nil {
		t.Fatalf("canceled capture left listener installed: %v", err)
	}
}

func TestPendingStatisticsHighWaterBetweenBatches(t *testing.T) {
	s := NewRequestStatistics()
	at := time.Now().UTC().Add(-time.Hour)
	const count = statisticsStreamBatchSize + 9
	for i := range count {
		addCheckpointRow(s, at, fmt.Sprint(i))
	}
	capture, err := beginStatisticsCapture(s)
	if err != nil {
		t.Fatal(err)
	}
	defer capture.end()
	copied := 0
	err = capture.batches(t.Context(), func(rows []persistedUsageRecord) error {
		copied += len(rows)
		if copied == statisticsStreamBatchSize {
			s.SetMemoryRetention(2, 0)
			addCheckpointRow(s, at.Add(-time.Minute), "late")
			addCheckpointRow(s, at.Add(time.Minute), "new")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if capture.retired == nil || copied != statisticsStreamBatchSize+1 || capture.retired.total.DetailCount != 8 {
		t.Fatalf("captured count mismatch: copied=%d, retired=%+v", copied, capture.retired)
	}
}

func TestPendingStatisticsFileConcurrentShrink(t *testing.T) {
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	pending := PendingStatisticsFilePath(path)
	at := time.Now().UTC().Add(-time.Hour)
	s := NewRequestStatistics()
	s.SetMemoryRetention(2, 0)
	for _, id := range []string{"A", "B", "C"} {
		addCheckpointRow(s, at, id)
	}
	captured := make(chan struct{})
	updated := make(chan struct{})
	go func() {
		defer close(updated)
		<-captured
		s.SetMemoryRetention(1, 0)
		addCheckpointRow(s, at.Add(-time.Minute), "late")
		addCheckpointRow(s, at.Add(time.Minute), "new")
	}()
	if err := savePendingStatistics(path, pending, s, func() {
		close(captured)
		<-updated
	}); err != nil {
		t.Fatal(err)
	}
	got, err := LoadSnapshotFile(pending)
	if err != nil || got.TotalTokens != 3 || got.TotalRequests != 3 || snapshotDetailCount(got) != 0 {
		t.Fatalf("captured pending requests/tokens=%d/%d, details=%d err=%v", got.TotalRequests, got.TotalTokens, snapshotDetailCount(got), err)
	}
	if err = PersistPendingRequestStatistics(path, s); err != nil {
		t.Fatal(err)
	}
	next, err := LoadSnapshotFile(pending)
	if err != nil || next.TotalTokens != 5 || next.TotalRequests != 5 || snapshotDetailCount(next) != 1 {
		t.Fatalf("updated pending requests/tokens=%d/%d, details=%d err=%v", next.TotalRequests, next.TotalTokens, snapshotDetailCount(next), err)
	}
}

func TestPendingStatisticsCaptureRejectsReusedIDs(t *testing.T) {
	for _, op := range []string{"restore", "clear"} {
		t.Run(op, func(t *testing.T) {
			s := NewRequestStatistics()
			path := filepath.Join(t.TempDir(), StatisticsFileName)
			pending := PendingStatisticsFilePath(path)
			at := time.Now().UTC().Add(-time.Hour)
			addCheckpointRow(s, at, "before")
			if err := PersistPendingRequestStatistics(path, s); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(pending)
			if err != nil {
				t.Fatal(err)
			}
			err = savePendingStatistics(path, pending, s, func() {
				if op == "clear" {
					s.Clear()
				} else {
					prepared := NewRequestStatistics()
					addCheckpointRow(prepared, at, "restored")
					if _, applied := s.ApplyPreparedRestore(prepared, s.HistoryGeneration()); !applied {
						t.Fatal("restore not applied")
					}
				}
				addCheckpointRow(s, at, "after")
			})
			if err == nil || s.spooling != nil {
				t.Fatalf("capture survived %s: %v", op, err)
			}
			after, err := os.ReadFile(pending)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatalf("previous file changed: %v", err)
			}
		})
	}
}

func TestPendingStatisticsAlreadyConsumedByLiveStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	a := NewRequestStatistics()
	at := time.Now().UTC().Add(-time.Hour)
	addCheckpointRow(a, at, "first")
	if err := PersistPendingRequestStatistics(path, a); err != nil {
		t.Fatal(err)
	}
	_, live, _, err := PrepareRequestStatistics(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	addCheckpointRow(live, at, "second")
	if err = PersistPendingRequestStatistics(path, live); err != nil {
		t.Fatal(err)
	}
	snapshot, err := LoadSnapshotFile(PendingStatisticsFilePath(path))
	if err != nil || snapshot.TotalTokens != 2 {
		t.Fatalf("pending tokens=%d err=%v", snapshot.TotalTokens, err)
	}
}

func TestPendingStatisticsClearReplacesOnlyOwner(t *testing.T) {
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	a, b := NewRequestStatistics(), NewRequestStatistics()
	at := time.Now().UTC().Add(-time.Hour)
	addCheckpointRow(a, at, "A")
	addCheckpointRow(b, at, "B")
	for _, s := range []*RequestStatistics{a, b} {
		if err := PersistPendingRequestStatistics(path, s); err != nil {
			t.Fatal(err)
		}
	}
	a.Clear()
	addCheckpointRow(a, at, "new A")
	if err := PersistPendingRequestStatistics(path, a); err != nil {
		t.Fatal(err)
	}
	snapshot, err := LoadSnapshotFile(PendingStatisticsFilePath(path))
	if err != nil {
		t.Fatal(err)
	}
	details := snapshot.APIs["api"].Models["m"].Details
	if snapshot.TotalRequests != 2 || len(details) != 2 || details[0].RequestID != "B" || details[1].RequestID != "new A" {
		t.Fatalf("lost foreign writer or revived cleared usage: %+v", details)
	}
}
