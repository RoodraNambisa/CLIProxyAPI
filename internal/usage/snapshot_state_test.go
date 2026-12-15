package usage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSnapshotWritePreservesReplacedPendingOnRemoveFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	pending := PendingStatisticsFilePath(path)
	if err := SaveSnapshotFile(pending, StatisticsSnapshot{TotalRequests: 1}); err != nil {
		t.Fatal(err)
	}
	// Another writer publishes a new sidecar before the fallback runs.
	err := removeOrClearPendingStatisticsFileWith(path, func(file string) error {
		if err := SaveSnapshotFile(file, StatisticsSnapshot{TotalRequests: 7}); err != nil {
			t.Fatal(err)
		}
		return os.ErrPermission
	}, SaveSnapshotFile)
	got, errLoad := LoadSnapshotFile(pending)
	if !errors.Is(err, ErrUsageHistoryChanged) || errLoad != nil || got.TotalRequests != 7 {
		t.Fatalf("replacement pending requests=%d, cleanup error=%v load error=%v", got.TotalRequests, err, errLoad)
	}
}

func TestSnapshotWriteRejectsChangedHistory(t *testing.T) {
	for _, write := range []struct {
		name string
		save func(string, *RequestStatistics, PersistencePolicy) (PersistenceResult, error)
	}{
		{"automatic", PersistRequestStatisticsWithPolicy},
		{"migration", RewriteRequestStatisticsWithPolicy},
	} {
		t.Run(write.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), StatisticsFileName)
			stats := NewRequestStatistics()
			addCheckpointRow(stats, time.Now(), "live")
			source, err := InspectStatisticsStorage(path)
			if err != nil {
				t.Fatal(err)
			}
			pending := PendingStatisticsFilePath(path)
			if err := SaveSnapshotFile(pending, StatisticsSnapshot{TotalRequests: 7}); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(pending)
			if err != nil {
				t.Fatal(err)
			}
			result, err := write.save(path, stats, PersistencePolicy{ExpectedStorage: &source})
			if !errors.Is(err, ErrUsageHistoryChanged) || result.Saved || !stats.HasPendingPersistence() {
				t.Errorf("unexpected checkpoint: %+v err=%v", result, err)
			}
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Errorf("main file created over pending history: %v", err)
			}
			if after, err := os.ReadFile(pending); err != nil || !bytes.Equal(after, before) {
				t.Fatalf("pending changed: %v", err)
			}
		})
	}
}
