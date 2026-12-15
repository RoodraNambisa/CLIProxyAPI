package usage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestUsagePruneRechecksHistoryBeforeInstall(t *testing.T) {
	for _, mode := range []string{"restore", "new-pending", "replaced"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), StatisticsFileName)
			if err := SaveSnapshotFile(path, StatisticsSnapshot{TotalRequests: 8}); err != nil {
				t.Fatal(err)
			}
			before, err := InspectStatisticsStorage(path)
			if err != nil {
				t.Fatal(err)
			}
			stats := NewRequestStatistics()
			addCheckpointRow(stats, time.Now().AddDate(0, 0, -3), "live")
			switch mode {
			case "restore":
				_, finish := stats.BeginRestore()
				defer finish()
			case "new-pending":
				err = SaveSnapshotFile(PendingStatisticsFilePath(path), StatisticsSnapshot{TotalRequests: 7})
			case "replaced":
				err = SaveSnapshotFile(path, StatisticsSnapshot{TotalRequests: 9})
			}
			if err != nil {
				t.Fatal(err)
			}
			wanted, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			result, err := PruneAndPersistRequestStatistics(path, stats, PersistencePolicy{DetailRetentionDays: 1, ExpectedStorage: &before})
			if !errors.Is(err, ErrUsageHistoryChanged) || result.Saved || result.Pruned != 0 || stats.DetailCount() != 1 {
				t.Fatalf("conflicting cleanup: %+v %v", result, err)
			}
			if got, err := os.ReadFile(path); err != nil || string(got) != string(wanted) {
				t.Fatalf("changed main file: %v", err)
			}
			if mode == "new-pending" {
				if _, err := os.Stat(PendingStatisticsFilePath(path)); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
