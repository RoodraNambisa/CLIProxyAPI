package usage

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestSnapshotPersistenceHasIndependentOwners(t *testing.T) {
	stats := NewRequestStatistics()
	dir := t.TempDir()
	path := filepath.Join(dir, StatisticsFileName)
	release := make(chan struct{})
	started := make(chan struct{})
	var wg sync.WaitGroup
	t.Cleanup(func() { close(release); wg.Wait() })
	wg.Go(func() {
		_, err := clearAndPersistRequestStatisticsWithSave(path, stats, func(string, StatisticsSnapshot) error {
			close(started)
			<-release
			return nil
		})
		if err != nil {
			t.Errorf("first snapshot: %v", err)
		}
	})
	<-started
	other := NewRequestStatistics()
	saved := make(chan error, 1)
	secondPath := filepath.Join(t.TempDir(), StatisticsFileName)
	wg.Go(func() { _, err := ClearAndPersistRequestStatisticsMeta(secondPath, other); saved <- err })
	select {
	case err := <-saved:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("an independent service's checkpoint was blocked by another store")
	}
}

func TestSnapshotPersistenceOrdersSharedFilesAndStores(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, StatisticsFileName)
	alias := filepath.Join(t.TempDir(), "link")
	cases := map[string]string{"same_file": path, "same_store": filepath.Join(t.TempDir(), StatisticsFileName), "pending_path": PendingStatisticsFilePath(path), "legacy_path": LegacyStatisticsFilePath(path)}
	if os.Symlink(dir, alias) == nil {
		cases["symlink"] = filepath.Join(alias, StatisticsFileName)
	}
	for name, other := range cases {
		t.Run(name, func(t *testing.T) {
			a, b := NewRequestStatistics(), NewRequestStatistics()
			if name == "same_store" {
				b = a
			}
			release := make(chan struct{})
			locked := make(chan struct{})
			begun := make(chan struct{})
			entered := make(chan struct{})
			var wg sync.WaitGroup
			t.Cleanup(func() { close(release); wg.Wait() })
			save := func(string, StatisticsSnapshot) error { return nil }
			wg.Go(func() {
				_, err := clearAndPersistRequestStatisticsWithHooks(path, a, save, nil, func() { close(locked); <-release })
				if err != nil {
					t.Error(err)
				}
			})
			<-locked
			wg.Go(func() {
				_, err := clearAndPersistRequestStatisticsWithHooks(other, b, save, func() { close(begun) }, func() { close(entered) })
				if err != nil {
					t.Error(err)
				}
			})
			<-begun
			select {
			case <-entered:
				t.Fatal("shared resources were used concurrently")
			case <-time.After(30 * time.Millisecond):
			}
		})
	}
}

func TestPendingOwnersCanCheckpointAndRestoreIndependently(t *testing.T) {
	var wg sync.WaitGroup
	for range 8 {
		path := filepath.Join(t.TempDir(), StatisticsFileName)
		wg.Go(func() {
			stats := boundedRows(1, 1, 2, 3)
			for range 3 {
				if err := PersistPendingRequestStatistics(path, stats); err != nil {
					t.Error(err)
					return
				}
			}
			_, pending, _, err := PrepareRequestStatistics(t.Context(), path)
			if err != nil {
				t.Error(err)
				return
			}
			if pending == nil || pending.Snapshot().TotalRequests != stats.Snapshot().TotalRequests {
				t.Error("same writer counted more than once")
			}
		})
	}
	wg.Wait()
}

func TestUnchangedCheckpointNeverWaitsForDisk(t *testing.T) {
	path := filepath.Join(t.TempDir(), StatisticsFileName)
	held := lockSnapshotFiles(path)
	defer held()
	done := make(chan error, 1)
	store := NewRequestStatistics()
	go func() {
		saved, err := PersistRequestStatistics(path, store)
		if saved {
			t.Error("empty checkpoint wrote to disk")
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(2 * time.Second):
		t.Error("an unchanged store waited for a file lock")
	}
}
