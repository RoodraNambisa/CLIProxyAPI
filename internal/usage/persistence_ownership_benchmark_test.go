package usage

import (
	"path/filepath"
	"testing"
	"time"
)

// Compare independent saves with the periodic unchanged check. Each parallel
// worker owns a separate statistics store and a separate file.
func BenchmarkSnapshotStores(b *testing.B) {
	b.Run("NoChange", func(b *testing.B) {
		path := filepath.Join(b.TempDir(), StatisticsFileName)
		store := NewRequestStatistics()
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if saved, err := PersistRequestStatistics(path, store); err != nil || saved {
				b.Fatalf("unexpected write %v %v", saved, err)
			}
		}
	})
	b.Run("Rewrite", func(b *testing.B) {
		path := filepath.Join(b.TempDir(), StatisticsFileName)
		store := boundedRows(256, 1, 2, 3, 4)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, err := RewriteRequestStatisticsWithPolicy(path, store, PersistencePolicy{}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("IndependentRewrite", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			path := filepath.Join(b.TempDir(), StatisticsFileName)
			store := boundedRows(256, 1, 2, 3, 4)
			for pb.Next() {
				if _, err := RewriteRequestStatisticsWithPolicy(path, store, PersistencePolicy{}); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
	b.Run("IndependentWait2ms", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			path := filepath.Join(b.TempDir(), StatisticsFileName)
			store := NewRequestStatistics()
			save := func(string, StatisticsSnapshot) error { time.Sleep(2 * time.Millisecond); return nil }
			for pb.Next() {
				if _, err := clearAndPersistRequestStatisticsWithSave(path, store, save); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
}
