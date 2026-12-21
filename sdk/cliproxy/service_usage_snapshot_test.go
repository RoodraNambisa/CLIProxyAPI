package cliproxy

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"

	internalusage "github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func TestUsageSnapshotImportDuringRestore(t *testing.T) {
	t.Setenv("WRITABLE_PATH", t.TempDir())
	s := &Service{
		cfg:          &config.Config{UsageStatisticsEnabled: true, UsageStatisticsPersistenceEnabled: new(true)},
		usageRuntime: internalusage.NewRuntime(internalusage.NewRequestStatistics()),
	}
	path := s.usageStatisticsFilePath()
	record := func(key string, tokens int64) internalusage.StatisticsSnapshot {
		stats := internalusage.NewRequestStatistics()
		stats.Record(t.Context(), coreusage.Record{APIKey: key, Model: "model", Detail: coreusage.Detail{TotalTokens: tokens}})
		return stats.Snapshot()
	}
	if err := internalusage.SaveSnapshotFile(path, record("old", 10)); err != nil {
		t.Fatal(err)
	}
	incoming := record("import", 20)
	s.startUsageRestore()
	if result, err := s.usageStatisticsStore().ImportSnapshot(incoming); err != nil || result.Added != 1 {
		t.Fatalf("import: %+v err=%v", result, err)
	}
	<-s.usageRestore.done
	state := s.usageRestoreRuntimeSnapshot()
	if err := s.shutdownUsage(s.usageRuntime.Drain); err != nil {
		t.Fatal(err)
	}
	// Both orders must recover the same total. An import that invalidates
	// a prepared restore needs a sidecar until the next successful restore.
	loaded, restored, _, err := internalusage.PrepareRequestStatistics(t.Context(), path)
	if err != nil || !loaded {
		t.Fatalf("reopen snapshot: loaded=%v err=%v", loaded, err)
	}
	if got := restored.Meta().TotalTokens; got != 30 {
		t.Fatalf("recovered %d tokens, want 30 (applied=%v code=%s)", got, state.Applied, state.SafeErrorCode)
	}
}

func TestUsageSnapshotChangedDuringResume(t *testing.T) {
	for _, mode := range []string{"main", "pending"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("WRITABLE_PATH", t.TempDir())
			s := &Service{
				cfg:          &config.Config{UsageStatisticsEnabled: true, UsageStatisticsPersistenceEnabled: new(true), UsageStatisticsPersistIntervalSeconds: 3600},
				usageRuntime: internalusage.NewRuntime(internalusage.NewRequestStatistics()),
			}
			t.Cleanup(s.usageWriter.stop)
			t.Cleanup(func() { s.usageRestore.stop() })
			path := s.usageStatisticsFilePath()
			history := internalusage.NewRequestStatistics()
			history.Record(t.Context(), coreusage.Record{APIKey: "synthetic", Model: "model", Detail: coreusage.Detail{TotalTokens: 10}})
			if err := internalusage.SaveSnapshotFile(path, history.Snapshot()); err != nil {
				t.Fatal(err)
			}
			s.startUsageRestore()
			<-s.usageRestore.done
			if !s.usageRestoreRuntimeSnapshot().Applied || s.usageStatisticsStore().Meta().TotalTokens != 10 {
				t.Fatal("initial restore did not apply")
			}
			next := *s.currentConfig()
			next.UsageStatisticsPersistenceEnabled = new(false)
			if _, err := s.ApplyRuntimeConfig(t.Context(), &next); err != nil {
				t.Fatal(err)
			}
			s.usageStatisticsStore().Record(t.Context(), coreusage.Record{APIKey: "live", Model: "model", Detail: coreusage.Detail{TotalTokens: 20}})
			// Simulate a new file after resume validation but before publication.
			file := path
			if mode == "pending" {
				file = internalusage.PendingStatisticsFilePath(path)
			}
			var before []byte
			s.watcher = &WatcherWrapper{refreshConfiguredAuths: func(context.Context) error {
				if err := internalusage.SaveSnapshotFile(file, internalusage.StatisticsSnapshot{TotalRequests: 91}); err != nil {
					return err
				}
				var err error
				before, err = os.ReadFile(file)
				return err
			}}
			next.UsageStatisticsPersistenceEnabled = new(true)
			next.CodexKey = []config.CodexKey{{APIKey: "synthetic"}}
			result, err := s.ApplyRuntimeConfig(t.Context(), &next)
			if err != nil || !result.Applied || len(before) == 0 {
				t.Fatalf("watcher did not install history: %v", err)
			}
			if err := s.persistUsageStatistics("periodic"); !errors.Is(err, internalusage.ErrUsageHistoryChanged) {
				t.Errorf("periodic checkpoint error = %v", err)
			}
			if err := s.shutdownUsage(s.usageRuntime.Drain); !errors.Is(err, internalusage.ErrUsageHistoryChanged) {
				t.Errorf("shutdown error = %v", err)
			}
			got, err := os.ReadFile(file)
			if err != nil || !bytes.Equal(got, before) || !s.usageStatisticsStore().HasPendingPersistence() {
				t.Fatalf("unapplied %s changed or live data marked persisted: %v", mode, err)
			}
		})
	}
}
