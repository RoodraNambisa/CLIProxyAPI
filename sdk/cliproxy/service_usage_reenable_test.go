package cliproxy

import (
	"bytes"
	"os"
	"strings"
	"testing"

	internalusage "github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func TestUsagePersistenceReenable(t *testing.T) {
	for _, mode := range []string{"manual", "manual-pending", "manual-replaced", "unloaded", "unchanged", "replaced", "pending"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("WRITABLE_PATH", t.TempDir())
			s := &Service{
				cfg:          &config.Config{UsageStatisticsEnabled: true, UsageStatisticsPersistIntervalSeconds: 3600},
				usageRuntime: internalusage.NewRuntime(internalusage.NewRequestStatistics()),
			}
			path := s.usageStatisticsFilePath()
			t.Cleanup(s.usageWriter.stop)
			t.Cleanup(func() { s.usageRestore.stop() })
			toggle := func(enabled bool) {
				t.Helper()
				next := *s.currentConfig()
				next.UsageStatisticsPersistenceEnabled = new(enabled)
				if _, err := s.ApplyRuntimeConfig(t.Context(), &next); err != nil {
					t.Fatal(err)
				}
				if done := s.usageRestore.done; enabled && done != nil {
					<-done
				}
			}
			record := func(stats *internalusage.RequestStatistics, tokens int64) {
				stats.Record(t.Context(), coreusage.Record{APIKey: "synthetic", Model: "model", Detail: coreusage.Detail{TotalTokens: tokens}})
			}
			history := internalusage.NewRequestStatistics()
			record(history, 10)
			if mode == "unchanged" || mode == "replaced" || mode == "pending" {
				if err := internalusage.SaveSnapshotFile(path, history.Snapshot()); err != nil {
					t.Fatal(err)
				}
				toggle(true)
				toggle(false)
			}
			record(s.usageStatisticsStore(), 20)
			file := path
			if strings.HasPrefix(mode, "manual") {
				// The manual operation owns the new file even though collection
				// has not yet enabled automatic persistence.
				r, err := internalusage.PruneAndPersistRequestStatistics(path, s.usageStatisticsStore(), internalusage.PersistencePolicy{DetailRetentionDays: 1})
				if err != nil || !r.Saved {
					t.Fatalf("manual checkpoint: %+v, %v", r, err)
				}
			}
			conflict := strings.HasSuffix(mode, "pending") || strings.HasSuffix(mode, "replaced")
			if mode == "unloaded" || conflict {
				if strings.HasSuffix(mode, "pending") {
					file = internalusage.PendingStatisticsFilePath(path)
				}
				if mode != "unloaded" {
					record(history, 40)
				}
				if err := internalusage.SaveSnapshotFile(file, history.Snapshot()); err != nil {
					t.Fatal(err)
				}
			}
			before, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			record(s.usageStatisticsStore(), 5)
			if conflict {
				next := *s.currentConfig()
				next.UsageStatisticsPersistenceEnabled = new(true)
				result, err := s.ApplyRuntimeConfig(t.Context(), &next)
				if err == nil || !strings.Contains(err.Error(), "usage history changed") || result.Applied || s.usagePersistenceSettings().enabled {
					t.Fatalf("accepted conflicting history: %+v, %v", result, err)
				}
				if err := s.shutdownUsage(s.usageRuntime.Drain); err != nil {
					t.Fatal(err)
				}
				after, err := os.ReadFile(file)
				if err != nil || !bytes.Equal(after, before) {
					t.Fatalf("shutdown overwrote history: %v", err)
				}
				return
			}
			toggle(true)
			if err = s.persistUsageStatistics("periodic"); err != nil {
				t.Fatal(err)
			}
			state := s.usageRestoreRuntimeSnapshot()
			want := int64(25)
			if mode == "unloaded" || mode == "unchanged" {
				want += 10
			}
			got, err := internalusage.LoadSnapshotFile(path)
			if err != nil || !state.Applied || state.NeedsSidecar || got.TotalTokens != want || s.usageStatisticsStore().Meta().TotalTokens != want {
				t.Fatalf("tokens=%d want=%d restore=%+v err=%v", got.TotalTokens, want, state, err)
			}
		})
	}
}
