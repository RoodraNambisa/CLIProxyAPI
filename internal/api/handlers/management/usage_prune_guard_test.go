package management

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsagePruneProtectsUnloadedSnapshots(t *testing.T) {
	for _, tc := range []struct {
		name    string
		file    func(string) string
		restore usage.RestoreRuntimeSnapshot
	}{
		{"disabled", nil, usage.RestoreRuntimeSnapshot{Status: "disabled"}},
		{"failed", nil, usage.RestoreRuntimeSnapshot{Status: "failed", NeedsSidecar: true}},
		{"pending", usage.PendingStatisticsFilePath, usage.RestoreRuntimeSnapshot{Status: "idle", Enabled: true}},
		{"legacy", usage.LegacyStatisticsFilePath, usage.RestoreRuntimeSnapshot{}},
		{"main after restore", nil, usage.RestoreRuntimeSnapshot{Status: "completed", Enabled: true, Applied: true}},
		{"pending after restore", usage.PendingStatisticsFilePath, usage.RestoreRuntimeSnapshot{Status: "completed", Enabled: true, Applied: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			t.Setenv("WRITABLE_PATH", root)
			h := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: root, UsageStatisticsEnabled: true}, nil)
			defer h.Shutdown(context.Background())
			stats := usage.NewRequestStatistics()
			stats.Record(t.Context(), coreusage.Record{APIKey: "live", Model: "model"})
			h.SetUsageStatistics(stats)
			h.SetUsageRestoreStatusProvider(func() usage.RestoreRuntimeSnapshot { return tc.restore })
			path := h.usageHistory(h.currentConfig()).path
			file := path
			if tc.file != nil {
				file = tc.file(path)
			}
			if err := usage.SaveSnapshotFile(file, usage.StatisticsSnapshot{TotalRequests: 23}); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			ctx, response := newStorageHistoryContext(http.MethodPost, "/usage/prune", []byte(`{"older_than_days":2}`))
			h.PruneUsageHistory(ctx)
			checkTaskRequestError(t, response, http.StatusConflict, "usage_history_not_loaded", "")
			if bytes.Contains(response.Body.Bytes(), []byte(root)) {
				t.Fatal("exposed snapshot path")
			}
			// Repeat the check at execution time for queued work.
			outcome := h.usageHistory(h.currentConfig()).prune(t.Context(), usagePrunePolicy{OlderThanDays: 2})
			if outcome.SafeErrorCode != "usage_history_not_loaded" || outcome.Saved {
				t.Fatalf("prune outcome = %+v", outcome)
			}
			after, err := os.ReadFile(file)
			if err != nil || !bytes.Equal(before, after) || stats.DetailCount() != 1 || !stats.HasPendingPersistence() {
				t.Fatalf("unloaded snapshot or live store changed: %v", err)
			}
			if path != file {
				if _, err = os.Stat(path); !os.IsNotExist(err) {
					t.Fatalf("created a main file over unloaded history: %v", err)
				}
			}
		})
	}
}

func TestUsagePrunePinsTheStoreAndDirectoryBeforeAnyCallbacks(t *testing.T) {
	left, right := usage.NewServiceRuntime(t.TempDir()), usage.NewServiceRuntime(t.TempDir())
	defer left.Drain(t.Context())
	defer right.Drain(t.Context())
	h := &Handler{}
	h.SetUsageRuntime(left)
	left.Statistics().Record(t.Context(), coreusage.Record{APIKey: "example", Model: "demo", Detail: coreusage.Detail{TotalTokens: 7}})
	right.Statistics().Record(t.Context(), coreusage.Record{APIKey: "example", Model: "demo", Detail: coreusage.Detail{TotalTokens: 23}})
	h.SetUsageRestoreStatusProvider(func() usage.RestoreRuntimeSnapshot {
		h.SetUsageRuntime(right)
		h.SetUsageRestoreStatusProvider(func() usage.RestoreRuntimeSnapshot { return usage.RestoreRuntimeSnapshot{Active: true} })
		return usage.RestoreRuntimeSnapshot{Status: "disabled"}
	})
	result := h.usageHistory(h.currentConfig()).prune(t.Context(), usagePrunePolicy{OlderThanDays: 1})
	if !result.Saved || result.SafeErrorCode != "" {
		t.Fatalf("original operation followed a replacement: %+v", result)
	}
	if got, err := usage.LoadSnapshotFile(left.FilePath(nil)); err != nil || got.TotalTokens != 7 {
		t.Fatalf("original snapshot missing or wrong: %v", err)
	}
	if _, err := os.Stat(right.FilePath(nil)); !os.IsNotExist(err) {
		t.Fatalf("replacement history changed: %v", err)
	}
}

func TestUsagePruneAllowsExplicitSaveOfFreshStore(t *testing.T) {
	root := t.TempDir()
	t.Setenv("WRITABLE_PATH", root)
	h := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: root, UsageStatisticsPersistenceEnabled: new(false)}, nil)
	defer h.Shutdown(context.Background())
	h.SetUsageRestoreStatusProvider(func() usage.RestoreRuntimeSnapshot { return usage.RestoreRuntimeSnapshot{Status: "disabled"} })
	stats := usage.NewRequestStatistics()
	h.SetUsageStatistics(stats)
	path := h.usageHistory(h.currentConfig()).path
	for i := 1; i <= 2; i++ {
		stats.Record(t.Context(), coreusage.Record{APIKey: "live", Model: "model"})
		r := h.usageHistory(h.currentConfig()).prune(t.Context(), usagePrunePolicy{OlderThanDays: 1})
		if !r.Saved || r.SafeErrorCode != "" || r.TotalRequestsAfter != int64(i) {
			t.Fatalf("explicit save %d: %+v", i, r)
		}
	}
	if err := usage.SaveSnapshotFile(path, usage.StatisticsSnapshot{TotalRequests: 15}); err != nil {
		t.Fatal(err)
	}
	if r := h.usageHistory(h.currentConfig()).prune(t.Context(), usagePrunePolicy{OlderThanDays: 1}); r.SafeErrorCode != "usage_history_not_loaded" {
		t.Fatalf("accepted a replaced checkpoint: %+v", r)
	}
}

func TestUsagePruneAcceptsRestoredPendingOnlyOnce(t *testing.T) {
	root := t.TempDir()
	t.Setenv("WRITABLE_PATH", root)
	h := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: root}, nil)
	defer h.Shutdown(context.Background())
	path := h.usageHistory(h.currentConfig()).path
	pending := usage.PendingStatisticsFilePath(path)
	stats := usage.NewRequestStatistics()
	stats.Record(t.Context(), coreusage.Record{APIKey: "synthetic", Model: "model", Detail: coreusage.Detail{TotalTokens: 9}})
	if err := usage.SaveSnapshotFile(pending, stats.Snapshot()); err != nil {
		t.Fatal(err)
	}
	source, err := usage.InspectStatisticsStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	loaded, live, _, err := usage.PrepareRequestStatistics(t.Context(), path)
	if err != nil || !loaded {
		t.Fatalf("pending restore: %v", err)
	}
	h.SetUsageStatistics(live)
	restore := usage.RestoreRuntimeSnapshot{Enabled: true, Status: "completed", Applied: true, Source: source}
	h.SetUsageRestoreStatusProvider(func() usage.RestoreRuntimeSnapshot { return restore })
	data, err := json.Marshal(restore)
	if err != nil || bytes.Contains(data, []byte("size_bytes")) || bytes.Contains(data, []byte(root)) {
		t.Fatal("restore response exposed internal storage metadata")
	}
	policy := usagePrunePolicy{OlderThanDays: 1}
	if r := h.usageHistory(h.currentConfig()).prune(t.Context(), policy); !r.Saved || r.SafeErrorCode != "" || live.Meta().TotalTokens != 9 {
		t.Fatalf("restored pending file blocked: %+v", r)
	}
	if _, err := os.Stat(pending); !os.IsNotExist(err) {
		t.Fatalf("checkpoint left pending history: %v", err)
	}
	if err := usage.SaveSnapshotFile(pending, stats.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if r := h.usageHistory(h.currentConfig()).prune(t.Context(), policy); r.SafeErrorCode != "usage_history_not_loaded" || r.Saved {
		t.Fatalf("accepted a new pending file: %+v", r)
	}
}
