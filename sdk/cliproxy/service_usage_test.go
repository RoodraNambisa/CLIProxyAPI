package cliproxy

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	internalusage "github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func TestServiceReconcileUsageStatistics_PreservesDisabledRuntimeOnlyAuthRecords(t *testing.T) {
	stats := internalusage.NewRequestStatistics()
	service := &Service{
		cfg:          &config.Config{UsageStatisticsEnabled: true},
		coreManager:  coreauth.NewManager(nil, nil, nil),
		usageRuntime: internalusage.NewRuntime(stats),
	}

	auth := &coreauth.Auth{
		ID:         "runtime-only-disabled-auth",
		Provider:   "claude",
		Disabled:   true,
		Status:     coreauth.StatusDisabled,
		Attributes: map[string]string{"runtime_only": "true"},
	}
	if _, errRegister := service.coreManager.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	stats.Record(context.Background(), coreusage.Record{
		APIKey:      "test-key",
		Model:       "gpt-5.4",
		RequestedAt: time.Date(2026, time.March, 20, 12, 0, 0, 0, time.UTC),
		Detail: coreusage.Detail{
			TotalTokens: 10,
		},
		AuthIndex: auth.EnsureIndex(),
	})

	if removed := service.reconcileUsageStatistics("test"); removed != 0 {
		t.Fatalf("reconcileUsageStatistics() removed = %d, want 0", removed)
	}

	snapshot := stats.Snapshot()
	if snapshot.TotalRequests != 1 {
		t.Fatalf("total_requests = %d, want 1", snapshot.TotalRequests)
	}
	details := snapshot.APIs["test-key"].Models["gpt-5.4"].Details
	if len(details) != 1 || details[0].AuthIndex != auth.EnsureIndex() {
		t.Fatalf("remaining details = %+v, want runtime-only auth record preserved", details)
	}
}

func TestServiceReconcileUsageStatistics_PreservesFileBackedAuthDuringMissingMirrorWindow(t *testing.T) {
	stats := internalusage.NewRequestStatistics()
	service := &Service{
		cfg:          &config.Config{UsageStatisticsEnabled: true},
		coreManager:  coreauth.NewManager(nil, nil, nil),
		usageRuntime: internalusage.NewRuntime(stats),
	}

	auth := &coreauth.Auth{
		ID:       "file-backed-auth",
		Provider: "claude",
		Attributes: map[string]string{
			"path": filepath.Join(t.TempDir(), "auth.json"),
		},
	}
	if _, errRegister := service.coreManager.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	stats.Record(context.Background(), coreusage.Record{
		APIKey:      "test-key",
		Model:       "gpt-5.4",
		RequestedAt: time.Date(2026, time.March, 20, 12, 0, 0, 0, time.UTC),
		Detail: coreusage.Detail{
			TotalTokens: 10,
		},
		AuthIndex: auth.EnsureIndex(),
	})

	if removed := service.reconcileUsageStatistics("test"); removed != 0 {
		t.Fatalf("reconcileUsageStatistics() removed = %d, want 0", removed)
	}

	snapshot := stats.Snapshot()
	if snapshot.TotalRequests != 1 {
		t.Fatalf("total_requests = %d, want 1", snapshot.TotalRequests)
	}
	details := snapshot.APIs["test-key"].Models["gpt-5.4"].Details
	if len(details) != 1 || details[0].AuthIndex != auth.EnsureIndex() {
		t.Fatalf("remaining details = %+v, want file-backed auth record preserved while auth is still registered", details)
	}
}

func TestServiceHandleAuthUpdateDelete_RemovesRuntimeAuthAndUsage(t *testing.T) {
	stats := internalusage.NewRequestStatistics()
	authDir := t.TempDir()
	service := &Service{
		cfg:          &config.Config{UsageStatisticsEnabled: true, AuthDir: authDir},
		coreManager:  coreauth.NewManager(nil, nil, nil),
		usageRuntime: internalusage.NewRuntime(stats),
	}

	auth := &coreauth.Auth{
		ID:       "deleted-auth",
		Provider: "claude",
		FileName: filepath.Join(authDir, "deleted-auth.json"),
		Metadata: map[string]any{"type": "claude"},
	}
	if _, errRegister := service.coreManager.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	stats.Record(context.Background(), coreusage.Record{
		APIKey:      "test-key",
		Model:       "gpt-5.4",
		RequestedAt: time.Date(2026, time.March, 20, 12, 0, 0, 0, time.UTC),
		Detail: coreusage.Detail{
			TotalTokens: 10,
		},
		AuthIndex: auth.EnsureIndex(),
	})

	service.handleAuthUpdate(coreauth.WithSkipPersist(context.Background()), watcher.AuthUpdate{
		Action: watcher.AuthUpdateActionDelete,
		ID:     auth.ID,
	})

	if _, ok := service.coreManager.GetByID(auth.ID); ok {
		t.Fatalf("expected auth %q to be removed from runtime state", auth.ID)
	}
	snapshot := stats.Snapshot()
	if snapshot.TotalRequests != 0 {
		t.Fatalf("total_requests = %d, want 0 after deleting auth", snapshot.TotalRequests)
	}
}

func TestServicePersistUsageStatistics_PersistenceDisabledDoesNotWriteFinalSnapshot(t *testing.T) {
	baseDir := t.TempDir()
	t.Setenv("WRITABLE_PATH", baseDir)

	stats := internalusage.NewRequestStatistics()
	service := &Service{
		cfg: &config.Config{
			UsageStatisticsEnabled:                false,
			UsageStatisticsPersistIntervalSeconds: 0,
		},
		usageRuntime: internalusage.NewRuntime(stats),
	}

	stats.Record(context.Background(), coreusage.Record{
		APIKey:      "disable-key",
		Model:       "gpt-5.4",
		RequestedAt: time.Date(2026, time.March, 21, 8, 0, 0, 0, time.UTC),
		Detail: coreusage.Detail{
			TotalTokens: 42,
		},
	})

	path := service.usageStatisticsFilePath()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("expected no pre-existing usage snapshot, stat err=%v", err)
	}

	service.persistUsageStatistics("disable")

	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("persistence-disabled write created snapshot, stat err=%v", err)
	}
}

func TestServicePersistUsageStatistics_ZeroIntervalWritesOnShutdown(t *testing.T) {
	baseDir := t.TempDir()
	t.Setenv("WRITABLE_PATH", baseDir)

	stats := internalusage.NewRequestStatistics()
	service := &Service{
		cfg: &config.Config{
			UsageStatisticsEnabled:            true,
			UsageStatisticsPersistenceEnabled: new(true),
		},
		usageRuntime: internalusage.NewRuntime(stats),
	}
	stats.Record(context.Background(), coreusage.Record{
		APIKey:      "shutdown-key",
		Model:       "gpt-5.4",
		RequestedAt: time.Date(2026, time.March, 21, 8, 0, 0, 0, time.UTC),
		Detail:      coreusage.Detail{TotalTokens: 42},
	})

	service.persistUsageStatistics("periodic")
	if _, err := os.Stat(service.usageStatisticsFilePath()); !os.IsNotExist(err) {
		t.Fatalf("zero interval periodic write created snapshot, stat err=%v", err)
	}
	service.persistUsageStatistics("shutdown")
	snapshot, errLoad := internalusage.LoadSnapshotFile(service.usageStatisticsFilePath())
	if errLoad != nil {
		t.Fatalf("LoadSnapshotFile() error = %v", errLoad)
	}
	if snapshot.TotalRequests != 1 || snapshot.TotalTokens != 42 {
		t.Fatalf("shutdown snapshot = %+v", snapshot)
	}
}

func TestServicePersistUsageStatistics_DisabledTickWithoutSnapshotDoesNotCreateFile(t *testing.T) {
	baseDir := t.TempDir()
	t.Setenv("WRITABLE_PATH", baseDir)

	stats := internalusage.NewRequestStatistics()
	service := &Service{
		cfg: &config.Config{
			UsageStatisticsEnabled:                false,
			UsageStatisticsPersistIntervalSeconds: 0,
		},
		usageRuntime: internalusage.NewRuntime(stats),
	}

	stats.Record(context.Background(), coreusage.Record{
		APIKey:      "tick-key",
		Model:       "gpt-5.4",
		RequestedAt: time.Date(2026, time.March, 21, 9, 0, 0, 0, time.UTC),
		Detail: coreusage.Detail{
			TotalTokens: 21,
		},
	})

	path := service.usageStatisticsFilePath()
	service.persistUsageStatistics("tick")

	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("expected disabled periodic persistence not to create snapshot file, stat err=%v", err)
	}
}

func TestServicePersistUsageStatistics_DisabledAutoPathsDoNotRewriteExistingSnapshot(t *testing.T) {
	baseDir := t.TempDir()
	t.Setenv("WRITABLE_PATH", baseDir)

	stats := internalusage.NewRequestStatistics()
	persistenceEnabled := true
	service := &Service{
		cfg: &config.Config{
			UsageStatisticsEnabled:                true,
			UsageStatisticsPersistenceEnabled:     &persistenceEnabled,
			UsageStatisticsPersistIntervalSeconds: 0,
		},
		usageRuntime: internalusage.NewRuntime(stats),
	}

	path := service.usageStatisticsFilePath()
	existingSnapshot := internalusage.StatisticsSnapshot{
		TotalRequests: 7,
		TotalTokens:   70,
	}
	if err := internalusage.SaveSnapshotFile(path, existingSnapshot); err != nil {
		t.Fatalf("SaveSnapshotFile() error = %v", err)
	}

	stats.Record(context.Background(), coreusage.Record{
		APIKey:      "startup-key",
		Model:       "gpt-5.4",
		RequestedAt: time.Date(2026, time.March, 21, 10, 0, 0, 0, time.UTC),
		Detail: coreusage.Detail{
			TotalTokens: 11,
		},
	})

	service.persistUsageStatistics("startup-reconcile")

	snapshot, err := internalusage.LoadSnapshotFile(path)
	if err != nil {
		t.Fatalf("LoadSnapshotFile() error = %v", err)
	}
	if snapshot.TotalRequests != existingSnapshot.TotalRequests {
		t.Fatalf("total_requests = %d, want existing snapshot %d", snapshot.TotalRequests, existingSnapshot.TotalRequests)
	}
	if snapshot.TotalTokens != existingSnapshot.TotalTokens {
		t.Fatalf("total_tokens = %d, want existing snapshot %d", snapshot.TotalTokens, existingSnapshot.TotalTokens)
	}
}

func TestServiceBackgroundUsageRestoreAppliesHistoryWithoutDroppingLiveRecords(t *testing.T) {
	baseDir := t.TempDir()
	t.Setenv("WRITABLE_PATH", baseDir)
	historical := internalusage.NewRequestStatistics()
	historical.Record(context.Background(), coreusage.Record{
		APIKey:      "history-key",
		Model:       "gpt-5.4",
		RequestedAt: time.Date(2026, time.August, 1, 1, 0, 0, 0, time.UTC),
		Detail:      coreusage.Detail{TotalTokens: 10},
	})
	persistenceEnabled := true
	service := &Service{
		cfg: &config.Config{
			UsageStatisticsEnabled:            true,
			UsageStatisticsPersistenceEnabled: &persistenceEnabled,
		},
		usageRuntime: internalusage.NewRuntime(internalusage.NewRequestStatistics()),
	}
	if errSave := internalusage.SaveSnapshotFile(service.usageStatisticsFilePath(), historical.Snapshot()); errSave != nil {
		t.Fatalf("SaveSnapshotFile() error = %v", errSave)
	}

	service.startUsageRestore()
	service.usageStatisticsStore().Record(context.Background(), coreusage.Record{
		APIKey:      "live-key",
		Model:       "gpt-5.4",
		RequestedAt: time.Date(2026, time.August, 17, 1, 0, 0, 0, time.UTC),
		Detail:      coreusage.Detail{TotalTokens: 20},
	})
	service.usageRestore.mu.Lock()
	done := service.usageRestore.done
	service.usageRestore.mu.Unlock()
	if done == nil {
		t.Fatal("background usage restore did not start")
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("background usage restore did not finish")
	}
	if meta := service.usageStatisticsStore().Meta(); meta.TotalRequests != 2 || meta.TotalTokens != 30 {
		t.Fatalf("restored usage meta = %+v", meta)
	}
}

func TestServicePersistenceDisabledIgnoresExistingUsageSnapshot(t *testing.T) {
	baseDir := t.TempDir()
	t.Setenv("WRITABLE_PATH", baseDir)
	persistenceEnabled := false
	service := &Service{
		cfg: &config.Config{
			UsageStatisticsEnabled:            true,
			UsageStatisticsPersistenceEnabled: &persistenceEnabled,
		},
		usageRuntime: internalusage.NewRuntime(internalusage.NewRequestStatistics()),
	}
	if errSave := internalusage.SaveSnapshotFile(service.usageStatisticsFilePath(), internalusage.StatisticsSnapshot{TotalRequests: 99}); errSave != nil {
		t.Fatalf("SaveSnapshotFile() error = %v", errSave)
	}
	service.startUsageRestore()
	service.usageRestore.mu.Lock()
	done := service.usageRestore.done
	service.usageRestore.mu.Unlock()
	if done != nil {
		t.Fatal("persistence-disabled service started snapshot restore")
	}
	if got := service.usageStatisticsStore().Meta().TotalRequests; got != 0 {
		t.Fatalf("ignored snapshot restored %d requests", got)
	}
}

func TestServiceUsageDefaultSkipsRestoreAndWrites(t *testing.T) {
	root := t.TempDir()
	t.Setenv("WRITABLE_PATH", root)
	path := filepath.Join(root, "config.yaml")
	if err := os.WriteFile(path, []byte("usage-statistics-enabled: true\nusage-statistics-persist-interval-seconds: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	s := &Service{cfg: cfg, usageRuntime: internalusage.NewRuntime(internalusage.NewRequestStatistics())}
	if settings := s.usagePersistenceSettings(); settings.enabled || settings.maxBytes != 512<<20 || settings.retentionDays != 0 || settings.interval != time.Second {
		t.Fatalf("unexpected snapshot settings: %+v", settings)
	}
	file := s.usageStatisticsFilePath()
	if err := internalusage.SaveSnapshotFile(file, internalusage.StatisticsSnapshot{TotalRequests: 99}); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	s.startUsageWorkers()
	t.Cleanup(s.usageWriter.stop)
	t.Cleanup(func() { s.usageRestore.stop() })
	if s.usageWriter.done != nil || s.usageRestore.done != nil || s.usageRestoreRuntimeSnapshot().Status != "disabled" {
		t.Fatal("omitted persistence flag started automatic snapshot workers")
	}
	s.usageStatisticsStore().Record(t.Context(), coreusage.Record{APIKey: "test", Model: "model", Detail: coreusage.Detail{TotalTokens: 12}})
	if err := s.persistUsageStatistics("periodic"); err != nil {
		t.Fatal(err)
	}
	if err := s.shutdownUsage(s.usageRuntime.Drain); err != nil {
		t.Fatal(err)
	}
	if got := s.usageStatisticsStore().Meta(); got.TotalRequests != 1 || got.TotalTokens != 12 {
		t.Fatalf("memory statistics = %+v", got)
	}
	after, err := os.ReadFile(file)
	if err != nil || string(before) != string(after) {
		t.Fatalf("existing snapshot changed: %v", err)
	}
	if _, err := os.Stat(internalusage.PendingStatisticsFilePath(file)); !os.IsNotExist(err) {
		t.Fatalf("unexpected pending snapshot: %v", err)
	}
}

func TestServiceUsageRestoreRunsOnceAcrossPersistenceToggle(t *testing.T) {
	baseDir := t.TempDir()
	t.Setenv("WRITABLE_PATH", baseDir)
	historical := internalusage.NewRequestStatistics()
	historical.Record(context.Background(), coreusage.Record{
		APIKey:      "history-key",
		Model:       "gpt-5.4",
		RequestedAt: time.Date(2026, time.August, 1, 1, 0, 0, 0, time.UTC),
		Detail:      coreusage.Detail{TotalTokens: 10},
	})
	persistenceEnabled := true
	service := &Service{
		cfg: &config.Config{
			UsageStatisticsEnabled:            true,
			UsageStatisticsPersistenceEnabled: &persistenceEnabled,
		},
		usageRuntime: internalusage.NewRuntime(internalusage.NewRequestStatistics()),
	}
	if errSave := internalusage.SaveSnapshotFile(service.usageStatisticsFilePath(), historical.Snapshot()); errSave != nil {
		t.Fatalf("SaveSnapshotFile() error = %v", errSave)
	}

	service.startUsageRestore()
	service.usageRestore.mu.Lock()
	firstDone := service.usageRestore.done
	service.usageRestore.mu.Unlock()
	select {
	case <-firstDone:
	case <-time.After(5 * time.Second):
		t.Fatal("initial restore did not finish")
	}
	if got := service.usageStatisticsStore().Meta().TotalRequests; got != 1 {
		t.Fatalf("initial restored requests = %d, want 1", got)
	}

	service.usageRestore.stop()
	service.startUsageRestore()
	service.usageRestore.mu.Lock()
	secondDone := service.usageRestore.done
	applied := service.usageRestore.applied
	service.usageRestore.mu.Unlock()
	if secondDone != nil {
		t.Fatal("completed snapshot restore restarted after persistence toggle")
	}
	if !applied {
		t.Fatal("completed snapshot restore lost applied state")
	}
	if got := service.usageStatisticsStore().Meta().TotalRequests; got != 1 {
		t.Fatalf("restored snapshot was duplicated, requests=%d", got)
	}
}

func TestServiceUsageMemoryLimitsWithoutPersistence(t *testing.T) {
	t.Setenv("WRITABLE_PATH", t.TempDir())
	persist := false
	stats := internalusage.NewRequestStatistics()
	service := &Service{
		cfg: &config.Config{
			UsageStatisticsEnabled:             true,
			UsageStatisticsPersistenceEnabled:  &persist,
			UsageStatisticsDetailRetentionDays: 1,
		},
		hooks: Hooks{OnBeforeStart: func(cfg *config.Config) {
			cfg.UsageStatisticsMemoryMaxDetails = 3
		}},
		usageRuntime: internalusage.NewRuntime(stats),
	}
	if err := service.applyBeforeStartConfig(); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	record := func(age time.Duration) {
		stats.Record(t.Context(), coreusage.Record{
			APIKey: "test", Model: "model", RequestedAt: now.Add(-age),
			Detail: coreusage.Detail{TotalTokens: 10},
		})
	}
	for _, age := range []time.Duration{50 * time.Hour, 30 * time.Hour, 2 * time.Hour, time.Hour} {
		record(age)
	}
	if got := stats.DetailCount(); got != 3 {
		t.Fatalf("startup retained %d details, want 3", got)
	}

	reload := func(maxDetails, days, want int) {
		t.Helper()
		next := *service.currentConfig()
		next.UsageStatisticsMemoryMaxDetails = maxDetails
		next.UsageStatisticsMemoryRetentionDays = days
		result, err := service.ApplyRuntimeConfig(t.Context(), &next)
		if err != nil || !result.Applied || result.RestartRequired || result.Deduplicated {
			t.Fatalf("reload = %+v, error = %v", result, err)
		}
		if got := stats.DetailCount(); got != want {
			t.Fatalf("limits (%d, %d) retained %d details, want %d", maxDetails, days, got, want)
		}
	}
	reload(3, 1, 2)
	reload(1, 1, 1)
	details := stats.Snapshot().APIs["test"].Models["model"].Details
	if len(details) != 1 || !details[0].Timestamp.Equal(now.Add(-time.Hour)) {
		t.Fatalf("expected only the latest detail, got %+v", details)
	}
	if meta := stats.Meta(); meta.TotalRequests != 4 || meta.TotalTokens != 40 {
		t.Fatalf("eviction changed cumulative totals: %+v", meta)
	}
	reload(0, 0, 1)
	record(72 * time.Hour)
	if got := stats.DetailCount(); got != 2 {
		t.Fatalf("reset limits retained %d details, want 2", got)
	}
	if service.usageRestore.done != nil || service.usageWriter.done != nil {
		t.Fatal("memory limit update started persistence")
	}
}

func TestServiceUsageMemoryRejectsInvalidOrUncommittedLimits(t *testing.T) {
	service := &Service{cfg: &config.Config{UsageStatisticsMemoryMaxDetails: -1}, usageRuntime: internalusage.NewRuntime(internalusage.NewRequestStatistics())}
	if err := service.applyBeforeStartConfig(); err == nil {
		t.Fatal("accepted a negative startup limit")
	}
	service.cfg = &config.Config{UsageStatisticsEnabled: true}
	for range 2 {
		service.usageStatisticsStore().Record(t.Context(), coreusage.Record{APIKey: "test", Model: "model"})
	}
	next := *service.cfg
	next.UsageStatisticsMemoryRetentionDays = 36501
	if _, err := service.ApplyRuntimeConfig(t.Context(), &next); err == nil {
		t.Fatal("accepted an invalid retention period")
	}

	failed := errors.New("synthetic refresh failure")
	calls := 0
	service.watcher = &WatcherWrapper{refreshConfiguredAuths: func(context.Context) error {
		calls++
		if calls == 1 {
			return failed
		}
		return nil
	}}
	next = *service.cfg
	next.UsageStatisticsMemoryMaxDetails = 1
	next.CodexKey = []config.CodexKey{{APIKey: "sample"}}
	if _, err := service.ApplyRuntimeConfig(t.Context(), &next); !errors.Is(err, failed) {
		t.Fatalf("reload error = %v, want %v", err, failed)
	}
	if got := service.usageStatisticsStore().DetailCount(); got != 2 {
		t.Fatalf("failed reload left %d details, want 2", got)
	}
}

func TestServiceUsageMemoryLimitsOnBackgroundRestore(t *testing.T) {
	t.Setenv("WRITABLE_PATH", t.TempDir())
	service := &Service{cfg: &config.Config{}, usageRuntime: internalusage.NewRuntime(internalusage.NewRequestStatistics())}
	history := internalusage.NewRequestStatistics()
	now := time.Now().UTC()
	for _, age := range []time.Duration{30 * time.Hour, 2 * time.Hour, time.Hour} {
		history.Record(t.Context(), coreusage.Record{
			APIKey: "test", Model: "model", RequestedAt: now.Add(-age),
			Detail: coreusage.Detail{TotalTokens: 10},
		})
	}
	path := service.usageStatisticsFilePath()
	if err := internalusage.SaveSnapshotFile(path, history.Snapshot()); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{
		UsageStatisticsEnabled:                true,
		UsageStatisticsPersistenceEnabled:     new(true),
		UsageStatisticsMemoryMaxDetails:       3,
		UsageStatisticsMemoryRetentionDays:    1,
		UsageStatisticsPersistIntervalSeconds: 3600,
	}
	t.Cleanup(service.usageWriter.stop)
	t.Cleanup(func() { service.usageRestore.stop() })
	if _, err := service.ApplyRuntimeConfig(t.Context(), cfg); err != nil {
		t.Fatal(err)
	}
	select {
	case <-service.usageRestore.done:
	case <-time.After(5 * time.Second):
		t.Fatal("background restore did not complete")
	}
	stats := service.usageStatisticsStore()
	if meta := stats.Meta(); meta.TotalRequests != 3 || meta.TotalTokens != 30 || stats.DetailCount() != 2 {
		t.Fatalf("restored meta = %+v, details = %d", meta, stats.DetailCount())
	}
	loop := service.usageWriter.done
	cfg.UsageStatisticsMemoryMaxDetails = 1
	if _, err := service.ApplyRuntimeConfig(t.Context(), cfg); err != nil {
		t.Fatal(err)
	}
	if loop == nil || service.usageWriter.done != loop || stats.DetailCount() != 1 {
		t.Fatal("memory-only reload restarted persistence or failed to trim restored history")
	}
	snapshot, err := internalusage.LoadSnapshotFile(path)
	if err != nil || len(snapshot.APIs["test"].Models["model"].Details) != 3 {
		t.Fatalf("memory-only reload changed the saved snapshot: %+v, error = %v", snapshot, err)
	}
}

type serviceUsagePlugin func(context.Context, coreusage.Record)

func (p serviceUsagePlugin) HandleUsage(ctx context.Context, record coreusage.Record) {
	p(ctx, record)
}

func TestServiceUsageShutdownDrainsBeforeSaving(t *testing.T) {
	for _, mode := range []string{"main", "pending", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("WRITABLE_PATH", t.TempDir())
			synctest.Test(t, func(t *testing.T) {
				persist := mode != "disabled"
				service := &Service{
					cfg: &config.Config{
						UsageStatisticsEnabled:            true,
						UsageStatisticsPersistenceEnabled: &persist,
					},
					usageRuntime: internalusage.NewRuntime(internalusage.NewRequestStatistics()),
					usageRestore: usageRestoreState{needsSidecar: mode == "pending"},
				}
				manager := coreusage.NewManager(2)
				release := make(chan struct{})
				manager.Register(serviceUsagePlugin(func(ctx context.Context, record coreusage.Record) {
					<-release
					service.usageStatisticsStore().Record(ctx, record)
				}))
				for i := range 2 {
					manager.Publish(t.Context(), coreusage.Record{
						APIKey: "test", Model: "model", RequestedAt: time.Now().Add(time.Duration(-i) * time.Minute),
						Detail: coreusage.Detail{TotalTokens: 10},
					})
				}
				done := make(chan error, 1)
				go func() { done <- service.shutdownUsage(manager.StopAndDrain) }()
				synctest.Wait()
				if len(done) != 0 {
					t.Error("shutdown completed before the queue drained")
				}
				if manager.TryPublish(t.Context(), coreusage.Record{}) {
					t.Error("shutdown admitted another record while draining")
				}
				close(release)
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				if service.usageStatisticsStore().DetailCount() != 2 || manager.TryPublish(t.Context(), coreusage.Record{}) {
					t.Fatal("shutdown did not drain and close the dispatcher")
				}
				path := service.usageStatisticsFilePath()
				for kind, file := range map[string]string{"main": path, "pending": internalusage.PendingStatisticsFilePath(path)} {
					if kind != mode {
						if _, err := os.Stat(file); !os.IsNotExist(err) {
							t.Fatalf("unexpected %s snapshot, stat error = %v", kind, err)
						}
						continue
					}
					snapshot, err := internalusage.LoadSnapshotFile(file)
					if err != nil || snapshot.TotalRequests != 2 || snapshot.TotalTokens != 20 {
						t.Fatalf("%s snapshot = %+v, error = %v", kind, snapshot, err)
					}
				}
			})
		})
	}
}

func TestServiceUsageShutdownJoinsPluginStop(t *testing.T) {
	t.Setenv("WRITABLE_PATH", t.TempDir())
	synctest.Test(t, func(t *testing.T) {
		s := &Service{cfg: &config.Config{UsageStatisticsEnabled: true, UsageStatisticsPersistenceEnabled: new(true)}, usageRuntime: internalusage.NewRuntime(internalusage.NewRequestStatistics())}
		manager := coreusage.NewManager(1)
		stop, release := make(chan struct{}), make(chan struct{})
		manager.Register(serviceUsagePlugin(func(ctx context.Context, r coreusage.Record) {
			if r.Detail.TotalTokens == 10 {
				<-stop
				manager.Stop()
				<-release
			}
			s.usageStatisticsStore().Record(ctx, r)
		}))
		for _, tokens := range []int64{10, 20} {
			manager.Publish(t.Context(), coreusage.Record{
				APIKey: "synthetic", Model: "model", RequestedAt: time.Now().Add(-time.Duration(tokens) * time.Second),
				Detail: coreusage.Detail{TotalTokens: tokens},
			})
			synctest.Wait()
		}
		close(stop)
		synctest.Wait()
		done := make(chan error, 1)
		go func() { done <- s.shutdownUsage(manager.StopAndDrain) }()
		synctest.Wait()
		if len(done) != 0 {
			t.Error("shutdown skipped callbacks after an earlier Stop")
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		snapshot, err := internalusage.LoadSnapshotFile(s.usageStatisticsFilePath())
		if err != nil || snapshot.TotalRequests != 2 || snapshot.TotalTokens != 30 {
			t.Fatalf("snapshot requests=%d tokens=%d err=%v", snapshot.TotalRequests, snapshot.TotalTokens, err)
		}
	})
}

func TestServiceUsageProtectsUnappliedHistory(t *testing.T) {
	for _, mode := range []string{"not-started", "invalid-main", "invalid-pending"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("WRITABLE_PATH", t.TempDir())
			s := &Service{
				cfg:          &config.Config{UsageStatisticsEnabled: true, UsageStatisticsPersistenceEnabled: new(true), UsageStatisticsPersistIntervalSeconds: 1},
				usageRuntime: internalusage.NewRuntime(internalusage.NewRequestStatistics()),
			}
			path := s.usageStatisticsFilePath()
			pending := internalusage.PendingStatisticsFilePath(path)
			history := internalusage.NewRequestStatistics()
			history.Record(t.Context(), coreusage.Record{APIKey: "history", Model: "model", Detail: coreusage.Detail{TotalTokens: 10}})
			if err := internalusage.SaveSnapshotFile(path, history.Snapshot()); err != nil {
				t.Fatal(err)
			}
			validMain, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if mode != "not-started" {
				corrupt := path
				if mode == "invalid-pending" {
					corrupt = pending
				}
				if err := os.WriteFile(corrupt, []byte("invalid-synthetic"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if mode != "not-started" {
				s.startUsageRestore()
				<-s.usageRestore.done
				if !s.usageRestoreRuntimeSnapshot().NeedsSidecar {
					t.Fatal("failed restore lost pending state")
				}
			}
			s.usageStatisticsStore().Record(t.Context(), coreusage.Record{APIKey: "live", Model: "model", Detail: coreusage.Detail{TotalTokens: 20}})
			for _, reason := range []string{"periodic", "auth-delete", "auth-maintenance-checkpoint"} {
				if errSave := s.persistUsageStatistics(reason); errSave != nil {
					t.Fatal(errSave)
				}
			}
			errShutdown := s.shutdownUsage(s.usageRuntime.Drain)
			after, err := os.ReadFile(path)
			if err != nil || string(after) != string(before) {
				t.Fatalf("unapplied main file changed, read error=%v", err)
			}
			if mode == "invalid-pending" {
				if errShutdown == nil {
					t.Fatal("shutdown ignored an unreadable pending file")
				}
				return
			}
			if errShutdown != nil {
				t.Fatal(errShutdown)
			}
			snapshot, err := internalusage.LoadSnapshotFile(pending)
			if err != nil || snapshot.TotalRequests != 1 || snapshot.TotalTokens != 20 {
				t.Fatalf("pending requests=%d tokens=%d err=%v", snapshot.TotalRequests, snapshot.TotalTokens, err)
			}
			if mode == "invalid-main" {
				// Restore only the damaged file. A normal checkpoint also clears pending.
				if errRepair := os.WriteFile(path, validMain, 0600); errRepair != nil {
					t.Fatal(errRepair)
				}
			}
			restarted := &Service{cfg: s.cfg, usageRuntime: internalusage.NewRuntime(internalusage.NewRequestStatistics())}
			restarted.startUsageRestore()
			<-restarted.usageRestore.done
			if errSave := restarted.persistUsageStatistics("periodic"); errSave != nil {
				t.Fatal(errSave)
			}
			combined, err := internalusage.LoadSnapshotFile(path)
			if err != nil || combined.TotalRequests != 2 || combined.TotalTokens != 30 {
				t.Fatalf("recovered requests=%d tokens=%d err=%v", combined.TotalRequests, combined.TotalTokens, err)
			}
			if _, errStat := os.Stat(pending); !os.IsNotExist(errStat) {
				t.Fatalf("recovered checkpoint left pending data: %v", errStat)
			}
		})
	}
}

func TestServiceUsageShutdownReportsMainWriteFailure(t *testing.T) {
	t.Setenv("WRITABLE_PATH", t.TempDir())
	s := &Service{
		cfg:          &config.Config{UsageStatisticsEnabled: true, UsageStatisticsPersistenceEnabled: new(true)},
		usageRuntime: internalusage.NewRuntime(internalusage.NewRequestStatistics()),
		usageRestore: usageRestoreState{applied: true},
	}
	s.usageStatisticsStore().Record(t.Context(), coreusage.Record{APIKey: "synthetic", Model: "model"})
	if err := os.MkdirAll(s.usageStatisticsFilePath(), 0700); err != nil {
		t.Fatal(err)
	}
	if err := s.shutdownUsage(s.usageRuntime.Drain); err == nil || !s.usageStatisticsStore().HasPendingPersistence() {
		t.Fatalf("shutdown lost the main write failure or marked it persisted: %v", err)
	}
}

func TestServiceUsageShutdownSerializesWithReload(t *testing.T) {
	for _, mode := range []string{"commit", "rollback"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("WRITABLE_PATH", t.TempDir())
			enabled := mode == "rollback"
			s := &Service{
				cfg:          &config.Config{UsageStatisticsEnabled: true, UsageStatisticsPersistenceEnabled: &enabled},
				usageRuntime: internalusage.NewRuntime(internalusage.NewRequestStatistics()),
			}
			t.Cleanup(s.usageWriter.stop)
			t.Cleanup(func() { s.usageRestore.stop() })
			s.usageStatisticsStore().Record(t.Context(), coreusage.Record{APIKey: "synthetic", Model: "model", Detail: coreusage.Detail{TotalTokens: 20}})
			next := *s.cfg
			nextEnabled := !enabled
			next.UsageStatisticsPersistenceEnabled = &nextEnabled
			next.UsageStatisticsPersistIntervalSeconds = 3600
			next.CodexKey = []config.CodexKey{{APIKey: "synthetic"}}
			entered, release := make(chan struct{}), make(chan struct{})
			failure := errors.New("synthetic watcher failure")
			calls := 0
			s.watcher = &WatcherWrapper{refreshConfiguredAuths: func(context.Context) error {
				calls++
				if calls == 1 {
					close(entered)
					<-release
					if mode == "rollback" {
						return failure
					}
				}
				return nil
			}}
			applied := make(chan error, 1)
			go func() {
				_, err := s.ApplyRuntimeConfig(t.Context(), &next)
				applied <- err
			}()
			select {
			case <-entered:
			case err := <-applied:
				t.Fatalf("reload returned before watcher sync: %v", err)
			}
			if s.usagePersistenceSettings().enabled != enabled {
				t.Error("usage observed an uncommitted setting")
			}
			shutdown := make(chan error, 1)
			go func() { shutdown <- s.shutdownUsage(s.usageRuntime.Drain) }()
			select {
			case err := <-shutdown:
				close(release)
				<-applied
				t.Fatalf("shutdown crossed an unfinished transaction: %v", err)
			case <-time.After(20 * time.Millisecond):
			}
			close(release)
			errApply := <-applied
			if (mode == "rollback" && !errors.Is(errApply, failure)) || (mode == "commit" && errApply != nil) {
				t.Fatalf("unexpected apply error: %v", errApply)
			}
			if err := <-shutdown; err != nil {
				t.Fatal(err)
			}
			if mode == "rollback" {
				snapshot, err := internalusage.LoadSnapshotFile(s.usageStatisticsFilePath())
				if err != nil || snapshot.TotalTokens != 20 {
					t.Fatalf("rollback lost shutdown save: tokens=%d err=%v", snapshot.TotalTokens, err)
				}
			}
			if _, err := s.ApplyRuntimeConfig(t.Context(), &next); !errors.Is(err, errServiceShuttingDown) {
				t.Fatalf("post-shutdown reload = %v", err)
			}
			s.startUsageWorkers()
			if s.usageWriter.done != nil || s.usageRestore.done != nil {
				t.Fatal("usage workers restarted after shutdown")
			}
		})
	}
}
