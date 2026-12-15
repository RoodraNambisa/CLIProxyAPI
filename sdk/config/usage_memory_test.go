package config_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func TestUsageMemoryLimitsSDK(t *testing.T) {
	cfg := &config.Config{UsageStatisticsMemoryRetentionDays: 3}
	if rows, days := cfg.UsageMemoryLimits(); rows != config.DefaultUsageMemoryMaxDetails || days != 3 {
		t.Fatalf("SDK limits = %d, %d", rows, days)
	}
}

func TestObservabilityDefaultsSDK(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("usage-statistics-enabled: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadConfigOptional(path, true)
	if err != nil {
		t.Fatal(err)
	}
	d := config.DefaultObservability()
	if !cfg.UsageStatisticsEnabled || cfg.UsageStatisticsPersistence() || cfg.RequestLogRetention != d.RequestLogRetention ||
		cfg.LogsMaxTotalSizeMB != d.LogsMaxTotalSizeMB || cfg.LogsRetentionDays != d.LogsRetentionDays ||
		cfg.UsageStatisticsMaxStorageMB != d.UsageStatisticsMaxStorageMB || cfg.UsageStatisticsDetailRetentionDays != d.UsageStatisticsDetailRetentionDays {
		t.Fatal("SDK and YAML defaults differ")
	}
	cfg.RequestLogRetention = config.RequestLogRetention{Days: 1}
	cfg.UsageStatisticsMaxStorageMB = 0
	cfg.UsageStatisticsPersistenceEnabled = new(true)
	snapshot, err := config.Clone(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = config.SaveConfigPreserveComments(path, snapshot); err != nil {
		t.Fatal(err)
	}
	got, err := config.LoadConfig(path)
	if err != nil || got.RequestLogRetention != cfg.RequestLogRetention || !got.UsageStatisticsPersistence() ||
		got.UsageStatisticsMaxStorageMB != 0 || got.UsageStatisticsDetailRetentionDays != 30 {
		t.Fatalf("SDK round trip lost explicit settings: %v", err)
	}
}
