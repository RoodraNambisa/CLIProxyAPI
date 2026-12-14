package config_test

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func TestUsageMemoryLimitsSDK(t *testing.T) {
	cfg := &config.Config{UsageStatisticsMemoryRetentionDays: 3}
	if rows, days := cfg.UsageMemoryLimits(); rows != config.DefaultUsageMemoryMaxDetails || days != 3 {
		t.Fatalf("SDK limits = %d, %d", rows, days)
	}
}
