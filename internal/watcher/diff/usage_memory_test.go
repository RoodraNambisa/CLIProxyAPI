package diff

import (
	"slices"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestUsageMemoryEffectiveChanges(t *testing.T) {
	before := &config.Config{}
	after := &config.Config{UsageStatisticsMemoryMaxDetails: config.DefaultUsageMemoryMaxDetails}
	if got := BuildConfigChangeDetails(before, after); len(got) != 0 {
		t.Fatalf("equivalent defaults produced changes: %v", got)
	}
	after.UsageStatisticsMemoryMaxDetails = 25
	after.UsageStatisticsMemoryRetentionDays = 7
	want := []string{
		"usage-statistics-memory-max-details: 1000000 -> 25",
		"usage-statistics-memory-retention-days: 0 -> 7",
	}
	if got := BuildConfigChangeDetails(before, after); !slices.Equal(got, want) {
		t.Fatalf("changes = %v, want %v", got, want)
	}
}
