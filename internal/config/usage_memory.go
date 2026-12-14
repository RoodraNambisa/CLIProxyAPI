package config

import (
	"fmt"
	"math"
	"strconv"

	"gopkg.in/yaml.v3"
)

const (
	DefaultUsageMemoryMaxDetails = 1_000_000
	maxUsageMemoryRetentionDays  = 36_500

	usageMemoryMaxDetailsKey    = "usage-statistics-memory-max-details"
	usageMemoryRetentionDaysKey = "usage-statistics-memory-retention-days"
)

// UsageMemoryLimits resolves the independent in-memory detail limits without
// materializing defaults in the saved configuration.
func (cfg *Config) UsageMemoryLimits() (maxDetails, retentionDays int) {
	if cfg == nil {
		return DefaultUsageMemoryMaxDetails, 0
	}
	maxDetails = min(cfg.UsageStatisticsMemoryMaxDetails, math.MaxInt32)
	if maxDetails <= 0 {
		maxDetails = DefaultUsageMemoryMaxDetails
	}
	retentionDays = min(max(cfg.UsageStatisticsMemoryRetentionDays, 0), maxUsageMemoryRetentionDays)
	return maxDetails, retentionDays
}

// ValidateUsageMemoryLimits checks stored values before normalization or publication.
func ValidateUsageMemoryLimits(maxDetails, retentionDays int) error {
	if maxDetails < 0 || maxDetails > math.MaxInt32 {
		return fmt.Errorf("%s must be 0 (default) or an integer between 1 and %d", usageMemoryMaxDetailsKey, math.MaxInt32)
	}
	if retentionDays < 0 || retentionDays > maxUsageMemoryRetentionDays {
		return fmt.Errorf("%s must be an integer between 0 and %d", usageMemoryRetentionDaysKey, maxUsageMemoryRetentionDays)
	}
	return nil
}

// Check effective scalars before yaml.v3 can truncate floats or ignore nulls.
func validateUsageMemoryYAML(root *yaml.Node) error {
	var maxDetails, retentionDays int
	for _, field := range []struct {
		key string
		dst *int
	}{
		{usageMemoryMaxDetailsKey, &maxDetails},
		{usageMemoryRetentionDaysKey, &retentionDays},
	} {
		node := effectiveConfigValue(root, field.key)
		if node != nil && (node.Kind != yaml.ScalarNode || node.ShortTag() != "!!int" || node.Decode(field.dst) != nil) {
			return fmt.Errorf("%s must be an integer", field.key)
		}
	}
	return ValidateUsageMemoryLimits(maxDetails, retentionDays)
}

// A complete save omits zero values. Reset existing and inherited limits
// explicitly while keeping absent defaults and unchanged aliases untouched.
func mergeUsageMemoryLimits(root, generated *yaml.Node) error {
	for _, key := range []string{usageMemoryMaxDetailsKey, usageMemoryRetentionDaysKey} {
		current := effectiveConfigValue(root, key)
		next := effectiveConfigValue(generated, key)
		removeMapKey(generated, key)
		if current == nil {
			if next == nil || key == usageMemoryMaxDetailsKey && next.Value == strconv.Itoa(DefaultUsageMemoryMaxDetails) {
				continue
			}
		} else {
			if next == nil {
				next = &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: "0"}
			}
			var stored int
			if current.ShortTag() == "!!int" && current.Decode(&stored) == nil && strconv.Itoa(stored) == next.Value {
				continue
			}
		}
		if err := editConfigMapping(root, root, []string{key}, next, false); err != nil {
			return err
		}
	}
	return nil
}
