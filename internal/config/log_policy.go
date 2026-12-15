package config

import (
	"fmt"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// RequestLogRetention limits request files before directory-wide retention.
// Each explicit zero disables its limit and must survive YAML round trips.
type RequestLogRetention struct {
	MaxTotalSizeMB int `yaml:"max-total-size-mb" json:"max-total-size-mb"`
	Days           int `yaml:"days" json:"days"`
}

// RequestErrorLogEnabled reports whether error-only files were explicitly enabled.
func (c *Config) RequestErrorLogEnabled() bool {
	if c == nil || c.RequestErrorLog == nil {
		return DefaultObservability().RequestErrorLog
	}
	return *c.RequestErrorLog
}

// RequestCapturePolicy controls ceilings, not live sessions. No data is allocated at startup.
type RequestCapturePolicy struct {
	Allowed             *bool `yaml:"allowed,omitempty" json:"allowed"`
	MaxDurationSeconds  int   `yaml:"max-duration-seconds,omitempty" json:"max-duration-seconds"`
	MaxRetentionSeconds int   `yaml:"max-retention-seconds,omitempty" json:"max-retention-seconds"`
	MaxRecords          int   `yaml:"max-records,omitempty" json:"max-records"`
	MaxMemoryMiB        int   `yaml:"max-memory-mib,omitempty" json:"max-memory-mib"`
	MaxRecordKiB        int   `yaml:"max-record-kib,omitempty" json:"max-record-kib"`
	MaxInFlight         int   `yaml:"max-in-flight,omitempty" json:"max-in-flight"`
}

func (p RequestCapturePolicy) Enabled() bool { return p.Allowed == nil || *p.Allowed }

func (p RequestCapturePolicy) Resolved() RequestCapturePolicy {
	if p.MaxDurationSeconds == 0 {
		p.MaxDurationSeconds = 900
	}
	if p.MaxRetentionSeconds == 0 {
		p.MaxRetentionSeconds = 1800
	}
	if p.MaxRecords == 0 {
		p.MaxRecords = 100
	}
	if p.MaxMemoryMiB == 0 {
		p.MaxMemoryMiB = 1024
	}
	return p
}

// ValidateLogPolicy checks both stored and dynamically reloaded limits.
func (c *Config) ValidateLogPolicy() error {
	if c.RequestLogRetention.MaxTotalSizeMB < 0 || c.RequestLogRetention.Days < 0 || c.RequestLogRetention.Days > 36500 {
		return fmt.Errorf("request-log-retention requires a non-negative size and days in 0..36500")
	}
	p := c.RemoteManagement.RequestCapture.Resolved()
	for _, v := range []struct {
		name   string
		n, max int
	}{
		{"max-duration-seconds", p.MaxDurationSeconds, 86400},
		{"max-retention-seconds", p.MaxRetentionSeconds, 86400},
		{"max-records", p.MaxRecords, 100000},
		{"max-memory-mib", p.MaxMemoryMiB, 16384},
		{"max-record-kib", p.MaxRecordKiB, p.MaxMemoryMiB * 1024},
		{"max-in-flight", p.MaxInFlight, 100000},
	} {
		if v.n < 0 || v.n > v.max {
			return fmt.Errorf("remote-management.request-capture.%s must be in 0..%d", v.name, v.max)
		}
	}
	return nil
}

var logPolicyScalars = []string{
	"request-error-log", "request-log-retention.max-total-size-mb", "request-log-retention.days",
	"remote-management.request-capture.allowed", "remote-management.request-capture.max-duration-seconds",
	"remote-management.request-capture.max-retention-seconds", "remote-management.request-capture.max-records",
	"remote-management.request-capture.max-memory-mib", "remote-management.request-capture.max-record-kib",
	"remote-management.request-capture.max-in-flight",
}

func logPolicyBool(key string) bool {
	return key == "request-error-log" || strings.HasSuffix(key, ".allowed")
}

func validateLogPolicyYAML(root *yaml.Node) error {
	for _, key := range []string{"request-log-retention", "remote-management.request-capture"} {
		if n := effectiveConfigValue(root, strings.Split(key, ".")...); n != nil && n.Kind != yaml.MappingNode {
			return fmt.Errorf("%s must be an object", key)
		}
	}
	for _, key := range logPolicyScalars {
		n := effectiveConfigValue(root, strings.Split(key, ".")...)
		if n == nil {
			continue
		}
		if logPolicyBool(key) {
			if n.Kind != yaml.ScalarNode || n.ShortTag() != "!!bool" {
				return fmt.Errorf("%s must be a boolean", key)
			}
		} else if n.Kind != yaml.ScalarNode || n.ShortTag() != "!!int" {
			return fmt.Errorf("%s must be an integer", key)
		}
	}
	return nil
}

// Keep omitted defaults absent and let explicit zero override inherited
// limits. A non-nil boolean pointer is an explicit choice even if false.
func mergeLogPolicy(root, generated *yaml.Node) error {
	d := DefaultObservability()
	implicit := map[string]string{
		"request-log": strconv.FormatBool(d.RequestLog),
		"request-log-retention.max-total-size-mb": strconv.Itoa(d.RequestLogRetention.MaxTotalSizeMB),
		"request-log-retention.days":              strconv.Itoa(d.RequestLogRetention.Days),
		"logs-max-total-size-mb":                  strconv.Itoa(d.LogsMaxTotalSizeMB),
		"logs-retention-days":                     strconv.Itoa(d.LogsRetentionDays),
		"usage-statistics-detail-retention-days":  strconv.Itoa(d.UsageStatisticsDetailRetentionDays),
		"usage-statistics-max-storage-megabytes":  strconv.Itoa(d.UsageStatisticsMaxStorageMB),
	}
	// These fields keep their existing SDK decoding rules. The remaining
	// scalars also undergo strict YAML validation in validateLogPolicyYAML.
	extra := []string{"request-log", "logs-max-total-size-mb", "logs-retention-days",
		"usage-statistics-persistence-enabled", "usage-statistics-detail-retention-days", "usage-statistics-max-storage-megabytes"}
	for _, key := range append(extra, logPolicyScalars...) {
		path := strings.Split(key, ".")
		current := effectiveConfigValue(root, path...)
		next := effectiveConfigValue(generated, path...)
		if current == nil && (next == nil || next.Value == implicit[key]) {
			continue
		}
		if next == nil {
			next = &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: "0"}
			switch key {
			case "request-error-log":
				next.Tag, next.Value = "!!bool", strconv.FormatBool(d.RequestErrorLog)
			case "usage-statistics-persistence-enabled":
				next.Tag, next.Value = "!!bool", strconv.FormatBool(d.UsageStatisticsPersistenceEnabled)
			case "remote-management.request-capture.allowed":
				next.Tag, next.Value = "!!bool", "true"
			}
		}
		if sameLogPolicyScalar(current, next) {
			continue
		}
		if err := editConfigMapping(root, root, path, next, false); err != nil {
			return err
		}
	}
	for _, key := range extra {
		removeMapKey(generated, key)
	}
	removeMapKey(generated, "request-error-log")
	removeMapKey(generated, "request-log-retention")
	if m := effectiveConfigValue(generated, "remote-management"); m != nil {
		removeMapKey(m, "request-capture")
	}
	return nil
}

// Keep aliases and formatting when a scalar such as 1_024 is unchanged.
func sameLogPolicyScalar(current, next *yaml.Node) bool {
	if current == nil || current.ShortTag() != next.ShortTag() {
		return false
	}
	if current.Value == next.Value {
		return true
	}
	if next.ShortTag() == "!!int" {
		var n int
		return current.Decode(&n) == nil && strconv.Itoa(n) == next.Value
	}
	return next.ShortTag() == "!!bool" && strings.EqualFold(current.Value, next.Value)
}
