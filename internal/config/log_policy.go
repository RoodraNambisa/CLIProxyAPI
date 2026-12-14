package config

import (
	"fmt"
	"strings"

	"gopkg.in/yaml.v3"
)

// RequestLogRetention adds an optional request-only pass before directory retention.
type RequestLogRetention struct {
	MaxTotalSizeMB int `yaml:"max-total-size-mb,omitempty" json:"max-total-size-mb"`
	Days           int `yaml:"days,omitempty" json:"days"`
}

// RequestErrorLogEnabled keeps the previous error-only behavior unless explicitly disabled.
func (c *Config) RequestErrorLogEnabled() bool {
	return c != nil && (c.RequestErrorLog == nil || *c.RequestErrorLog)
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

// Keep omitted defaults absent. An explicit false disables error files or
// permission to start a session. Existing limits can be reset to zero.
func mergeLogPolicy(root, generated *yaml.Node) error {
	for _, key := range logPolicyScalars {
		path := strings.Split(key, ".")
		current := effectiveConfigValue(root, path...)
		next := effectiveConfigValue(generated, path...)
		if current == nil && next == nil {
			continue
		}
		if next == nil {
			next = &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: "0"}
			if logPolicyBool(key) {
				next.Tag = "!!bool"
				next.Value = "true"
			}
		}
		if current != nil && next.ShortTag() == current.ShortTag() && current.Value == next.Value {
			continue
		}
		if err := editConfigMapping(root, root, path, next, false); err != nil {
			return err
		}
	}
	removeMapKey(generated, "request-error-log")
	removeMapKey(generated, "request-log-retention")
	if m := effectiveConfigValue(generated, "remote-management"); m != nil {
		removeMapKey(m, "request-capture")
	}
	return nil
}
