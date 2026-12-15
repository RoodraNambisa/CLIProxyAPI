package config

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"gopkg.in/yaml.v3"
)

func checkObservability(t *testing.T, c *Config, want ObservabilitySettings) {
	t.Helper()
	got := ObservabilitySettings{
		RequestLog:                         c.RequestLog,
		RequestErrorLog:                    c.RequestErrorLogEnabled(),
		RequestLogRetention:                c.RequestLogRetention,
		LogsMaxTotalSizeMB:                 c.LogsMaxTotalSizeMB,
		LogsRetentionDays:                  c.LogsRetentionDays,
		UsageStatisticsPersistenceEnabled:  c.UsageStatisticsPersistence(),
		UsageStatisticsDetailRetentionDays: c.UsageStatisticsDetailRetentionDays,
		UsageStatisticsMaxStorageMB:        c.UsageStatisticsMaxStorageMB,
	}
	if got != want {
		t.Fatalf("disk settings = %+v, want %+v", got, want)
	}
}

func TestObservabilityDefaultsAndPartialYAML(t *testing.T) {
	defaults := DefaultObservability()
	for _, tc := range []struct {
		source     string
		size, days int
	}{
		{"{}", 1024, 0},
		{"request-log-retention: {}", 1024, 0},
		{"request-log-retention: {days: 0}", 1024, 0},
		{"request-log-retention: {max-total-size-mb: 0}", 0, 0},
		{"limits: &r {days: 8}\nrequest-log-retention: *r", 1024, 8},
		{"limits: &r {days: 8, max-total-size-mb: 128}\nrequest-log-retention: {<<: *r, days: 0}", 128, 0},
		{"<<: {request-log-retention: {days: 9}}\nrequest-log-retention: {max-total-size-mb: 25}", 25, 0},
	} {
		cfg, err := ParseConfigBytes([]byte(tc.source))
		if err != nil {
			t.Fatal(err)
		}
		want := defaults
		want.RequestLogRetention = RequestLogRetention{MaxTotalSizeMB: tc.size, Days: tc.days}
		checkObservability(t, cfg, want)
		if cfg.UsageStatisticsEnabled || cfg.UsageStatisticsPersistIntervalSeconds != 0 || cfg.ErrorLogsMaxFiles != 10 {
			t.Fatalf("unrelated settings changed for %q", tc.source)
		}
		if rows, days := cfg.UsageMemoryLimits(); rows != 1_000_000 || days != 0 {
			t.Fatalf("memory limits = %d, %d", rows, days)
		}
	}
}

func TestObservabilitySavePreservesSparseDefaults(t *testing.T) {
	for _, source := range []string{
		"port: 8317\n",
		"n: &cap 1_024\nrequest-log-retention:\n  max-total-size-mb: *cap # original\n",
	} {
		path := streamFixture(t, []byte(source))
		cfg, err := LoadConfigOptional(path, true)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Debug = true
		if err = SaveConfigPreserveComments(path, cfg); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(path)
		if err != nil || !bytes.Contains(data, []byte(source)) {
			t.Fatalf("changed original limits: %v\n%s", err, data)
		}
		doc, err := DecodeFirstConfigDocument(data)
		if err != nil {
			t.Fatal(err)
		}
		root := doc.Content[0]
		for _, key := range []string{"logs-max-total-size-mb", "logs-retention-days", "usage-statistics-persistence-enabled", "usage-statistics-detail-retention-days", "usage-statistics-max-storage-megabytes"} {
			if effectiveConfigValue(root, key) != nil {
				t.Fatalf("materialized %s in %s", key, data)
			}
		}
		if effectiveConfigValue(root, "request-log-retention", "days") != nil {
			t.Fatal("partial request retention materialized the omitted sibling")
		}
		reloaded, err := ParseConfigSnapshot(data)
		if err != nil {
			t.Fatal(err)
		}
		checkObservability(t, reloaded, DefaultObservability())
	}
}

func TestObservabilitySaveZeroLimitsAndExplicitPersistence(t *testing.T) {
	const inherited = `base: &base
  request-log-retention: {days: 19, max-total-size-mb: 64, future: keep}
  logs-retention-days: 18
  logs-max-total-size-mb: 128
  usage-statistics-persistence-enabled: false
  usage-statistics-detail-retention-days: 15
  usage-statistics-max-storage-megabytes: 256
<<: *base
`
	const tail = "--- # archive\r\nlogs-retention-days: 999\r\n"
	for name, source := range map[string]string{"empty": "port: 8317\n", "inherited": inherited} {
		for _, mode := range []string{"complete", "snapshot", "changes"} {
			t.Run(name+"/"+mode, func(t *testing.T) {
				path := streamFixture(t, []byte(source+tail))
				for _, enabled := range []bool{true, false} {
					data, err := os.ReadFile(path)
					if err != nil {
						t.Fatal(err)
					}
					before, err := ParseConfigSnapshot(data)
					if err != nil {
						t.Fatal(err)
					}
					next := *before
					next.RequestLogRetention = RequestLogRetention{}
					next.LogsMaxTotalSizeMB, next.LogsRetentionDays = 0, 0
					next.UsageStatisticsMaxStorageMB, next.UsageStatisticsDetailRetentionDays = 0, 0
					next.UsageStatisticsPersistenceEnabled = new(enabled)
					switch mode {
					case "complete":
						err = SaveConfigPreserveComments(path, &next)
					case "snapshot":
						err = SaveConfigPreserveCommentsFromSnapshot(path, &next, data)
					case "changes":
						err = SaveConfigChangesFromSnapshot(path, &next, before, data)
					}
					if err != nil {
						t.Fatal(err)
					}
					saved, err := os.ReadFile(path)
					if err != nil || !bytes.HasSuffix(saved, []byte(tail)) {
						t.Fatalf("lost archive: %v", err)
					}
					if source == inherited && (!bytes.Contains(saved, []byte("days: 19")) || !bytes.Contains(saved, []byte("future: keep"))) {
						t.Fatal("changed the merge source")
					}
					got, err := LoadConfig(path)
					if err != nil || got.UsageStatisticsPersistenceEnabled == nil {
						t.Fatalf("lost explicit persistence: %v", err)
					}
					checkObservability(t, got, ObservabilitySettings{UsageStatisticsPersistenceEnabled: enabled})
				}
			})
		}
	}
}

func TestObservabilityResetPreservesSharedAliases(t *testing.T) {
	const source = `limits: &limits {days: 6, max-total-size-mb: 99, future: keep}
request-log-retention: *limits
logs-retention-days: &days 17
usage-statistics-detail-retention-days: *days
usage-statistics-persistence-enabled: &save true
other: *save
`
	path := streamFixture(t, []byte(source))
	c, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	c.RequestLogRetention.Days = 0
	c.LogsRetentionDays = 0
	c.UsageStatisticsPersistenceEnabled = nil
	if err = SaveConfigPreserveComments(path, c); err != nil {
		t.Fatal(err)
	}
	got, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	want := DefaultObservability()
	want.RequestLogRetention = RequestLogRetention{MaxTotalSizeMB: 99}
	want.LogsRetentionDays, want.UsageStatisticsDetailRetentionDays = 0, 17
	checkObservability(t, got, want)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := DecodeFirstConfigDocument(data)
	if err != nil {
		t.Fatal(err)
	}
	root := doc.Content[0]
	if effectiveConfigValue(root, "limits", "days").Value != "6" || effectiveConfigValue(root, "other").Value != "true" ||
		effectiveConfigValue(root, "request-log-retention", "future").Value != "keep" {
		t.Fatal("reset changed another consumer of an anchor or discarded a sibling")
	}
}

func TestObservabilityYAMLRoundTrip(t *testing.T) {
	for _, limits := range []RequestLogRetention{{}, {MaxTotalSizeMB: 11}, {Days: 8}} {
		cfg := &Config{RequestLogRetention: limits}
		raw, err := yaml.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		got, err := ParseConfigBytes(raw)
		if err != nil {
			t.Fatal(err)
		}
		checkObservability(t, got, ObservabilitySettings{RequestLogRetention: limits})
	}
}

func TestObservabilityExample(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "config.example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var cfg Config
	if err = yaml.Unmarshal(data, &cfg); err != nil {
		t.Fatal(err)
	}
	checkObservability(t, &cfg, DefaultObservability())
}
