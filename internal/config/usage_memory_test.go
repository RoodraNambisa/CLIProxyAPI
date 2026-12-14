package config

import (
	"bytes"
	"math"
	"os"
	"strings"
	"testing"
)

func TestUsageMemoryLimits(t *testing.T) {
	if rows, days := (*Config)(nil).UsageMemoryLimits(); rows != 1_000_000 || days != 0 {
		t.Fatalf("nil limits = %d, %d", rows, days)
	}
	for _, tc := range []struct {
		input      string
		rows, days int
	}{
		{"usage-statistics-detail-retention-days: 7\n", 1_000_000, 0},
		{"usage-statistics-memory-max-details: 0\nusage-statistics-memory-retention-days: 1\n", 1_000_000, 1},
		{"usage-statistics-memory-max-details: 1\nusage-statistics-memory-retention-days: 0\n", 1, 0},
		{"usage-statistics-memory-max-details: 2147483647\nusage-statistics-memory-retention-days: 36500\n", math.MaxInt32, 36500},
		{"<<: {usage-statistics-memory-max-details: 23, usage-statistics-memory-retention-days: 1.5}\nusage-statistics-memory-retention-days: 4\n", 23, 4},
	} {
		cfg, err := ParseConfigBytes([]byte("usage-statistics-persistence-enabled: false\n" + tc.input))
		if err != nil {
			t.Fatal(err)
		}
		snapshot, err := Clone(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if rows, days := snapshot.UsageMemoryLimits(); rows != tc.rows || days != tc.days || snapshot.UsageStatisticsPersistence() {
			t.Fatalf("%q: got %d, %d, persistence %t", tc.input, rows, days, snapshot.UsageStatisticsPersistence())
		}
	}
}

func TestUsageMemoryRejectsInvalidYAML(t *testing.T) {
	for _, field := range []struct{ key, overflow string }{
		{usageMemoryMaxDetailsKey, "2147483648"},
		{usageMemoryRetentionDaysKey, "36501"},
	} {
		for _, value := range []string{"-1", field.overflow, "18446744073709551615", "1.5", "1.0", "null", "'4'", "true", "[]"} {
			data := []byte("<<: {" + field.key + ": " + value + "}\n")
			if _, err := ParseConfigBytes(data); err == nil || !strings.Contains(err.Error(), field.key) {
				t.Errorf("%s %s: expected field-specific error, got %v", field.key, value, err)
			}
		}
	}
	if _, err := ParseConfigSnapshot([]byte("days: &d 2.5\nusage-statistics-memory-retention-days: *d\n")); err == nil {
		t.Fatal("snapshot accepted a fractional alias")
	}
}

func TestUsageMemorySaveLegacyAndValidation(t *testing.T) {
	path := streamFixture(t, []byte("usage-statistics-enabled: true # keep\nusage-statistics-detail-retention-days: 14\n"))
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Debug = true
	cfg.UsageStatisticsMemoryMaxDetails = DefaultUsageMemoryMaxDetails
	if err = SaveConfigPreserveComments(path, cfg); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil || bytes.Contains(data, []byte("usage-statistics-memory-")) || !bytes.Contains(data, []byte("# keep")) {
		t.Fatalf("legacy save changed memory defaults or comments: %v\n%s", err, data)
	}
	for _, limits := range [][2]int{{-1, 0}, {1, -1}, {1, 36501}} {
		cfg.UsageStatisticsMemoryMaxDetails, cfg.UsageStatisticsMemoryRetentionDays = limits[0], limits[1]
		if err = SaveConfigPreserveComments(path, cfg); err == nil {
			t.Fatalf("saved invalid limits %v", limits)
		}
	}
	if after, errRead := os.ReadFile(path); errRead != nil || !bytes.Equal(data, after) {
		t.Fatal("failed save changed the file")
	}
}

func TestUsageMemorySaveResetsInheritedLimits(t *testing.T) {
	const tail = "--- # archive\r\nusage-statistics-memory-retention-days: invalid\r\n"
	path := streamFixture(t, []byte("base: &b {usage-statistics-memory-retention-days: 6}\n<<: *b\nusage-statistics-memory-max-details: &rows 50 # cap\nother: *rows\n"+tail))
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg.UsageStatisticsMemoryMaxDetails, cfg.UsageStatisticsMemoryRetentionDays = 0, 0
	if err = SaveConfigPreserveComments(path, cfg); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil || !bytes.HasSuffix(data, []byte(tail)) || !bytes.Contains(data, []byte("# cap")) {
		t.Fatalf("lost YAML content: %v\n%s", err, data)
	}
	doc, err := DecodeFirstConfigDocument(data)
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]string{usageMemoryMaxDetailsKey: "0", usageMemoryRetentionDaysKey: "0", "other": "50", "base/" + usageMemoryRetentionDaysKey: "6"} {
		node, errValue := ConfigYAMLValue(doc, strings.Split(key, "/"))
		if errValue != nil || node.Value != want {
			t.Errorf("unexpected value for %s after reset: %v\n%s", key, errValue, data)
		}
	}
}

func TestUsageMemorySaveKeepsUnchangedAlias(t *testing.T) {
	const input = "rows: &cap 1_000_000\nusage-statistics-memory-max-details: *cap # default\n"
	path := streamFixture(t, []byte(input))
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg.UsageStatisticsMemoryRetentionDays = 1
	if err = SaveConfigPreserveComments(path, cfg); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil || !bytes.Contains(data, []byte(input)) || !bytes.Contains(data, []byte("usage-statistics-memory-retention-days: 1")) {
		t.Fatalf("changed an unrelated row limit during save: %v\n%s", err, data)
	}
}
