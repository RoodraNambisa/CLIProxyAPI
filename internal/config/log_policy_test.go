package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRequestLogPolicyDefaults(t *testing.T) {
	for _, tc := range []struct {
		yaml         string
		full, errors bool
	}{
		{"", false, false},
		{"{}", false, false},
		{"request-log: null", false, false},
		{"request-log:", false, false},
		{"request-log: false", false, false},
		{"request-error-log: false", false, false},
		{"request-error-log: true", false, true},
		{"request-log: true", true, false},
		{"request-log: true\nrequest-error-log: true", true, true},
	} {
		cfg, err := ParseConfigBytes([]byte(tc.yaml))
		if err != nil {
			t.Fatalf("parse %q: %v", tc.yaml, err)
		}
		if cfg.RequestLog != tc.full || cfg.RequestErrorLogEnabled() != tc.errors {
			t.Errorf("%q: full=%t errors=%t, want %t/%t", tc.yaml, cfg.RequestLog, cfg.RequestErrorLogEnabled(), tc.full, tc.errors)
		}
	}
}

func TestLogPolicySparseSaveAndReset(t *testing.T) {
	for _, src := range []string{"# preserved\nport: 8317\n", "port: 8317\nremote-management:\n  future-log-panel: true # preserved\n  request-capture:\n    external-setting: 0\n"} {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(src), 0600); err != nil {
			t.Fatal(err)
		}
		read := func() *Config {
			c, err := LoadConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			return c
		}
		write := func(c *Config) {
			if err := SaveConfigPreserveComments(path, c); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(path)
			if err != nil || !strings.Contains(string(data), "# preserved") || strings.Contains(src, "external-setting") && !strings.Contains(string(data), "external-setting: 0") {
				t.Fatalf("lost original information: %s %v", data, err)
			}
		}
		c := read()
		write(c)
		c = read()
		if c.RequestLog || c.RequestErrorLog != nil || c.RequestErrorLogEnabled() || !c.RemoteManagement.RequestCapture.Enabled() {
			t.Fatal("omitted request logging must stay off without disabling capture")
		}
		no := false
		c.RequestErrorLog = &no
		c.RemoteManagement.RequestCapture.Allowed = &no
		write(c)
		c = read()
		if c.RequestErrorLog == nil || c.RequestErrorLogEnabled() || c.RemoteManagement.RequestCapture.Enabled() {
			t.Fatal("first explicit false was lost")
		}
		c.RequestErrorLog = new(true)
		c.RequestLogRetention = RequestLogRetention{Days: 7, MaxTotalSizeMB: 250}
		c.RemoteManagement.RequestCapture.MaxInFlight = 500
		c.RemoteManagement.RequestCapture.MaxRecordKiB = 8192
		write(c)
		c = read()
		if c.RequestLogRetention.Days != 7 || c.RemoteManagement.RequestCapture.MaxInFlight != 500 || !c.RequestErrorLogEnabled() {
			t.Fatal("save omitted policy")
		}
		c.RequestLogRetention = RequestLogRetention{}
		c.RemoteManagement.RequestCapture = RequestCapturePolicy{}
		c.RequestErrorLog = nil
		write(c)
		c = read()
		if c.RequestErrorLogEnabled() || !c.RemoteManagement.RequestCapture.Enabled() || c.RequestLogRetention.Days != 0 || c.RemoteManagement.RequestCapture.MaxInFlight != 0 || c.RemoteManagement.RequestCapture.MaxRecordKiB != 0 {
			t.Fatal("reset did not clear policy")
		}
	}
}

func TestLogPolicyRejectsInvalidValues(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	for _, raw := range []string{
		"request-error-log:", "request-error-log: null", "request-error-log: 0", "request-log-retention: null",
		"request-log-retention: {days: -1}", "request-log-retention: {max-total-size-mb: 1.2}",
		"remote-management: {request-capture: null}", "remote-management: {request-capture: {allowed: null}}",
		"remote-management: {request-capture: {max-duration-seconds: 0.5}}", "remote-management: {request-capture: {max-retention-seconds: -4}}",
		"remote-management: {request-capture: {max-memory-mib: 1, max-record-kib: 2048}}",
		"remote-management: {request-capture: {max-records: 100001}}",
	} {
		if err := os.WriteFile(path, []byte(raw+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadConfig(path); err == nil {
			t.Errorf("invalid setting accepted: %s", raw)
		}
	}
}

func TestRequestLogPolicyResetOverridesInheritedSettings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	const source = "defaults: &defaults {request-log: true, request-error-log: true}\n<<: *defaults\n"
	if err := os.WriteFile(path, []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := LoadConfig(path)
	if err != nil || !c.RequestLog || !c.RequestErrorLogEnabled() {
		t.Fatalf("expected both inherited settings to be enabled: %v", err)
	}
	c.RequestLog = false
	c.RequestErrorLog = nil
	if err := SaveConfigPreserveComments(path, c); err != nil {
		t.Fatal(err)
	}
	c, err = LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if c.RequestLog || c.RequestErrorLogEnabled() {
		t.Fatalf("reset restored inherited settings: full=%t errors=%t", c.RequestLog, c.RequestErrorLogEnabled())
	}
}
