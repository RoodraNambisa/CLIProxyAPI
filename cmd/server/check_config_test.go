package main

import (
	"bytes"
	"flag"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestCheckConfigReadOnly(t *testing.T) {
	const secret = "must-never-be-printed"
	for _, tc := range []struct {
		name, yaml string
		ok         bool
	}{
		{"valid", "port: 8181\nremote-management:\n  secret-key: " + secret + "\n", true},
		{"multi", "port: 8181\n---\nport: [", false},
		{"badPort", "port: 66001", false},
		{"badType", "port: " + secret, false},
		{"badHost", "host: host:99999", false},
		{"badProxy", "proxy-url: other://" + secret + "@example.invalid", false},
		{"badProvider", "claude-api-key:\n  - api-key: " + secret + "\n    base-url: https://example.invalid:99999", false},
		{"badTLS", "tls:\n  enable: true", false},
		{"badPolicy", "max-request-body-bytes: -1", false},
		{"missing", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "config.yaml")
			if tc.yaml != "" {
				if err := os.WriteFile(path, []byte(tc.yaml), 0600); err != nil {
					t.Fatal(err)
				}
			}
			var buf bytes.Buffer
			code := checkLocalConfig(path, &buf, &buf)
			if (code == 0) != tc.ok || strings.Contains(buf.String(), secret) || strings.Contains(buf.String(), dir) {
				t.Fatalf("unexpected diagnostics (%d) %q", code, buf.String())
			}
			after, _ := os.ReadFile(path)
			if string(after) != tc.yaml {
				t.Fatal("wrote configuration")
			}
		})
	}
}

func TestCheckConfigConflictingCommands(t *testing.T) {
	for _, args := range [][]string{{"-tui"}, {"-sentinel-solver-only"}, {"-vertex-import", "fixture"}, {"-password", "fixture"}, {"extra"}} {
		f := flag.NewFlagSet("config", flag.ContinueOnError)
		f.SetOutput(io.Discard)
		if _, err := parseServerFlags(f, append([]string{"fixture", "-check-config"}, args...)); err == nil {
			t.Error("expected command conflict")
		}
	}
}

func TestCheckConfigNoStartup(t *testing.T) {
	if os.Getenv("CPA_TEST_CHECK_CONFIG") == "1" {
		os.Args = []string{"fixture", "-check-config"}
		flag.CommandLine = flag.NewFlagSet("fixture", flag.ExitOnError)
		main()
		return
	}
	dir := t.TempDir()
	const yaml = "port: 8010\nremote-management:\n  secret-key: local-example\nauth-dir: ./new-dir\n"
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(yaml), 0600); err != nil {
		t.Fatal(err)
	}
	proc := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCheckConfigNoStartup$")
	proc.Dir = dir
	proc.Env = append(os.Environ(), "CPA_TEST_CHECK_CONFIG=1", "GITSTORE_GIT_URL=https://example.invalid/test")
	out, err := proc.CombinedOutput()
	if err != nil || !bytes.Contains(out, []byte("Configuration valid")) || bytes.Contains(out, []byte("local-example")) {
		t.Fatalf("%s %v", out, err)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 1 {
		t.Fatal("created files during configuration check")
	}
	after, _ := os.ReadFile(filepath.Join(dir, "config.yaml"))
	if string(after) != yaml {
		t.Fatal("rewrote configuration")
	}
}
