package main

import (
	"bytes"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
)

func TestStartupLogRetentionModes(t *testing.T) {
	// Each command gets a fresh process logger and a private config. An
	// unresolvable auth directory stops main before any command can run.
	if os.Getenv("CPA_TEST_LOG_RETENTION") == "1" {
		if _, err := os.UserHomeDir(); err == nil {
			t.Fatal("expected an isolated environment without a home directory")
		}
		flag.CommandLine = flag.NewFlagSet("startup", flag.ExitOnError)
		os.Args = append([]string{"startup"}, os.Args[3:]...)
		main()
		dir := logging.ResolveLogDirectory(nil)
		t.Setenv("WRITABLE_PATH", filepath.Join(dir, "other"))
		if dir == logging.ResolveLogDirectory(nil) {
			old := filepath.Join(dir, "main.log.2")
			for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); {
				if _, err := os.Stat(old); os.IsNotExist(err) {
					return
				}
				time.Sleep(time.Millisecond)
			}
			t.Fatal("log directory pinned but initial retention did not run")
		}
		return
	}
	for _, tc := range []struct {
		name   string
		args   []string
		server bool
	}{
		{"client", []string{"--tui"}, false},
		{"login", []string{"--codex-login"}, false},
		{"device login with TUI flags", []string{"--codex-device-login", "--tui", "--standalone"}, false},
		{"import", []string{"--vertex-import=synthetic"}, false},
		{"server", nil, true},
		{"embedded", []string{"--tui", "--standalone"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.Mkdir(filepath.Join(root, "logs"), 0700); err != nil {
				t.Fatal(err)
			}
			old := filepath.Join(root, "logs", "main.log.2")
			if err := os.WriteFile(old, []byte("synthetic"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(old, time.Unix(1, 0), time.Unix(1, 0)); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(root, "config.yaml"), []byte("auth-dir: '~'\nlogs-retention-days: 1\n"), 0600); err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), os.Args[0], append([]string{"-test.run=^TestStartupLogRetentionModes$", "--", "--config=config.yaml"}, tc.args...)...)
			cmd.Dir = root
			cmd.Env = []string{"WRITABLE_PATH=" + root, "GOMAXPROCS=4", "CPA_TEST_LOG_RETENTION=1"}
			if out, err := cmd.CombinedOutput(); err != nil || !bytes.Contains(out, []byte("failed to resolve auth directory")) {
				t.Fatalf("startup did not reach the auth directory check: %v %s", err, out)
			}
			_, err := os.Stat(old)
			if err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
			if os.IsNotExist(err) != tc.server {
				t.Fatalf("old log removed=%v, want %v", os.IsNotExist(err), tc.server)
			}
		})
	}
}
