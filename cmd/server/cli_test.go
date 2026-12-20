package main

import (
	"bytes"
	"errors"
	"flag"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/cmd"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func parseTestFlags(t *testing.T, args ...string) cliOptions {
	t.Helper()
	set := flag.NewFlagSet("test", flag.ContinueOnError)
	opts, err := parseServerFlags(set, append([]string{"fixture"}, args...))
	if err != nil {
		t.Fatal(err)
	}
	return opts
}

func TestServerFlagsAndHelp(t *testing.T) {
	opts := parseTestFlags(t)
	if opts.configPath != DefaultConfigPath || opts.sentinelSolverOnly || opts.service != (serviceOptions{}) ||
		opts.credentials.login != nil || opts.credentials.vertexImport != "" || opts.credentials.callbackPort != 0 || opts.credentials.noBrowser {
		t.Fatal("unexpected command defaults")
	}
	opts = parseTestFlags(t, "--config=custom.yaml", "--password=fixture", "--tui", "--standalone", "--local-model",
		"--sentinel-solver-only", "--no-browser", "--oauth-callback-port=8999", "--login=false", "--project_id=")
	if opts.configPath != "custom.yaml" || !opts.sentinelSolverOnly ||
		opts.service != (serviceOptions{password: "fixture", tui: true, standalone: true, localModel: true}) ||
		!opts.credentials.noBrowser || opts.credentials.callbackPort != 8999 {
		t.Fatal("explicit flags lost before dispatch")
	}

	var out bytes.Buffer
	set := flag.NewFlagSet("test", flag.ContinueOnError)
	set.SetOutput(&out)
	_, err := parseServerFlags(set, []string{"fixture", "-h"})
	if !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("help error = %v", err)
	}
	help := out.String()
	if !strings.HasPrefix(help, "Usage of fixture\n  -antigravity-login\n    Login to Antigravity using OAuth\n") ||
		!strings.Contains(help, "  -oauth-callback-port int\n    Override OAuth callback port (defaults to provider-specific port)\n") {
		t.Fatalf("unexpected help format: %q", help)
	}
	for _, hidden := range []string{"password", "login", "project_id"} {
		if set.Lookup(hidden) == nil || strings.Contains(help, "  -"+hidden) {
			t.Fatalf("flag %q should remain accepted and hidden", hidden)
		}
	}
}

func TestCredentialCommandPrecedence(t *testing.T) {
	// Compare the selected functions without executing a login or reading a file.
	providers := []struct {
		flag  string
		login func(*config.Config, *cmd.LoginOptions)
	}{
		{"--antigravity-login", cmd.DoAntigravityLogin},
		{"--codex-login", cmd.DoCodexLogin},
		{"--codex-device-login", cmd.DoCodexDeviceLogin},
		{"--claude-login", cmd.DoClaudeLogin},
		{"--google-ultra-login", cmd.DoGoogleUltraLogin},
		{"--kimi-login", cmd.DoKimiLogin},
		{"--copilot-login", cmd.DoCopilotLogin},
		{"--devin-login", cmd.DoDevinLogin},
		{"--meta-login", cmd.DoMetaLogin},
		{"--xai-login", cmd.DoXAILogin},
	}
	args := []string{"--tui", "--standalone"}
	for i := len(providers) - 1; i >= 0; i-- {
		provider := providers[i]
		args = append(args, provider.flag)
		opts := parseTestFlags(t, args...)
		if opts.credentials.login == nil || reflect.ValueOf(opts.credentials.login).Pointer() != reflect.ValueOf(provider.login).Pointer() {
			t.Fatalf("%s did not win over lower priority flags", provider.flag)
		}
	}
	opts := parseTestFlags(t, append(args, "--vertex-import=fixture", "--vertex-import-prefix=team")...)
	if opts.credentials.login != nil || opts.credentials.vertexImport != "fixture" || opts.credentials.vertexImportPrefix != "team" {
		t.Fatal("Vertex import must win over every login flag")
	}
}

// Exercise flag.ExitOnError in an isolated process. Every path exits before
// any store, updater or listening service can be started.
func TestServerCLIExitCodes(t *testing.T) {
	const helper = "CPA_TEST_SERVER_FLAGS"
	if os.Getenv(helper) == "1" {
		flag.CommandLine = flag.NewFlagSet("fixture", flag.ExitOnError)
		os.Args = append([]string{"fixture"}, os.Args[3:]...)
		main()
		return
	}
	for _, tc := range []struct {
		arg     string
		code    int
		message string
	}{
		{"--help", 0, "Usage of fixture"},
		{"--unknown-option", 2, "flag provided but not defined: -unknown-option"},
		{"--login", 1, "Gemini CLI login is no longer supported"},
		{"--project_id=deprecated", 1, "Gemini CLI --project_id is no longer supported"},
		{"--sentinel-solver-only", 0, "Sentinel solver stopped"},
		{"--config=missing.yaml", 0, "failed to load config: failed to read config file:"},
	} {
		t.Run(tc.arg, func(t *testing.T) {
			process := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestServerCLIExitCodes$", "--", tc.arg)
			process.Dir = t.TempDir()
			process.Env = []string{helper + "=1", "GOMAXPROCS=1"}
			output, err := process.CombinedOutput()
			if process.ProcessState == nil || process.ProcessState.ExitCode() != tc.code ||
				!bytes.Contains(output, []byte("CLIProxyAPI Version: ")) || !bytes.Contains(output, []byte(tc.message)) {
				t.Fatalf("unexpected exit, want %d and %q, got %v, %s", tc.code, tc.message, err, output)
			}
		})
	}
}
