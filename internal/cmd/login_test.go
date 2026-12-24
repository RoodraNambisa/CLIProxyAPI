package cmd

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/claude"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestCommandProvidersAndModes(t *testing.T) {
	expected := map[string]string{
		"codex-login": "codex", "codex-device-login": "codex", "claude-login": "claude",
		"antigravity-login": "antigravity", "google-ultra-login": "google-ultra", "kimi-login": "kimi",
		"copilot-login": "copilot", "devin-login": "devin", "meta-login": "meta", "xai-login": "xai",
	}
	for _, c := range LoginCommands() {
		if expected[c.Flag] != c.authenticator.Provider() || c.Help == "" || c.label == "" {
			t.Fatalf("bad adapter %s", c.Flag)
		}
		delete(expected, c.Flag)
		opts := c.options(true, 12345)
		if !opts.NoBrowser || opts.CallbackPort != 12345 || (opts.Metadata["codex_login_mode"] == "device") != (c.Flag == "codex-device-login") {
			t.Fatal("mode drift", c.Flag)
		}
	}
	if len(expected) > 0 {
		t.Fatal("missing adapters", expected)
	}
}

type loginProbe struct {
	invoked int
}

func (p *loginProbe) Provider() string            { return "fixture" }
func (p *loginProbe) RefreshLead() *time.Duration { return nil }
func (p *loginProbe) Login(_ context.Context, _ *config.Config, _ *sdkAuth.LoginOptions) (*coreauth.Auth, error) {
	p.invoked++
	return &coreauth.Auth{ID: "fixture", Provider: "fixture"}, nil
}

type commandStore struct {
	coreauth.Store
	writes int
}

func (s *commandStore) Save(_ context.Context, _ *coreauth.Auth) (string, error) {
	s.writes++
	return "", nil
}

func TestCommandUsesCallerContextAndStore(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	auth := &loginProbe{}
	cmd := LoginCommand{authenticator: auth, label: "Example"}
	store := &commandStore{}
	if status := cmd.Run(ctx, &config.Config{}, store, true, 0); status != 130 || auth.invoked != 0 || store.writes != 0 {
		t.Fatal("cancelled command started login")
	}
	if status := cmd.Run(t.Context(), &config.Config{}, store, true, 0); status != 0 || auth.invoked != 1 || store.writes != 1 {
		t.Fatal("command did not use its injected store")
	}
}

func TestCommandPortConflictsPreserveExitCodes(t *testing.T) {
	cause := errors.New("fixture")
	c := LoginCommand{}
	if c.reportFailure("codex", codex.NewAuthenticationError(codex.ErrPortInUse, cause)) != codex.ErrPortInUse.Code {
		t.Error("Codex status")
	}
	if c.reportFailure("claude", claude.NewAuthenticationError(claude.ErrPortInUse, cause)) != claude.ErrPortInUse.Code {
		t.Error("Claude status")
	}
}
