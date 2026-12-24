package cmd

import (
	"context"
	"errors"
	"fmt"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/claude"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/googleultra"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/constant"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

// LoginCommand is the command-line adapter. The SDK owns the provider
// protocol and persistence. The executable owns signals and process exit.
type LoginCommand struct {
	Flag, Help    string
	label         string
	authenticator sdkAuth.Authenticator
	showAccount   bool
	codexDevice   bool
}

// LoginCommands returns fresh adapters in historical flag precedence order.
func LoginCommands() []LoginCommand {
	return []LoginCommand{
		{Flag: "antigravity-login", Help: "Login to Antigravity using OAuth", label: "Antigravity", authenticator: sdkAuth.NewAntigravityAuthenticator(), showAccount: true},
		{Flag: "codex-login", Help: "Login to Codex using OAuth", label: "Codex", authenticator: sdkAuth.NewCodexAuthenticator()},
		{Flag: "codex-device-login", Help: "Login to Codex using device code flow", label: "Codex device", authenticator: sdkAuth.NewCodexAuthenticator(), codexDevice: true},
		{Flag: "claude-login", Help: "Login to Claude using OAuth", label: "Claude", authenticator: sdkAuth.NewClaudeAuthenticator()},
		{Flag: "google-ultra-login", Help: "Login to Google AI Ultra using OAuth", label: "Google AI Ultra", authenticator: sdkAuth.NewGoogleUltraAuthenticator()},
		{Flag: "kimi-login", Help: "Login to Kimi using OAuth", label: "Kimi", authenticator: sdkAuth.NewKimiAuthenticator(), showAccount: true},
		{Flag: "copilot-login", Help: "Login to GitHub Copilot using device OAuth", label: "Copilot", authenticator: sdkAuth.CopilotAuthenticator{}},
		{Flag: "devin-login", Help: "Login to Devin using OAuth", label: "Devin", authenticator: sdkAuth.NewDevinAuthenticator(), showAccount: true},
		{Flag: "meta-login", Help: "Login to Meta Muse using device OAuth", label: "Meta", authenticator: sdkAuth.NewMetaAuthenticator(), showAccount: true},
		{Flag: "xai-login", Help: "Login to xAI using OAuth", label: "xAI", authenticator: sdkAuth.NewXAIAuthenticator(), showAccount: true},
	}
}

func (c LoginCommand) options(noBrowser bool, callbackPort int) *sdkAuth.LoginOptions {
	opts := &sdkAuth.LoginOptions{NoBrowser: noBrowser, CallbackPort: callbackPort, Prompt: defaultProjectPrompt(), Metadata: map[string]string{}}
	if c.codexDevice {
		opts.Metadata["codex_login_mode"] = "device"
	}
	return opts
}

// Run preserves the command's existing output and port-conflict exit codes.
func (c LoginCommand) Run(ctx context.Context, cfg *config.Config, store coreauth.Store, noBrowser bool, callbackPort int) int {
	provider := c.authenticator.Provider()
	if provider == constant.GoogleUltra {
		if _, err := googleultra.ResolveClientSettings(cfg); err != nil {
			fmt.Printf("Google AI Ultra login is disabled: %v\n", err)
			log.Warnf("Google AI Ultra login is disabled: %v", err)
			return 0
		}
	}
	manager := sdkAuth.NewManager(store, c.authenticator)
	record, path, err := manager.Login(ctx, provider, cfg, c.options(noBrowser, callbackPort))
	if err != nil {
		if ctx.Err() != nil {
			log.Info("Authentication cancelled")
			return 130
		}
		return c.reportFailure(provider, err)
	}
	if path != "" {
		fmt.Printf("Authentication saved to %s\n", path)
	}
	if c.showAccount && record != nil && record.Label != "" {
		fmt.Printf("Authenticated as %s\n", record.Label)
	}
	fmt.Printf("%s authentication successful!\n", c.label)
	return 0
}

func (c LoginCommand) reportFailure(provider string, err error) int {
	switch provider {
	case "codex":
		if specific, ok := errors.AsType[*codex.AuthenticationError](err); ok {
			log.Error(codex.GetUserFriendlyMessage(specific))
			if specific.Type == codex.ErrPortInUse.Type {
				return codex.ErrPortInUse.Code
			}
			return 0
		}
		fmt.Printf("%s authentication failed: %v\n", c.label, err)
	case "claude":
		if specific, ok := errors.AsType[*claude.AuthenticationError](err); ok {
			log.Error(claude.GetUserFriendlyMessage(specific))
			if specific.Type == claude.ErrPortInUse.Type {
				return claude.ErrPortInUse.Code
			}
			return 0
		}
		fmt.Printf("%s authentication failed: %v\n", c.label, err)
	case copilot.Provider:
		log.Error("Copilot authentication failed")
	default:
		log.Errorf("%s authentication failed: %v", c.label, err)
	}
	return 0
}
