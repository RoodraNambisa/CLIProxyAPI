package main

import (
	"errors"
	"flag"
	"fmt"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/cmd"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

type cliOptions struct {
	configPath         string
	sentinelSolverOnly bool
	service            serviceOptions
	credentials        credentialCommand
}

type credentialCommand struct {
	vertexImport       string
	vertexImportPrefix string
	noBrowser          bool
	callbackPort       int
	login              func(*config.Config, *cmd.LoginOptions)
}

// Use the process flag set in main so help and invalid flags keep flag's
// existing exit behavior. Tests can parse a separate set without running a command.
func parseServerFlags(flags *flag.FlagSet, argv []string) (cliOptions, error) {
	var opts cliOptions
	credentials := &opts.credentials
	codexLogin := flags.Bool("codex-login", false, "Login to Codex using OAuth")
	codexDeviceLogin := flags.Bool("codex-device-login", false, "Login to Codex using device code flow")
	claudeLogin := flags.Bool("claude-login", false, "Login to Claude using OAuth")
	flags.BoolVar(&credentials.noBrowser, "no-browser", false, "Don't open browser automatically for OAuth")
	flags.IntVar(&credentials.callbackPort, "oauth-callback-port", 0, "Override OAuth callback port (defaults to provider-specific port)")
	antigravityLogin := flags.Bool("antigravity-login", false, "Login to Antigravity using OAuth")
	googleUltraLogin := flags.Bool("google-ultra-login", false, "Login to Google AI Ultra using OAuth")
	kimiLogin := flags.Bool("kimi-login", false, "Login to Kimi using OAuth")
	copilotLogin := flags.Bool("copilot-login", false, "Login to GitHub Copilot using device OAuth")
	devinLogin := flags.Bool("devin-login", false, "Login to Devin using OAuth")
	metaLogin := flags.Bool("meta-login", false, "Login to Meta Muse using device OAuth")
	xaiLogin := flags.Bool("xai-login", false, "Login to xAI using OAuth")
	flags.StringVar(&opts.configPath, "config", DefaultConfigPath, "Configure File Path")
	flags.StringVar(&credentials.vertexImport, "vertex-import", "", "Import Vertex service account key JSON file")
	flags.StringVar(&credentials.vertexImportPrefix, "vertex-import-prefix", "", "Prefix for Vertex model namespacing (use with -vertex-import)")
	flags.StringVar(&opts.service.password, "password", "", "")
	flags.BoolVar(&opts.service.tui, "tui", false, "Start with terminal management UI")
	flags.BoolVar(&opts.service.standalone, "standalone", false, "In TUI mode, start an embedded local server")
	flags.BoolVar(&opts.service.localModel, "local-model", false, "Use embedded model catalogs unless a source is explicitly configured")
	flags.BoolVar(&opts.sentinelSolverOnly, "sentinel-solver-only", false, "Run only Sentinel computation and lightweight management")
	flags.Bool("login", false, "Deprecated Gemini CLI login flag")
	flags.String("project_id", "", "Deprecated Gemini CLI project flag")
	flags.Usage = func() { printServerUsage(flags, argv[0]) }

	if err := flags.Parse(argv[1:]); err != nil {
		return cliOptions{}, err
	}
	if err := deprecatedGeminiCLIFlagsError(flags); err != nil {
		return cliOptions{}, err
	}

	// Import takes precedence over all logins. Multiple login flags use the
	// historical provider priority, independent of their command-line order.
	if credentials.vertexImport != "" {
		return opts, nil
	}
	switch {
	case *antigravityLogin:
		credentials.login = cmd.DoAntigravityLogin
	case *codexLogin:
		credentials.login = cmd.DoCodexLogin
	case *codexDeviceLogin:
		credentials.login = cmd.DoCodexDeviceLogin
	case *claudeLogin:
		credentials.login = cmd.DoClaudeLogin
	case *googleUltraLogin:
		credentials.login = cmd.DoGoogleUltraLogin
	case *kimiLogin:
		credentials.login = cmd.DoKimiLogin
	case *copilotLogin:
		credentials.login = cmd.DoCopilotLogin
	case *devinLogin:
		credentials.login = cmd.DoDevinLogin
	case *metaLogin:
		credentials.login = cmd.DoMetaLogin
	case *xaiLogin:
		credentials.login = cmd.DoXAILogin
	}
	return opts, nil
}

func printServerUsage(flags *flag.FlagSet, program string) {
	out := flags.Output()
	_, _ = fmt.Fprintf(out, "Usage of %s\n", program)
	flags.VisitAll(func(f *flag.Flag) {
		if f.Name == "password" || f.Name == "login" || f.Name == "project_id" {
			return
		}
		s := fmt.Sprintf("  -%s", f.Name)
		name, usage := flag.UnquoteUsage(f)
		if name != "" {
			s += " " + name
		}
		if len(s) <= 4 {
			s += "\t"
		} else {
			s += "\n    "
		}
		s += usage
		if f.DefValue != "" && f.DefValue != "false" && f.DefValue != "0" {
			s += fmt.Sprintf(" (default %s)", f.DefValue)
		}
		_, _ = fmt.Fprint(out, s+"\n")
	})
}

func deprecatedGeminiCLIFlagsError(flagSet *flag.FlagSet) error {
	var errDeprecated error
	flagSet.Visit(func(parsedFlag *flag.Flag) {
		if errDeprecated != nil {
			return
		}
		switch parsedFlag.Name {
		case "login":
			if strings.EqualFold(strings.TrimSpace(parsedFlag.Value.String()), "true") {
				errDeprecated = errors.New("Gemini CLI login is no longer supported")
			}
		case "project_id":
			if strings.TrimSpace(parsedFlag.Value.String()) != "" {
				errDeprecated = errors.New("Gemini CLI --project_id is no longer supported")
			}
		}
	})
	return errDeprecated
}
