// Package main provides the entry point for the CLI Proxy API server.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/joho/godotenv"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/buildinfo"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/cmd"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	_ "github.com/router-for-me/CLIProxyAPI/v6/internal/translator"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	log "github.com/sirupsen/logrus"
)

var (
	Version           = "dev"
	Commit            = "none"
	BuildDate         = "unknown"
	DefaultConfigPath = ""
)

func init() {
	logging.SetupBaseLogger()
	buildinfo.Configure(Version, Commit, BuildDate)
}

func main() {
	fmt.Printf("CLIProxyAPI Version: %s, Commit: %s, BuiltAt: %s\n", buildinfo.Version, buildinfo.Commit, buildinfo.BuildDate)

	opts, err := parseServerFlags(flag.CommandLine, os.Args)
	if err != nil {
		log.Error(err)
		os.Exit(1)
	}
	wd, errWorkDir := os.Getwd()
	if errWorkDir != nil {
		log.Errorf("failed to get working directory: %v", errWorkDir)
		return
	}
	if opts.checkConfig {
		if opts.configPath == "" {
			opts.configPath = resolveDefaultConfigPath(wd)
		}
		// Keep startup diagnostics (which can contain input values) out of
		// the read-only command. Only this standalone process changes logs.
		log.SetOutput(io.Discard)
		os.Exit(checkLocalConfig(opts.configPath, os.Stdout, os.Stderr))
	}
	helps.EnableServerTransportPools()
	if errLoad := godotenv.Load(filepath.Join(wd, ".env")); errLoad != nil && !errors.Is(errLoad, os.ErrNotExist) {
		log.WithError(errLoad).Warn("failed to load .env file")
	}

	// Solver-only startup uses the local configuration and its own lifecycle.
	if opts.sentinelSolverOnly {
		if opts.configPath == "" {
			opts.configPath = resolveDefaultConfigPath(wd)
		}
		if errRun := runSentinelSolverOnly(opts.configPath, opts.service.password); errRun != nil {
			log.WithError(errRun).Error("Sentinel solver stopped")
		}
		return
	}

	if code := runCommand(opts, wd); code != 0 {
		os.Exit(code)
	}
}

func runCommand(opts cliOptions, wd string) int {
	stores := readStoreSettings(os.LookupEnv, util.WritablePath(), wd)
	cloud := os.Getenv("DEPLOY") == "cloud"
	startup, errStartup := stores.loadConfig(wd, opts.configPath, cloud)
	if errStartup != nil {
		log.Error(errStartup)
		return 0
	}
	defer closeTokenStore(startup.tokens)

	standby := cloud && !cloudConfigReady(startup.path, startup.cfg.Port)
	credentials := opts.credentials
	oneShot := credentials.vertexImport != "" || credentials.login != nil
	if errPrepare := prepareRuntime(startup.cfg, standby || oneShot || opts.service.clientOnly()); errPrepare != nil {
		log.Error(errPrepare)
		return 0
	}

	if startup.tokens == nil {
		startup.tokens = sdkAuth.NewFileTokenStore()
	}
	if oneShot {
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		if credentials.vertexImport != "" {
			cmd.DoVertexImport(ctx, startup.tokens, startup.cfg, credentials.vertexImport, credentials.vertexImportPrefix)
			if ctx.Err() != nil {
				return 130
			}
			return 0
		}
		return credentials.login.Run(ctx, startup.cfg, startup.tokens, credentials.noBrowser, credentials.callbackPort)
	}
	sdkAuth.RegisterTokenStore(startup.tokens)
	if standby {
		cmd.WaitForCloudDeploy()
	} else {
		opts.service.run(startup.cfg, startup.path)
	}
	return 0
}

func prepareRuntime(cfg *config.Config, skipLogging bool) error {
	if err := configureStartupLogging(cfg, skipLogging); err != nil {
		return fmt.Errorf("failed to configure log output: %w", err)
	}
	log.Infof("CLIProxyAPI Version: %s, Commit: %s, BuiltAt: %s", buildinfo.Version, buildinfo.Commit, buildinfo.BuildDate)
	util.SetLogLevel(cfg)

	authDir, err := util.ResolveAuthDir(cfg.AuthDir)
	if err != nil {
		return fmt.Errorf("failed to resolve auth directory: %w", err)
	}
	cfg.AuthDir = authDir
	return nil
}

func configureStartupLogging(cfg *config.Config, skip bool) error {
	// Configuring the process writer also starts an immediate retention pass.
	if skip {
		return nil
	}
	return logging.ConfigureLogOutput(cfg)
}
