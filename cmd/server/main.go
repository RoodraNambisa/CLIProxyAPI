// Package main provides the entry point for the CLI Proxy API server.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/joho/godotenv"
	configaccess "github.com/router-for-me/CLIProxyAPI/v6/internal/access/config_access"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/buildinfo"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/cmd"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/managementasset"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	_ "github.com/router-for-me/CLIProxyAPI/v6/internal/translator"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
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
	helps.EnableServerTransportPools()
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

	stores := readStoreSettings(os.LookupEnv, util.WritablePath(), wd)
	cloud := os.Getenv("DEPLOY") == "cloud"
	startup, errStartup := stores.loadConfig(wd, opts.configPath, cloud)
	if errStartup != nil {
		log.Error(errStartup)
		return
	}
	defer closeTokenStore(startup.tokens)

	standby := cloud && !cloudConfigReady(startup.path, startup.cfg.Port)
	credentials := opts.credentials
	oneShot := credentials.vertexImport != "" || credentials.login != nil
	if errPrepare := prepareRuntime(startup.cfg, standby || oneShot || opts.service.clientOnly()); errPrepare != nil {
		log.Error(errPrepare)
		return
	}

	loginOptions := &cmd.LoginOptions{NoBrowser: credentials.noBrowser, CallbackPort: credentials.callbackPort}
	if startup.tokens == nil {
		startup.tokens = sdkAuth.NewFileTokenStore()
	}
	sdkAuth.RegisterTokenStore(startup.tokens)
	configaccess.Register(&startup.cfg.SDKConfig)

	switch {
	case credentials.vertexImport != "":
		cmd.DoVertexImport(startup.cfg, credentials.vertexImport, credentials.vertexImportPrefix)
	case credentials.login != nil:
		credentials.login(startup.cfg, loginOptions)
	case standby:
		cmd.WaitForCloudDeploy()
	default:
		opts.service.run(startup.cfg, startup.path)
	}
}

func prepareRuntime(cfg *config.Config, skipLogging bool) error {
	usage.SetStatisticsEnabled(cfg.UsageStatisticsEnabled)
	coreauth.SetQuotaCooldownDisabled(cfg.DisableCooling)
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
	managementasset.SetCurrentConfig(cfg)
	return nil
}

func configureStartupLogging(cfg *config.Config, skip bool) error {
	// Configuring the process writer also starts an immediate retention pass.
	if skip {
		return nil
	}
	return logging.ConfigureLogOutput(cfg)
}
