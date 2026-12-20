package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/cmd"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/managementasset"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/misc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/tui"
	log "github.com/sirupsen/logrus"
)

type serviceOptions struct {
	password   string
	tui        bool
	standalone bool
	localModel bool
}

func (opts serviceOptions) clientOnly() bool {
	return opts.tui && !opts.standalone
}

func (opts serviceOptions) run(cfg *config.Config, configPath string) {
	if opts.clientOnly() {
		if err := tui.RunWithAccessPath(cfg.Port, opts.password, cfg.RemoteManagement.AccessPath, nil, os.Stdout); err != nil {
			fmt.Fprintf(os.Stderr, "TUI error: %v\n", err)
		}
		return
	}

	// Both foreground and embedded servers refresh explicitly configured
	// catalog sources, even when built-in remote discovery is disabled.
	ctx, stopUpdaters := context.WithCancel(context.Background())
	defer stopUpdaters()
	registry.ConfigureModelCatalogs(cfg.Models, cfg.ProxyURL, opts.localModel)
	if !shouldStartModelsUpdater(opts.localModel, opts.tui, opts.standalone) {
		log.Info("Local model mode: only explicitly configured catalog sources will refresh")
	}
	registry.StartModelsUpdater(ctx)
	registry.StartDevinModelsUpdater(ctx)
	managementasset.StartAutoUpdater(ctx, configPath)
	misc.StartAntigravityVersionUpdater(ctx)

	if opts.tui {
		runStandaloneTUI(cfg, configPath, opts.password)
		return
	}
	cmd.StartService(cfg, configPath, opts.password)
}

func shouldStartModelsUpdater(localModel, tuiMode, standalone bool) bool {
	return !localModel && (!tuiMode || standalone)
}

func runStandaloneTUI(cfg *config.Config, configPath, password string) {
	hook := tui.NewLogHook(2000)
	hook.SetFormatter(&logging.LogFormatter{})
	logger := log.StandardLogger()
	logger.AddHook(hook)
	defer removeTUIHook(logger, hook)
	output, restoreIO := redirectEmbeddedOutput(logger)

	if password == "" {
		password = fmt.Sprintf("tui-%d-%d", os.Getpid(), time.Now().UnixNano())
	}
	cancel, done, result := cmd.StartServiceBackground(cfg, configPath, password)
	service := embeddedService{cancel: cancel, done: done, result: result}
	client := tui.NewClientWithAccessPath(cfg.Port, password, cfg.RemoteManagement.AccessPath)
	ready := waitForEmbeddedServer(done, func() bool {
		_, err := client.GetConfig()
		return err == nil
	}, time.Sleep)

	var errRun error
	if ready {
		errRun = tui.RunWithAccessPath(cfg.Port, password, cfg.RemoteManagement.AccessPath, hook, output)
	}
	restoreIO()
	service.finish(ready, errRun, os.Stderr)
}

// The TUI renders on the original stdout while background output is suppressed.
func redirectEmbeddedOutput(logger *log.Logger) (*os.File, func()) {
	stdout, stderr, logOutput := os.Stdout, os.Stderr, logger.Out
	logger.SetOutput(io.Discard)
	devNull, err := os.Open(os.DevNull)
	if err == nil {
		os.Stdout, os.Stderr = devNull, devNull
	}
	return stdout, func() {
		os.Stdout, os.Stderr = stdout, stderr
		logger.SetOutput(logOutput)
		if devNull != nil {
			if errClose := devNull.Close(); errClose != nil {
				logger.WithError(errClose).Warn("failed to close embedded output")
			}
		}
	}
}

// Replace the hook slices after shutdown. Logrus may still be reading a
// snapshot of the old slices while it dispatches an earlier log entry.
func removeTUIHook(logger *log.Logger, hook *tui.LogHook) {
	remaining := make(log.LevelHooks, len(logger.Hooks))
	for level, hooks := range logger.Hooks {
		for _, current := range hooks {
			if current != hook {
				remaining[level] = append(remaining[level], current)
			}
		}
	}
	logger.ReplaceHooks(remaining)
}

func waitForEmbeddedServer(done <-chan struct{}, probe func() bool, sleep func(time.Duration)) bool {
	backoff := 100 * time.Millisecond
	for range 30 {
		select {
		case <-done:
			return false
		default:
		}
		if probe() {
			return true
		}
		sleep(backoff)
		if backoff < time.Second {
			backoff = time.Duration(float64(backoff) * 1.5)
		}
	}
	return false
}

type embeddedService struct {
	cancel func()
	done   <-chan struct{}
	result <-chan error
}

// Report a TUI failure before shutdown. A failed readiness probe instead
// needs the service's final result, which is available once done closes.
func (service embeddedService) finish(ready bool, errRun error, stderr io.Writer) {
	if errRun != nil {
		fmt.Fprintf(stderr, "TUI error: %v\n", errRun)
	}
	service.cancel()
	<-service.done
	if ready {
		return
	}
	if errService := <-service.result; errService != nil && !errors.Is(errService, context.Canceled) {
		fmt.Fprintf(stderr, "TUI error: %v\n", errService)
	} else {
		fmt.Fprintln(stderr, "TUI error: embedded server is not ready")
	}
}
