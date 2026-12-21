package cliproxy

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	internalusage "github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	log "github.com/sirupsen/logrus"
)

func TestEmbeddedLogRetentionFollowsEffectivePolicy(t *testing.T) {
	root := t.TempDir()
	t.Setenv("WRITABLE_PATH", root)
	t.Setenv("MANAGEMENT_PASSWORD", "")
	dir := filepath.Join(root, "logs")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	fixture := func(name string, days int) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte("=== REQUEST INFO ===\nURL: /v1/responses\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		at := time.Now().AddDate(0, 0, -days)
		if err := os.Chtimes(path, at, at); err != nil {
			t.Fatal(err)
		}
		return path
	}
	request := fixture("v1-responses-2026-12-10T120000-deadbeef.log", 3)
	rotation := fixture("main.log.1", 3)
	expired := fixture("main.log.2", 8)
	main := fixture("main.log", 8)
	waitRemoved := func(path string) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for {
			_, err := os.Stat(path)
			if os.IsNotExist(err) {
				return
			}
			if err != nil || time.Now().After(deadline) {
				t.Fatalf("retention missed %s: %v", filepath.Base(path), err)
			}
			time.Sleep(time.Millisecond)
		}
	}
	previous := log.StandardLogger().Out
	log.SetOutput(io.Discard)
	t.Cleanup(func() { log.SetOutput(previous) })
	cfg := &config.Config{Host: "127.0.0.1", AuthDir: root, LoggingToFile: true}
	cfg.RemoteManagement.DisableControlPanel = true
	s := &Service{
		cfg:          cfg,
		configPath:   filepath.Join(root, "config.yaml"),
		usageRuntime: internalusage.NewRuntime(internalusage.NewRequestStatistics()),
		hooks: Hooks{OnBeforeStart: func(cfg *config.Config) {
			cfg.RequestLogRetention.Days = 1
			cfg.LogsRetentionDays = 5
		}},
	}
	if err := s.prepareAPIServer(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.server.Stop(context.Background()); err != nil {
			t.Error(err)
		}
		if err := s.wsGateway.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := s.startAPIListener(); err != nil {
		t.Fatal(err)
	}
	waitRemoved(request)
	waitRemoved(expired)
	for _, path := range []string{main, rotation} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("unexpected removal: %v", err)
		}
	}
	next := *cfg
	next.LogsRetentionDays = 2
	commit, err := s.server.StageClients(&next)
	if err != nil || commit == nil {
		t.Fatalf("stage retention: %v", err)
	}
	if _, err := os.Stat(rotation); err != nil {
		t.Fatal("cleanup started before commit")
	}
	commit()
	waitRemoved(rotation)
	if log.StandardLogger().Out != io.Discard {
		t.Fatal("embedded retention replaced the host logger")
	}
	if err := s.server.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := <-s.serverErr; err != nil {
		t.Fatal(err)
	}
}
