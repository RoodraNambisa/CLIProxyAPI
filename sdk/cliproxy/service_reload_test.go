package cliproxy

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/api"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
)

type retentionObserver struct {
	logging.RequestLogger
	limits []int
}

func (l *retentionObserver) SetErrorLogsMaxFiles(limit int) {
	l.limits = append(l.limits, limit)
}

func TestApplyRuntimeConfigCommitsLogRetentionAfterCredentialSync(t *testing.T) {
	base := t.TempDir()
	t.Setenv("WRITABLE_PATH", base)
	dir := filepath.Join(base, "logs")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	request := filepath.Join(dir, "v1-responses-2026-12-10T120000-deadbeef.log")
	rotation := filepath.Join(dir, "main.log.1")
	expired := filepath.Join(dir, "main.log.2")
	for _, file := range []struct {
		path, content string
		days          int
	}{
		{request, "=== REQUEST INFO ===\nURL: /v1/responses\n", 3},
		{rotation, "recent", 3},
		{expired, "expired", 7},
	} {
		if err := os.WriteFile(file.path, []byte(file.content), 0o600); err != nil {
			t.Fatal(err)
		}
		old := time.Now().AddDate(0, 0, -file.days)
		if err := os.Chtimes(file.path, old, old); err != nil {
			t.Fatal(err)
		}
	}

	cfg := &config.Config{AuthDir: base, ErrorLogsMaxFiles: 10}
	cfg.RemoteManagement.DisableControlPanel = true
	observer := &retentionObserver{}
	server := api.NewServer(cfg, nil, nil, filepath.Join(base, "config.yaml"),
		api.WithRequestLoggerFactory(func(*config.Config, string) logging.RequestLogger { return observer }))
	t.Cleanup(func() {
		if err := server.UpdateClients(cfg); err != nil {
			t.Error(err)
		}
		if err := server.Stop(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})

	failure := errors.New("credential sync failed")
	calls := 0
	service := &Service{cfg: cfg, server: server, watcher: &WatcherWrapper{
		refreshConfiguredAuths: func(context.Context) error {
			calls++
			if len(observer.limits) != 0 {
				t.Errorf("error limit published before credential sync: %v", observer.limits)
			}
			if calls == 1 {
				return failure
			}
			return nil
		},
	}}
	next := *cfg
	next.CodexKey = []config.CodexKey{{APIKey: "fixture"}}
	next.RequestLogRetention.Days = 1
	next.LogsRetentionDays = 5
	next.ErrorLogsMaxFiles = 1
	if result, err := service.ApplyRuntimeConfig(t.Context(), &next); !errors.Is(err, failure) || result.Applied || calls != 2 {
		t.Fatalf("failed update = %+v, %v, sync calls = %d", result, err, calls)
	}
	for _, path := range []string{request, expired} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("failed update removed history: %v", err)
		}
	}
	if result, err := service.ApplyRuntimeConfig(t.Context(), &next); err != nil || !result.Applied || result.Deduplicated || calls != 3 {
		t.Fatalf("retry = %+v, %v, sync calls = %d", result, err, calls)
	}
	if result, err := service.ApplyRuntimeConfig(t.Context(), &next); err != nil || !result.Deduplicated || calls != 3 {
		t.Fatalf("duplicate = %+v, %v, sync calls = %d", result, err, calls)
	}
	if !slices.Equal(observer.limits, []int{1}) {
		t.Fatalf("published limits = %v, want [1]", observer.limits)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		_, requestErr := os.Stat(request)
		_, rotationErr := os.Stat(expired)
		if os.IsNotExist(requestErr) && os.IsNotExist(rotationErr) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("successful retry did not apply retention: request = %v, rotation = %v", requestErr, rotationErr)
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := os.Stat(rotation); err != nil {
		t.Fatalf("request retention removed a main log: %v", err)
	}
}
