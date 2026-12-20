package cliproxy

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/api"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func TestStartupWatcherStagesAndReadiness(t *testing.T) {
	failure := errors.New("fixture failure")
	for _, tt := range []struct {
		name string
		code string
		want []string
	}{
		{"create", "watcher_create_failed", []string{"create"}},
		{"start", "watcher_start_failed", []string{"create", "config", "start"}},
		{"sync", "watcher_initial_sync_failed", []string{"create", "config", "start", "sync"}},
		{"success", "", []string{"create", "config", "start", "sync"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := &Service{cfg: &config.Config{}, startupState: api.NewStartupState()}
			var events []string
			reach := func(name string) error {
				if s.startupState.Ready() {
					t.Fatal("routing opened before initial synchronization")
				}
				events = append(events, name)
				if tt.name == name {
					return failure
				}
				return nil
			}
			s.watcherFactory = func(_, _ string, _ func(*config.Config)) (*WatcherWrapper, error) {
				if err := reach("create"); err != nil {
					return nil, err
				}
				return &WatcherWrapper{
					setConfig:          func(*config.Config) { _ = reach("config") },
					start:              func(context.Context) error { return reach("start") },
					waitForAuthUpdates: func(context.Context) error { return reach("sync") },
				}, nil
			}
			t.Cleanup(func() {
				if s.watcherCancel != nil {
					s.watcherCancel()
				}
				if err := s.stopAuthUpdateQueue(context.Background()); err != nil {
					t.Error(err)
				}
			})
			code, err := s.syncStartupWatcher(t.Context(), 4)
			if !slices.Equal(events, tt.want) || code != tt.code || (tt.code == "") != (err == nil) || (err != nil && !errors.Is(err, failure)) {
				t.Fatalf("events=%v code=%s err=%v", events, code, err)
			}
			report := s.startupState.Snapshot()
			if report.Ready || len(report.Stages) != 1 || report.Stages[0].CompletedAt == nil || report.Stages[0].SafeErrorCode != tt.code {
				t.Fatalf("bad stage: %+v", report)
			}
			if code == "" {
				if report.Stages[0].Processed != 4 || len(report.Issues) != 0 {
					t.Fatalf("unexpected successful report: %+v", report)
				}
			} else if len(report.Issues) != 1 || report.Issues[0].Code != code || report.Issues[0].Severity != "error" {
				t.Fatalf("unexpected failure report: %+v", report)
			}
		})
	}
}
