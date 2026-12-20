package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/tui"
	log "github.com/sirupsen/logrus"
)

func TestEmbeddedReadiness(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		readyAt, stopAt, probes, waits int
		ready                          bool
	}{
		{"already stopped", 1, 0, 0, 0, false},
		{"immediately ready", 1, -1, 1, 0, true},
		{"ready after retries", 4, -1, 4, 3, true},
		{"stopped between probes", 4, 2, 2, 2, false},
		{"last probe succeeds", 30, -1, 30, 29, true},
		{"exhausted", 31, -1, 30, 30, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			done := make(chan struct{})
			if tc.stopAt == 0 {
				close(done)
			}
			probes := 0
			var waits []time.Duration
			ready := waitForEmbeddedServer(done, func() bool {
				probes++
				return probes == tc.readyAt
			}, func(delay time.Duration) {
				waits = append(waits, delay)
				if len(waits) == tc.stopAt {
					close(done)
				}
			})
			if ready != tc.ready || probes != tc.probes || len(waits) != tc.waits {
				t.Fatalf("ready=%t probes=%d waits=%d", ready, probes, len(waits))
			}
			// The last multiplication takes the interval just past one second.
			intervals := []time.Duration{100000, 150000, 225000, 337500, 506250, 759375}
			for i, delay := range waits {
				want := 1139062500 * time.Nanosecond
				if i < len(intervals) {
					want = intervals[i] * time.Microsecond
				}
				if delay != want {
					t.Fatalf("wait %d: %s, want %s", i, delay, want)
				}
			}
		})
	}
}

func TestEmbeddedShutdownOrder(t *testing.T) {
	for _, tc := range []struct {
		name              string
		ready             bool
		uiErr, serviceErr error
		want              string
	}{
		{"success", true, nil, nil, "cancel\n"},
		{"ui failed", true, errors.New("terminal"), errors.New("ignored"), "TUI error: terminal\ncancel\n"},
		{"startup failed", false, nil, errors.New("bind"), "cancel\nTUI error: bind\n"},
		{"stopped", false, nil, nil, "cancel\nTUI error: embedded server is not ready\n"},
		{"cancelled", false, nil, fmt.Errorf("stopped: %w", context.Canceled), "cancel\nTUI error: embedded server is not ready\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			done := make(chan struct{})
			result := make(chan error, 1)
			var trace bytes.Buffer
			service := embeddedService{
				cancel: func() {
					trace.WriteString("cancel\n")
					result <- tc.serviceErr
					close(result)
					close(done)
				},
				done:   done,
				result: result,
			}
			service.finish(tc.ready, tc.uiErr, &trace)
			if trace.String() != tc.want || (len(result) == 1) != tc.ready {
				t.Fatalf("shutdown trace %q, unread results %d", trace.String(), len(result))
			}
		})
	}
}

func TestEmbeddedOutputAndHookLifetime(t *testing.T) {
	logger := log.New()
	var buf bytes.Buffer
	logger.SetOutput(&buf)
	before, active, after := tui.NewLogHook(1), tui.NewLogHook(1), tui.NewLogHook(1)
	logger.AddHook(before)
	logger.AddHook(active)
	originalOut, originalErr := os.Stdout, os.Stderr
	output, restore := redirectEmbeddedOutput(logger)
	sink := os.Stdout
	redirected := sink != originalOut && sink == os.Stderr && logger.Out == io.Discard
	restore()
	if !redirected || output != originalOut || os.Stdout != originalOut || os.Stderr != originalErr || logger.Out != &buf {
		t.Fatal("embedded output was not isolated and restored")
	}
	if _, err := sink.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("expected closed sink after restoration, got %v", err)
	}
	logger.AddHook(after)
	removeTUIHook(logger, active)
	for _, level := range log.AllLevels {
		if !slices.Equal(logger.Hooks[level], []log.Hook{before, after}) {
			t.Fatalf("unrelated hooks changed at level %v", level)
		}
	}
}
