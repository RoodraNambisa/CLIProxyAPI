package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestListenerShutdownRejectsLatePolicy(t *testing.T) {
	s := newTestServer(t)
	cfg := cloneReloadBaseline(t, s)
	cfg.WebsocketAuth = !s.wsAuthEnabled.Load()
	commit, err := s.StageClients(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	commit()
	if s.wsAuthEnabled.Load() == cfg.WebsocketAuth {
		t.Error("late commit changed a stopped gateway")
	}
	if err := s.UpdateClients(cfg); err == nil {
		t.Error("stopped listener accepted a reload")
	}
	if _, _, err := s.StartListening(); err == nil {
		t.Error("stopped listener reported readiness")
	}
}

func TestListenerShutdownCallerCanStopWaiting(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { close(entered); <-release; w.WriteHeader(http.StatusOK) }))
	defer ts.Close()
	s := &Server{server: ts.Config, cfg: &config.Config{ShutdownTimeoutSeconds: 2}}
	request := make(chan int, 1)
	go func() {
		resp, err := ts.Client().Get(ts.URL)
		if err != nil {
			request <- 0
			return
		}
		resp.Body.Close()
		request <- resp.StatusCode
	}()
	<-entered
	done := make(chan error, 1)
	// Signal the shutdown callback before checking the second wait.
	ready := make(chan struct{}, 2)
	s.server.RegisterOnShutdown(func() { ready <- struct{}{} })
	go func() { done <- s.Stop(t.Context()) }()
	<-ready
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.Stop(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled caller: %v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	select {
	case status := <-request:
		if status != http.StatusOK {
			t.Errorf("second caller interrupted first drain, response %d", status)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("request failed to drain")
	}
	if len(ready) > 0 {
		t.Error("listener stopped twice")
	}
}

func TestListenerDrainBudgetFollowsSuccessfulReload(t *testing.T) {
	cfg := &config.Config{}
	cfg.SentinelSolver.Enabled = true
	cfg.SentinelSolver.APIKeys = []string{"fixture"}
	cfg.SentinelSolver.DrainTimeoutSeconds = new(47)
	s, err := NewSentinelOnlyServer(cfg, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Stop(t.Context()) }()
	if got := s.ListenerDrainTimeout(); got != 77*time.Second {
		t.Fatalf("initial budget %v", got)
	}
	cfg.ShutdownTimeoutSeconds = 11
	cfg.SentinelSolver.DrainTimeoutSeconds = new(4)
	if err := s.UpdateClients(cfg); err != nil {
		t.Fatal(err)
	}
	if got := s.ListenerDrainTimeout(); got != 15*time.Second {
		t.Fatalf("applied budget %v", got)
	}
	cfg.SentinelSolver.DrainTimeoutSeconds = new(-1)
	if err := s.UpdateClients(cfg); err == nil {
		t.Fatal("accepted negative timeout")
	}
	if got := s.ListenerDrainTimeout(); got != 15*time.Second {
		t.Fatalf("rejected settings changed budget %v", got)
	}
}
