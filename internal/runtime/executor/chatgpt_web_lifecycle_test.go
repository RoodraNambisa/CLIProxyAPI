package executor

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	sentinelcore "github.com/router-for-me/CLIProxyAPI/v6/internal/sentinel"
	"sync"
	"sync/atomic"
	"testing"
)

// Observe lifecycle calls only. No provider work is started.
type webRuntimeLifecycleProbe struct {
	helps.ChatGPTWebSentinelRuntime
	active, overlap  atomic.Bool
	started, release chan struct{}
	closes, updates  atomic.Int32
}

func (p *webRuntimeLifecycleProbe) Close() {
	if p.active.Load() {
		p.overlap.Store(true)
	}
	p.closes.Add(1)
}
func (p *webRuntimeLifecycleProbe) UpdateConfig(sentinelcore.RuntimeConfig) {
	if p.updates.Add(1) == 1 && p.started != nil {
		p.active.Store(true)
		defer p.active.Store(false)
		close(p.started)
		<-p.release
	}
}

func TestWebExecutorCloseOnceAndIgnoreLaterReloads(t *testing.T) {
	probe := &webRuntimeLifecycleProbe{}
	e := &ChatGPTWebExecutor{sentinelRuntime: probe, imageResources: helps.NewImageResources()}
	cfg := &config.Config{}
	e.cfg.Store(cfg)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() { _ = e.Close() })
	}
	wg.Wait()
	e.UpdateConfig(nil)
	if probe.closes.Load() != 1 || probe.updates.Load() != 0 || e.cfg.Load() != cfg {
		t.Fatalf("close calls=%d, late updates=%d, snapshot changed=%t", probe.closes.Load(), probe.updates.Load(), e.cfg.Load() != cfg)
	}
}

func TestWebExecutorWaitsForReloadBeforeReleasingResources(t *testing.T) {
	probe := &webRuntimeLifecycleProbe{started: make(chan struct{}), release: make(chan struct{})}
	e := &ChatGPTWebExecutor{sentinelRuntime: probe, imageResources: helps.NewImageResources()}
	reloaded := make(chan struct{})
	go func() { defer close(reloaded); e.UpdateConfig(nil) }()
	<-probe.started
	closing, done := make(chan struct{}), make(chan struct{})
	go func() { defer close(done); close(closing); _ = e.Close() }()
	<-closing
	close(probe.release)
	<-reloaded
	<-done
	if probe.overlap.Load() || probe.closes.Load() != 1 || probe.updates.Load() != 1 {
		t.Fatal("executor did not release exactly once after reconfiguration")
	}
}
