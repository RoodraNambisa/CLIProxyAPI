package registry

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
)

func TestModelRefreshSourceRetainsOnlyPendingProviderNames(t *testing.T) {
	var source refreshSource
	source.notify([]string{" codex ", "Claude"})
	source.notify([]string{"codex", "devin"})
	var calls [][]string
	sub := source.subscription(func(_ context.Context, providers []string) { calls = append(calls, providers) })
	sub.Start()
	sub.Start()
	if len(calls) != 1 || !slices.Equal(calls[0], []string{"codex", "claude", "devin"}) {
		t.Fatalf("pending providers %v", calls)
	}
	sub.Stop()
	sub.Start()
	source.notify([]string{"gemini"})
	sub.Stop()
	if len(calls) != 1 || len(source.listeners) != 0 || !slices.Equal(source.pending, []string{"gemini"}) {
		t.Fatal("closed subscription resumed listening")
	}
}

func TestModelRefreshShutdownJoinsOnlyItsCallback(t *testing.T) {
	var source refreshSource
	started := make(chan struct{})
	finished := make(chan struct{})
	var slowCalls, fastCalls atomic.Int32
	slow := source.subscription(func(ctx context.Context, providers []string) {
		if slowCalls.Add(1) != 1 {
			t.Error("callback on retired handle")
			return
		}
		providers[0] = "local-edit"
		close(started)
		<-ctx.Done()
		close(finished)
	})
	fast := source.subscription(func(_ context.Context, providers []string) {
		if !slices.Equal(providers, []string{"codex"}) {
			t.Errorf("unexpected provider list %v", providers)
		}
		fastCalls.Add(1)
	})
	slow.Start()
	fast.Start()
	t.Cleanup(slow.Stop)
	t.Cleanup(fast.Stop)
	input := []string{"codex"}
	var workers sync.WaitGroup
	workers.Go(func() { source.notify(input) })
	<-started
	slow.Stop()
	select {
	case <-finished:
	default:
		t.Fatal("Stop returned before the callback retired")
	}
	workers.Wait()
	if input[0] != "codex" {
		t.Fatal("callback modified the publisher's data")
	}
	slow.deliver(input)
	source.notify(input)
	if fastCalls.Load() != 2 || slowCalls.Load() != 1 {
		t.Fatal("lost a notification or woke a retired service")
	}
}

func TestModelRefreshStartStopRace(t *testing.T) {
	for range 50 {
		var source refreshSource
		var calls atomic.Int32
		sub := source.subscription(func(context.Context, []string) { calls.Add(1) })
		var wg sync.WaitGroup
		wg.Go(sub.Start)
		wg.Go(func() { source.notify([]string{"codex"}) })
		wg.Go(sub.Stop)
		wg.Wait()
		if len(source.listeners) != 0 || calls.Load() > 1 {
			t.Fatal("activation survived shutdown or duplicated a notification")
		}
	}
}
