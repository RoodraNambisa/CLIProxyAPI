package management

import (
	"context"
	"errors"
	"sync"
	"testing"
)

func TestManagementLifetimeStopSealsBeforeWaiting(t *testing.T) {
	var h Handler
	parent, ok := h.lifetime.begin()
	if !ok {
		t.Fatal("worker not admitted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := h.Shutdown(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown did not respect caller cancellation: %v", err)
	}
	if parent.Err() == nil {
		t.Fatal("service-owned worker still live")
	}
	if _, ok = h.lifetime.begin(); ok {
		t.Fatal("shutdown admitted another worker")
	}
	h.lifetime.workers.Done()
	if err := h.Shutdown(t.Context()); err != nil {
		t.Fatalf("second shutdown did not observe drain: %v", err)
	}
}

func TestManagementLifetimeConcurrentAdmissionsAndStop(t *testing.T) {
	var lifetime managementLifetime
	var wg sync.WaitGroup
	for range 64 {
		wg.Go(func() {
			if ctx, ok := lifetime.begin(); ok {
				defer lifetime.workers.Done()
				<-ctx.Done()
			}
		})
	}
	done := lifetime.stop()
	if lifetime.stop() != done {
		t.Error("multiple drain waiters")
	}
	<-done
	wg.Wait()
	if _, ok := lifetime.begin(); ok {
		t.Error("reopened lifetime")
	}
}
