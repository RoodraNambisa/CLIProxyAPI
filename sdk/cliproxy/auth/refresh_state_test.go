package auth

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

func TestRefreshKeyOwnershipEndsOnRelease(t *testing.T) {
	first, second := NewManager(nil, nil, nil), NewManager(nil, nil, nil)
	keys := []string{" z ", "a", "a"}
	ctx, release, err := first.refresh.keys.lock(t.Context(), keys)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range keys {
		if _, held := authRequestRefreshLockFromContext(ctx, first, id); !held {
			t.Fatal("manager lost lock ownership")
		}
		if _, held := authRequestRefreshLockFromContext(ctx, second, id); held {
			t.Fatal("different manager reused a lock")
		}
	}
	release()
	release()
	_, fresh, err := first.refresh.keys.lock(t.Context(), keys)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh()
	if _, held := authRequestRefreshLockFromContext(ctx, first, "a"); held {
		t.Fatal("released context claimed a newer flight")
	}
}

func TestCancelledRefreshLeavesNoKeys(t *testing.T) {
	var keys refreshKeys
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, unlock, err := keys.lock(ctx, []string{"a", "b"}); !errors.Is(err, context.Canceled) || unlock != nil {
		t.Fatalf("cancelled lock: %v", err)
	}
	keys.byID.Range(func(_, _ any) bool {
		t.Error("canceled lock retained an ID")
		return false
	})
}

func TestRefreshLeasesReleaseOncePerInstance(t *testing.T) {
	var leases refreshLeases
	var calls atomic.Int64
	a, b := &authInstanceState{}, &authInstanceState{}
	finish := leases.track(a, func() bool { calls.Add(1); return true })
	other := leases.track(b, func() bool { return false })
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			if !finish() {
				t.Error("changed retirement result")
			}
		})
	}
	wg.Wait()
	if calls.Load() != 1 || len(leases.pending(a)) != 0 || len(leases.pending(b)) != 1 {
		t.Fatal("incorrect release or other instance removed")
	}
	if other() || len(leases.pending(b)) != 0 {
		t.Fatal("other lease was lost")
	}
}
