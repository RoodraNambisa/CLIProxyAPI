package auth

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

func TestPersistenceGateCancellationKeepsWaitersSerialized(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var gate persistenceGate
		holder, err := gate.acquire(t.Context(), []string{"b"})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancelled := make(chan error, 1)
		go func() {
			_, errWait := gate.acquire(ctx, []string{"b", "a"})
			cancelled <- errWait
		}()
		next := make(chan func(), 1)
		go func() {
			unlock, errWait := gate.acquire(t.Context(), []string{"b"})
			if errWait != nil {
				t.Error(errWait)
			}
			next <- unlock
		}()
		synctest.Wait()
		before := gate.active["b"]
		if before == nil || before.refs != 3 || gate.active["a"] == nil {
			t.Fatal("missing waiter reference or partial acquisition")
		}
		cancel()
		if !errors.Is(<-cancelled, context.Canceled) {
			t.Fatal("expected cancellation")
		}
		synctest.Wait()
		if gate.active["a"] != nil || gate.active["b"] != before || before.refs != 2 || len(next) != 0 {
			t.Fatal("cancel either leaked a partial lock or released another writer")
		}
		holder()
		unlock := <-next
		holder()
		if gate.active["b"] != before || before.refs != 1 {
			t.Fatal("waiter acquired an unrelated lock")
		}
		unlock()
		unlock()
		if len(gate.active) != 0 || !gate.barrier.TryLock() {
			t.Fatal("last writer left locks or a barrier reader behind")
		}
		gate.barrier.Unlock()
	})
}

func TestPersistenceGateHighChurnAndKeyOrder(t *testing.T) {
	var gate persistenceGate
	var writers atomic.Int64
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() {
			for j := range 200 {
				id := fmt.Sprintf("id-%d-%d", i, j)
				keys := []string{id, " common ", "", "common", id}
				original := slices.Clone(keys)
				release, err := gate.acquire(t.Context(), keys)
				if err != nil {
					t.Error(err)
					return
				}
				if writers.Add(1) != 1 || !slices.Equal(keys, original) {
					t.Error("overlapping writers or modified caller slice")
				}
				writers.Add(-1)
				release()
			}
		})
	}
	wg.Wait()
	if len(gate.active) != 0 {
		t.Errorf("retained %d inactive identity keys", len(gate.active))
	}
}
