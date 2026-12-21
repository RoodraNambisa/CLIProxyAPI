package pathlock

import (
	"context"
	"errors"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestCancelReleasesAcquiredPathsAndQueuedReferences(t *testing.T) {
	var locks Set
	dir := t.TempDir()
	a, b := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	hold := locks.Lock(b)
	defer hold()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		release, err := locks.LockContext(ctx, b, a, a)
		if release != nil {
			release()
		}
		done <- err
	}()
	first := lockKeys([]string{pathLexicalKey(a)})[0]
	end := time.Now().Add(5 * time.Second)
	for {
		locks.mu.Lock()
		ref := locks.entries[first]
		owned := ref != nil && len(ref.token) == 0
		locks.mu.Unlock()
		if owned {
			break
		}
		if time.Now().After(end) {
			t.Fatal("did not acquire the first path")
		}
		runtime.Gosched()
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("lock cancellation %v", err)
	}
	hold()
	release := locks.Lock(a, b)
	release()
	release()
	locks.mu.Lock()
	defer locks.mu.Unlock()
	if len(locks.entries) != 0 {
		t.Fatal("lock entries survived release")
	}
}

func TestMultiplePathsSerializeInEitherOrder(t *testing.T) {
	dir := t.TempDir()
	a, b := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	var set Set
	var wg sync.WaitGroup
	var n int
	for i := range 8 {
		wg.Go(func() {
			paths := []string{a, b}
			if i%2 != 0 {
				paths = []string{b, a, a}
			}
			for range 10 {
				unlock := set.Lock(paths...)
				n++
				unlock()
			}
		})
	}
	wg.Wait()
	if n != 80 || len(set.entries) != 0 {
		t.Errorf("n=%d, remaining entries=%d", n, len(set.entries))
	}
}
