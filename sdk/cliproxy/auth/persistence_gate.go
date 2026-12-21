package auth

import (
	"context"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

// Persistence operations take the barrier once for all identity keys.
// Reloading and switching stores require exclusive access. No waiter may
// join the reader side ahead of a writer that holds the turnstile.
type persistenceGate struct {
	barrier       sync.RWMutex
	turnstileOnce sync.Once
	turnstile     chan struct{}
	readObserved  func() // test observation before waiting for the turnstile

	mu     sync.Mutex
	active map[string]*persistenceKey
}

type persistenceKey struct {
	semaphore chan struct{}
	refs      int // current owner plus waiters, protected by persistenceGate.mu
}

func (g *persistenceGate) retain(key string) *persistenceKey {
	g.mu.Lock()
	defer g.mu.Unlock()
	lock := g.active[key]
	if lock == nil {
		if g.active == nil {
			g.active = make(map[string]*persistenceKey)
		}
		lock = &persistenceKey{semaphore: make(chan struct{}, 1)}
		lock.semaphore <- struct{}{}
		g.active[key] = lock
	}
	lock.refs++
	return lock
}

func (g *persistenceGate) drop(key string, lock *persistenceKey) {
	g.mu.Lock()
	defer g.mu.Unlock()
	lock.refs--
	if lock.refs == 0 {
		delete(g.active, key)
	}
}

// Never sort the caller's slice. Identity keys can include an email or a
// credential ID. Only retain keys that are held or actively being acquired.
func orderedIdentityKeys(ids []string) []string {
	keys := make([]string, 0, len(ids))
	for _, id := range ids {
		if key := strings.TrimSpace(id); key != "" {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return slices.Compact(keys)
}

func (g *persistenceGate) acquire(ctx context.Context, ids []string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	keys := orderedIdentityKeys(ids)
	if err := g.enterReader(ctx); err != nil {
		return nil, err
	}
	held := make([]*persistenceKey, 0, len(keys))
	release := func() {
		for i := len(held) - 1; i >= 0; i-- {
			held[i].semaphore <- struct{}{}
			g.drop(keys[i], held[i])
		}
		g.barrier.RUnlock()
	}
	for _, key := range keys {
		lock := g.retain(key)
		select {
		case <-ctx.Done():
			g.drop(key, lock)
			release()
			return nil, ctx.Err()
		case <-lock.semaphore:
			held = append(held, lock)
		}
	}
	if err := ctx.Err(); err != nil {
		release()
		return nil, err
	}
	return sync.OnceFunc(release), nil
}

func (g *persistenceGate) enterReader(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if g.readObserved != nil {
		g.readObserved()
	}
	unlockTurnstile, errTurnstile := g.enterTurnstile(ctx)
	if errTurnstile != nil {
		return errTurnstile
	}
	defer unlockTurnstile()
	if errContext := ctx.Err(); errContext != nil {
		return errContext
	}
	if ctx.Done() == nil {
		g.barrier.RLock()
		return nil
	}
	for {
		if g.barrier.TryRLock() {
			if errContext := ctx.Err(); errContext != nil {
				g.barrier.RUnlock()
				return errContext
			}
			return nil
		}
		timer := time.NewTimer(5 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (g *persistenceGate) exclusive(ctx context.Context) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	unlockTurnstile, errTurnstile := g.enterTurnstile(ctx)
	if errTurnstile != nil {
		return nil, errTurnstile
	}
	if ctx.Done() == nil {
		g.barrier.Lock()
		return g.writerRelease(unlockTurnstile), nil
	}
	for {
		if g.barrier.TryLock() {
			if errContext := ctx.Err(); errContext != nil {
				g.barrier.Unlock()
				unlockTurnstile()
				return nil, errContext
			}
			return g.writerRelease(unlockTurnstile), nil
		}
		timer := time.NewTimer(5 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			unlockTurnstile()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (g *persistenceGate) enterTurnstile(ctx context.Context) (func(), error) {
	if g == nil {
		return func() {}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	g.turnstileOnce.Do(func() {
		g.turnstile = make(chan struct{}, 1)
		g.turnstile <- struct{}{}
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-g.turnstile:
	}
	if errContext := ctx.Err(); errContext != nil {
		g.turnstile <- struct{}{}
		return nil, errContext
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			g.turnstile <- struct{}{}
		})
	}, nil
}

func (g *persistenceGate) writerRelease(unlockTurnstile func()) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			g.barrier.Unlock()
			if unlockTurnstile != nil {
				unlockTurnstile()
			}
		})
	}
}
