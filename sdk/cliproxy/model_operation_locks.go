package cliproxy

import (
	"context"
	"strings"
	"sync"
)

// Use separate instances for fetches and registry updates. Waiters count
// towards the reference total so cancellation cannot split a live lock.
type modelOperationLocks struct {
	mu      sync.Mutex
	entries map[string]*modelOperationEntry
}

type modelOperationEntry struct {
	semaphore  chan struct{}
	references int
}

func (l *modelOperationLocks) lock(authID string) func() {
	unlock, err := l.acquire(context.Background(), authID)
	if err != nil || unlock == nil {
		return func() {}
	}
	return unlock
}

func (l *modelOperationLocks) acquire(ctx context.Context, authID string) (func(), error) {
	if l == nil {
		return func() {}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return func() {}, nil
	}
	l.mu.Lock()
	if l.entries == nil {
		l.entries = make(map[string]*modelOperationEntry)
	}
	entry := l.entries[authID]
	if entry == nil {
		entry = &modelOperationEntry{semaphore: make(chan struct{}, 1)}
		entry.semaphore <- struct{}{}
		l.entries[authID] = entry
	} else if entry.semaphore == nil {
		entry.semaphore = make(chan struct{}, 1)
		entry.semaphore <- struct{}{}
	}
	entry.references++
	l.mu.Unlock()

	select {
	case <-ctx.Done():
		l.release(authID, entry)
		return nil, ctx.Err()
	case <-entry.semaphore:
	}
	if errContext := ctx.Err(); errContext != nil {
		entry.semaphore <- struct{}{}
		l.release(authID, entry)
		return nil, errContext
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			entry.semaphore <- struct{}{}
			l.release(authID, entry)
		})
	}, nil
}

func (l *modelOperationLocks) release(authID string, entry *modelOperationEntry) {
	if l == nil || entry == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	entry.references--
	if entry.references == 0 && l.entries[authID] == entry {
		delete(l.entries, authID)
	}
}

func (l *modelOperationLocks) retire(authID string) {
	if l == nil {
		return
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	entry := l.entries[authID]
	if entry == nil {
		return
	}
	if entry.references == 0 {
		delete(l.entries, authID)
	}
}
