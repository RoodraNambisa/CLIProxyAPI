package cache

import "time"

// IdleLRU is an owner-local cache with bounded cardinality and an optional
// idle timeout. Keys are short, caller-supplied identifiers. Long or sensitive
// source values should be reduced to a fixed-size lookup key by the owner.
type IdleLRU[T any] struct{ entries replayWindow[T] }

// NewIdleLRU limits the number of entries and the total weight reported by
// Update. A non-positive timeout disables expiry, not capacity enforcement.
func NewIdleLRU[T any](ttl time.Duration, limit int, budget int64) *IdleLRU[T] {
	return &IdleLRU[T]{entries: replayWindow[T]{ttl: ttl, limit: limit, budget: budget}}
}

// Get renews the idle timeout on a hit.
func (c *IdleLRU[T]) Get(key string) (T, bool) {
	return c.entries.load(replayKey{scope: key})
}

// Update atomically selects a value using the latest unexpired entry. The
// decision must be quick, must not call back into the cache, and must not
// perform I/O. A zero or oversized weight returns a transient value without
// displacing an existing one. A closed cache never retains new values.
func (c *IdleLRU[T]) Update(key string, choose func(T, bool) (T, int64)) T {
	w := &c.entries
	k := replayKey{scope: key}
	w.mu.Lock()
	defer w.mu.Unlock()
	now := time.Now()
	current, ok := w.currentLocked(k, now, false)
	next, weight := choose(current, ok)
	w.storeLocked(k, next, weight, now)
	return next
}

func (c *IdleLRU[T]) Delete(key string) { c.entries.delete(replayKey{scope: key}) }

// Clear discards retained values and timers without changing the closed state.
func (c *IdleLRU[T]) Clear() { c.entries.reset(false) }

// Close also prevents late updates from repopulating the cache.
func (c *IdleLRU[T]) Close() { c.entries.reset(true) }
