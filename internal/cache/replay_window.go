package cache

import (
	"container/list"
	"strings"
	"sync"
	"time"
)

type replayKey struct{ group, scope string }

type replayItem[T any] struct {
	key   replayKey
	value T
	bytes int64
	used  time.Time
}

// replayWindow owns immutable entries in least-recently-used order. It never
// parses, copies payloads or sorts all sessions while holding the store lock.
type replayWindow[T any] struct {
	mu      sync.Mutex
	ttl     time.Duration
	limit   int
	budget  int64
	entries map[replayKey]*list.Element
	order   list.List
	bytes   int64
	timer   *time.Timer
	closed  bool
}

func newReplayWindow[T any](ttl time.Duration, limit int, budget int64) *replayWindow[T] {
	return &replayWindow[T]{ttl: ttl, limit: limit, budget: budget}
}

func (w *replayWindow[T]) store(key replayKey, value T, size int64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.storeLocked(key, value, size, time.Now())
}

func (w *replayWindow[T]) storeLocked(key replayKey, value T, size int64, now time.Time) bool {
	if w.closed || size < 1 || size > w.budget || w.limit < 1 {
		return false
	}
	if w.entries == nil {
		w.entries = make(map[replayKey]*list.Element)
	}
	if old := w.entries[key]; old != nil {
		item := old.Value.(*replayItem[T])
		w.bytes -= item.bytes
		item.bytes, item.value, item.used = size, value, now
		w.order.MoveToBack(old)
	} else {
		// Do not pin an entire request buffer via a short substring.
		key.group = strings.Clone(key.group)
		key.scope = strings.Clone(key.scope)
		item := &replayItem[T]{key: key, bytes: size, value: value, used: time.Now()}
		w.entries[key] = w.order.PushBack(item)
	}
	w.bytes += size
	for len(w.entries) > w.limit || w.bytes > w.budget {
		w.removeLocked(w.order.Front())
	}
	if w.timer == nil && w.ttl > 0 {
		w.armLocked(w.ttl)
	}
	return true
}

func (w *replayWindow[T]) load(key replayKey) (T, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.currentLocked(key, time.Now(), true)
}

func (w *replayWindow[T]) currentLocked(key replayKey, now time.Time, renew bool) (T, bool) {
	var zero T
	element := w.entries[key]
	if element == nil {
		return zero, false
	}
	item := element.Value.(*replayItem[T])
	if w.ttl > 0 && now.Sub(item.used) >= w.ttl {
		w.removeLocked(element)
		return zero, false
	}
	if renew {
		item.used = now
		w.order.MoveToBack(element)
	}
	return item.value, true
}

func (w *replayWindow[T]) removeLocked(element *list.Element) {
	if element == nil {
		return
	}
	item := element.Value.(*replayItem[T])
	w.order.Remove(element)
	delete(w.entries, item.key)
	w.bytes -= item.bytes
	if len(w.entries) == 0 && w.timer != nil {
		w.timer.Stop()
		w.timer = nil
	}
}

func (w *replayWindow[T]) delete(key replayKey) {
	w.mu.Lock()
	w.removeLocked(w.entries[key])
	w.mu.Unlock()
}

func (w *replayWindow[T]) clearGroup(group string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for key, element := range w.entries {
		if key.group == group {
			w.removeLocked(element)
		}
	}
}

func (w *replayWindow[T]) reset(seal bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = w.closed || seal
	w.entries = nil
	w.order.Init()
	w.bytes = 0
	if w.timer != nil {
		w.timer.Stop()
		w.timer = nil
	}
}

// The first write arms a timer. Reads only move entries to the back.
// A callback that lost ownership after a clear or shutdown does nothing.
func (w *replayWindow[T]) armLocked(delay time.Duration) {
	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.timer != timer {
			return
		}
		w.timer = nil
		now := time.Now()
		for front := w.order.Front(); front != nil; front = w.order.Front() {
			remaining := w.ttl - now.Sub(front.Value.(*replayItem[T]).used)
			if remaining > 0 {
				w.armLocked(remaining)
				return
			}
			w.removeLocked(front)
		}
	})
	w.timer = timer
}
