package helps

import (
	"container/list"
	"crypto/sha256"
	"strings"
	"sync"
	"time"
)

// sessionValueCache owns immutable strings. Access updates eviction priority
// but never extends expiration. The key contains only a scoped digest.
type sessionValueCache struct {
	mu      sync.Mutex
	entries map[[sha256.Size]byte]*list.Element
	order   list.List
	bytes   int
	closed  bool
	timer   *time.Timer
	wake    time.Time
}
type sessionValue struct {
	key              [sha256.Size]byte
	value            string
	created, expires time.Time
}

func (s *sessionValueCache) remove(e *list.Element) {
	item := e.Value.(sessionValue)
	delete(s.entries, item.key)
	s.bytes -= len(item.value)
	s.order.Remove(e)
	if len(s.entries) == 0 && s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
}

// An empty candidate reads only. With replace=false concurrent starts agree
// on one immutable value even when submitted with different candidates.
func (s *sessionValueCache) load(key [32]byte, candidate string, replace bool, now time.Time, ttl time.Duration, limit, maxBytes int) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || limit < 1 || ttl <= 0 || len(candidate) > maxBytes {
		return ""
	}
	for len(s.entries) > limit {
		s.remove(s.order.Back())
	}
	if e := s.entries[key]; e != nil {
		item := e.Value.(sessionValue)
		if !replace && now.Before(item.expires) && now.Sub(item.created) < ttl {
			s.order.MoveToFront(e)
			return item.value
		}
		s.remove(e)
	}
	if candidate == "" {
		return ""
	}
	if s.entries == nil {
		s.entries = make(map[[32]byte]*list.Element)
	}
	for len(s.entries) >= limit || s.bytes+len(candidate) > maxBytes {
		s.remove(s.order.Back())
	}
	item := sessionValue{key, strings.Clone(candidate), now, now.Add(ttl)}
	s.entries[key] = s.order.PushFront(item)
	s.bytes += len(candidate)
	s.scheduleLocked(item.expires)
	return item.value
}

// Absolute expiry is independent of LRU order. Arm at most one timer per
// cache. Changing a retention rule can move the next wake-up earlier.
func (s *sessionValueCache) scheduleLocked(expiry time.Time) {
	if s.timer != nil {
		if !expiry.Before(s.wake) {
			return
		}
		s.timer.Stop()
	}
	var timer *time.Timer
	timer = time.AfterFunc(time.Until(expiry), func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.timer != timer {
			return
		}
		s.timer = nil
		var earliest time.Time
		now := time.Now()
		for _, e := range s.entries {
			end := e.Value.(sessionValue).expires
			if !now.Before(end) {
				s.remove(e)
				continue
			}
			if earliest.IsZero() || end.Before(earliest) {
				earliest = end
			}
		}
		if !earliest.IsZero() {
			s.scheduleLocked(earliest)
		}
	})
	s.timer, s.wake = timer, expiry
}

func (s *sessionValueCache) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.entries = nil
	s.order.Init()
	s.bytes = 0
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
}
