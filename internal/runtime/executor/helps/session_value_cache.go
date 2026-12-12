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
}

// An empty candidate reads only. With replace=false concurrent starts agree
// on one immutable value even when submitted with different candidates.
func (s *sessionValueCache) load(key [32]byte, candidate string, replace bool, now time.Time, ttl time.Duration, limit, maxBytes int) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit < 1 || ttl <= 0 || len(candidate) > maxBytes {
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
	return item.value
}
