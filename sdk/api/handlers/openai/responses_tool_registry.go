package openai

import (
	"strings"
	"sync"
)

// Each Responses handler owns its own tool pairs. The lookup and lease count
// change under one lock. The pair state itself protects committed items, so
// repair and delivery never take the registry lock.
type websocketToolPairRegistry struct {
	mu      sync.Mutex
	entries map[string]websocketToolPairEntry
}

type websocketToolPairEntry struct {
	state *websocketToolPairState
	refs  int
}

func (r *websocketToolPairRegistry) acquire(key string) *websocketToolPairState {
	key = strings.TrimSpace(key)
	if r == nil || key == "" {
		return newWebsocketToolPairState()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.entries == nil {
		r.entries = make(map[string]websocketToolPairEntry)
	}
	entry := r.entries[key]
	if entry.state == nil {
		entry.state = newWebsocketToolPairState()
	}
	entry.refs++
	r.entries[key] = entry
	return entry.state
}

func (r *websocketToolPairRegistry) release(key string, held *websocketToolPairState) {
	key = strings.TrimSpace(key)
	if r == nil || key == "" || held == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	entry := r.entries[key]
	if entry.state != held {
		return
	}
	if entry.refs <= 1 {
		delete(r.entries, key)
		if len(r.entries) == 0 {
			r.entries = nil
		}
		return
	}
	entry.refs--
	r.entries[key] = entry
}
