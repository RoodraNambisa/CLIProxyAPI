package openai

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/tidwall/gjson"
)

// A client can observe response.completed before the forwarding goroutine
// joins the stream. Register just before writing that terminal. The staged
// pairs remain private and immutable until the owner commits or discards
// them. No cache lock is held across a network write.
func (t *responsesWebsocketToolCacheTurn) beginDelivery() {
	if !t.shared || t.delivering || len(t.pending.calls)+len(t.pending.outputs) == 0 {
		return
	}
	t.delivering = true
	s := t.target
	s.mu.Lock()
	if s.deliveries == nil {
		s.deliveries = make(map[*websocketToolPairState]chan struct{})
	}
	s.deliveries[t.pending] = nil
	s.mu.Unlock()
}

// Release readers on every exit, including write failure, or before a
// steering successor can change the pending pairs.
func (t *responsesWebsocketToolCacheTurn) endDelivery() {
	if !t.delivering {
		return
	}
	s := t.target
	s.mu.Lock()
	if done := s.deliveries[t.pending]; done != nil {
		close(done)
	}
	delete(s.deliveries, t.pending)
	t.delivering = false
	s.mu.Unlock()
}

func needsToolPartner(items, partners map[string]bool, committed, staged map[string]json.RawMessage) bool {
	if len(items) == 0 {
		return false
	}
	// A long replay may contain thousands of IDs. The staged index is bounded.
	for id := range staged {
		if items[id] && !partners[id] && len(committed[id]) == 0 {
			return true
		}
	}
	return false
}

// Returns with the read lock held. Only a missing partner in this exact
// authenticated scope can depend on a concurrent terminal. Snapshot current
// writers once so later requests cannot indefinitely extend the wait.
func (s *websocketToolPairState) lockForRepair(ctx context.Context, calls, outputs map[string]bool) {
	s.mu.RLock()
	if len(s.deliveries) == 0 || len(calls)+len(outputs) == 0 {
		return
	}
	s.mu.RUnlock()

	// Allocate a signal only when a second socket actually needs the pair.
	var waits []<-chan struct{}
	s.mu.Lock()
	for pending, done := range s.deliveries {
		if needsToolPartner(outputs, calls, s.calls, pending.calls) ||
			needsToolPartner(calls, outputs, s.outputs, pending.outputs) {
			if done == nil {
				done = make(chan struct{})
				s.deliveries[pending] = done
			}
			waits = append(waits, done)
		}
	}
	s.mu.Unlock()
	for _, done := range waits {
		select {
		case <-done:
		case <-ctx.Done():
			s.mu.RLock()
			return
		}
	}
	s.mu.RLock()
}

// Delegation repair needs only existence. Do not copy cached arguments or
// delay a native delta, even if the compatibility option is enabled.
func (s *websocketToolPairState) hasCall(ctx context.Context, id string, request []byte) bool {
	if s == nil {
		return false
	}
	id = strings.TrimSpace(id)
	s.mu.RLock()
	exists, writing := len(s.calls[id]) != 0, len(s.deliveries) != 0
	s.mu.RUnlock()
	if exists || !writing || gjson.GetBytes(request, "previous_response_id").Str != "" {
		return exists
	}
	s.lockForRepair(ctx, nil, map[string]bool{id: true})
	defer s.mu.RUnlock()
	return len(s.calls[id]) != 0
}
