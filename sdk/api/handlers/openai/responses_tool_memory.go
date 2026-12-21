package openai

import "encoding/json"

// A successful turn can hand owned items to the shared state without
// copying them. Count ID storage in both the map and the ordered index.
// A nil item retires a previous oversized result only after this turn commits.
func (s *websocketToolPairState) remember(id string, item json.RawMessage, call bool) {
	if id == "" || 2*len(id) > s.limit {
		return
	}
	items, order, others, otherOrder := s.outputs, &s.outputOrder, s.calls, &s.callOrder
	if call {
		items, order, others, otherOrder = others, otherOrder, items, order
	}
	previous, existing := items[id]
	if !existing {
		*order = append(*order, id)
		s.used += 2 * len(id)
	}
	s.used += len(item) - len(previous)
	items[id] = item
	for len(*order) > websocketToolPairStateMaxEntries || s.used > s.limit {
		if len(*order) > 1 {
			s.forgetOldest(items, order)
		} else if len(*otherOrder) > 0 {
			s.forgetOldest(others, otherOrder)
		} else {
			s.forgetOldest(items, order)
			break
		}
	}
}

func (s *websocketToolPairState) forgetOldest(items map[string]json.RawMessage, order *[]string) {
	key := (*order)[0]
	s.used -= 2*len(key) + len(items[key])
	delete(items, key)
	(*order)[0] = ""
	*order = (*order)[1:]
}

func (s *websocketToolPairState) retainedBytes() int {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.used
}

// Connections with many thread scopes release only their own references.
// A still-active peer may retain its copy until its own turn is trimmed.
func (states *responsesWebsocketConversations) trimToolPairs(current *responsesWebsocketConversation, limit int) {
	if len(states.order) < 2 {
		return
	}
	total := 0
	for _, state := range states.states {
		total += state.tools.retainedBytes()
	}
	for _, key := range states.order {
		if total <= limit {
			return
		}
		state := states.states[key]
		if state == current || state.tools == nil {
			continue
		}
		total -= state.tools.retainedBytes()
		states.pairs.release(state.sharedKey, state.tools)
		state.tools = nil
	}
}
