package registry

// Membership changes are independent of quota and cooldown updates. A bounded
// journal lets a lazy routing index check only credentials changed since its
// previous lookup. Entries contain credential IDs, never tokens or model lists.
const membershipHistory = 4096

type membershipChanges struct {
	version uint64
	recent  *[membershipHistory]string
}

func (m *membershipChanges) add(clientID string) {
	if m.recent == nil {
		m.recent = new([membershipHistory]string)
	}
	m.version++
	m.recent[m.version%membershipHistory] = clientID
}

// ClientModelChanges returns a cursor and a private copy of affected IDs.
// A zero or expired cursor requires initial reconciliation of the local shard.
func (r *ModelRegistry) ClientModelChanges(cursor uint64) (next uint64, clients []string, reset bool) {
	r.mutex.RLock()
	defer r.mutex.RUnlock()
	v := r.routes.version
	// Keep zero available to callers as the uninitialized state.
	next = v + 1
	if cursor == next {
		return next, nil, false
	}
	if cursor == 0 || cursor > next || next-cursor > membershipHistory {
		return next, nil, true
	}
	clients = make([]string, 0, next-cursor)
	for i := cursor; i < next; i++ {
		clients = append(clients, r.routes.recent[i%membershipHistory])
	}
	return next, clients, false
}
