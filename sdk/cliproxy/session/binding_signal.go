package session

import "sync/atomic"

// BindingSignal propagates manual unbinding to sockets sharing one binding.
// It contains no identifiers or back-references to the cache, client or turn.
// A nil signal represents a connection with no managed affinity.
type BindingSignal struct{ revoked atomic.Bool }

func (s *BindingSignal) Revoked() bool {
	return s != nil && s.revoked.Load()
}

func (s *BindingSignal) Revoke() {
	if s != nil {
		s.revoked.Store(true)
	}
}
