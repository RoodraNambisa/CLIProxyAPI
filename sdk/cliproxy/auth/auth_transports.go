package auth

import (
	"net/http"
	"sync"
)

// The transport lifecycle is independent of credential mutations. Validate
// the installation under the read lock so eviction cannot race creation.
type authTransports struct {
	mu       sync.RWMutex
	provider RoundTripperProvider
	closed   bool
}

func (t *authTransports) set(p RoundTripperProvider) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.provider = p
	t.closed = false
}

func (t *authTransports) forAuth(a *Auth, current func(*Auth) bool) http.RoundTripper {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.closed || t.provider == nil || a == nil || !current(a) {
		return nil
	}
	return t.provider.RoundTripperFor(a)
}

func (t *authTransports) evict(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if evicter, ok := t.provider.(interface{ EvictAuth(string) }); ok && evicter != nil {
		evicter.EvictAuth(id)
	}
}

func (t *authTransports) close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return
	}
	t.closed = true
	if closer, ok := t.provider.(interface{ CloseIdleConnections() }); ok && closer != nil {
		closer.CloseIdleConnections()
	}
}
