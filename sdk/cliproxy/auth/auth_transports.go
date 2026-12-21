package auth

import (
	"crypto/sha256"
	"net/http"
	"strings"
	"sync"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
)

// A provider may call back into the SDK. Take a snapshot before invoking it
// and recheck the installation if invalidation overlapped creation.
type authTransports struct {
	pool     *proxyutil.TransportPool
	mu       sync.RWMutex
	provider RoundTripperProvider
	closed   bool
	revision uint64
}

func (t *authTransports) set(p RoundTripperProvider) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.closed {
		t.provider = p
		t.revision++
	}
}

func (t *authTransports) forAuth(a *Auth, current func(*Auth) bool) http.RoundTripper {
	t.mu.RLock()
	p, closed, version := t.provider, t.closed, t.revision
	t.mu.RUnlock()
	if closed || p == nil || a == nil || !current(a) {
		return nil
	}
	tr := p.RoundTripperFor(a)
	if tr == nil {
		return nil
	}
	t.mu.RLock()
	changed, closed := version != t.revision, t.closed
	t.mu.RUnlock()
	if closed || changed && !current(a) {
		if closer, ok := tr.(interface{ CloseIdleConnections() }); ok {
			closer.CloseIdleConnections()
		}
		return nil
	}
	return tr
}

func (t *authTransports) evict(id string) {
	t.mu.Lock()
	p := t.provider
	t.revision++
	t.mu.Unlock()
	t.pool.EvictAuth(id)
	if evicter, ok := p.(interface{ EvictAuth(string) }); ok {
		evicter.EvictAuth(id)
	}
}

func (t *authTransports) close() {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.closed = true
	p := t.provider
	t.provider = nil
	t.mu.Unlock()
	t.pool.Close()
	if closer, ok := p.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}

// InstallTransportDefaults fills only missing SDK dependencies. Service
// construction must not overwrite caller-owned routing or HTTP adapters.
func (m *Manager) InstallTransportDefaults(provider RoundTripperProvider, resolver ProxyResolver) {
	if m == nil {
		return
	}
	t := &m.transports
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return
	}
	if t.provider == nil {
		t.provider = provider
	}
	if resolver != nil {
		m.proxyResolver.CompareAndSwap(nil, &resolverBinding{resolver})
	}
}

func newAuthTransports() authTransports { return authTransports{pool: &proxyutil.TransportPool{}} }

func (m *Manager) newAuthInstanceState() *authInstanceState {
	return &authInstanceState{scope: m.scope, pool: m.transports.pool}
}

// TransportPool returns the original owner's pool across selection, cloning
// and refresh. Standalone credentials have no owner and return nil.
func (a *Auth) TransportPool() *proxyutil.TransportPool {
	if a == nil || a.instanceState == nil {
		return nil
	}
	return a.instanceState.pool
}

// EvictProxyTransports releases a credential's executor-owned idle transports.
func (m *Manager) EvictProxyTransports(id string) {
	if m != nil {
		m.transports.pool.EvictAuth(id)
	}
}

// ResetSharedTransports invalidates this manager's configuration-based routes.
func (m *Manager) ResetSharedTransports() {
	if m != nil {
		m.transports.pool.ResetShared()
	}
}

// ProxyTransportKey maps a credential or shared proxy route to its cache
// slot. Raw proxy URLs and credentials are never retained as cache keys.
func (a *Auth) ProxyTransportKey(protocol, raw string) (proxyutil.TransportKey, [32]byte) {
	digest := sha256.Sum256([]byte(strings.TrimSpace(raw)))
	key := proxyutil.TransportKey{Protocol: protocol}
	if a != nil && strings.TrimSpace(a.ID) != "" && (a.EffectiveProxyBindingID() != "" || strings.TrimSpace(a.ProxyURL) != "") {
		key.AuthID = strings.TrimSpace(a.ID)
		return key, sha256.Sum256([]byte(a.RuntimeInstanceID() + "\x00" + a.EffectiveProxyBindingID() + "\x00" + string(digest[:])))
	}
	key.Route = digest
	return key, digest
}
