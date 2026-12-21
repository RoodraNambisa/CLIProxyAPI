package proxyutil

import (
	"container/list"
	"net/http"
	"sync"
)

// IdleTransport supports retirement without interrupting active requests.
type IdleTransport interface {
	http.RoundTripper
	CloseIdleConnections()
}

// TransportKey identifies a pool slot. Route is a digest for routes without
// a credential. Neither keys nor fingerprints should contain credentials.
type TransportKey struct {
	Protocol string
	AuthID   string
	Route    [32]byte
}

// TransportPool belongs to one manager. The zero value is ready for use.
// Builders transfer exclusive ownership of each new transport to the pool.
type TransportPool struct {
	mu         sync.Mutex
	generation uint64
	closed     bool
	order      list.List
	entries    map[TransportKey]*list.Element
}

type poolEntry struct {
	key       TransportKey
	signature [32]byte
	transport IdleTransport
}

// MaxPooledTransports limits idle resource retention per manager across
// explicit proxies, protocol-specific credential pools and default routes.
const MaxPooledTransports = 256

// Acquire reuses an exact binding. Creation and retirement run outside the
// lock. When invalidation races a build the caller gets a one-shot transport.
func (p *TransportPool) Acquire(key TransportKey, signature [32]byte, build func() IdleTransport) IdleTransport {
	if p == nil || build == nil {
		return nil
	}
	p.mu.Lock()
	if cached := p.lookupLocked(key, signature); cached != nil {
		p.mu.Unlock()
		return cached
	}
	generation := p.generation
	p.mu.Unlock()
	created := build()
	if created == nil {
		return nil
	}
	p.mu.Lock()
	if p.closed || generation != p.generation {
		p.mu.Unlock()
		if tr, ok := created.(*http.Transport); ok {
			tr.DisableKeepAlives = true
		}
		retireTransport(created)
		return created
	}
	if cached := p.lookupLocked(key, signature); cached != nil {
		p.mu.Unlock()
		retireTransport(created)
		return cached
	}
	var old IdleTransport
	if existing := p.entries[key]; existing != nil {
		old = p.removeLocked(existing)
	} else if p.order.Len() >= MaxPooledTransports {
		old = p.removeLocked(p.order.Back())
	}
	if p.entries == nil {
		p.entries = make(map[TransportKey]*list.Element)
	}
	p.entries[key] = p.order.PushFront(poolEntry{key: key, signature: signature, transport: created})
	p.mu.Unlock()
	retireTransport(old)
	return created
}

func (p *TransportPool) lookupLocked(key TransportKey, signature [32]byte) IdleTransport {
	if current := p.entries[key]; current != nil {
		entry := current.Value.(poolEntry)
		if entry.signature == signature {
			p.order.MoveToFront(current)
			return entry.transport
		}
	}
	return nil
}

func (p *TransportPool) removeLocked(element *list.Element) IdleTransport {
	entry := p.order.Remove(element).(poolEntry)
	delete(p.entries, entry.key)
	return entry.transport
}

// Retire is optional for multiplexed or wrapped transports that also need
// to release a connection when its last active stream returns.
func retireTransport(tr IdleTransport) {
	if tr == nil {
		return
	}
	if owned, ok := tr.(interface{ Retire() }); ok {
		owned.Retire()
		return
	}
	tr.CloseIdleConnections()
}

// EvictAuth releases the idle transports for one credential.
func (p *TransportPool) EvictAuth(id string) {
	if id != "" {
		p.invalidate(false, func(k TransportKey) bool { return k.AuthID == id })
	}
}

// ResetShared clears routes selected by the environment or service config.
func (p *TransportPool) ResetShared() {
	p.invalidate(false, func(k TransportKey) bool { return k.AuthID == "" })
}

// Reset releases all idle connections while allowing future reuse.
func (p *TransportPool) Reset() { p.invalidate(false, nil) }

// Close prevents late requests from repopulating a retired manager's pool.
func (p *TransportPool) Close() { p.invalidate(true, nil) }

func (p *TransportPool) invalidate(closePool bool, match func(TransportKey) bool) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.generation++
	p.closed = p.closed || closePool
	var removed []IdleTransport
	for key, e := range p.entries {
		if match == nil || match(key) {
			removed = append(removed, p.removeLocked(e))
		}
	}
	p.mu.Unlock()
	for _, tr := range removed {
		retireTransport(tr)
	}
}
