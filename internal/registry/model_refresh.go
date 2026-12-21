package registry

import (
	"context"
	"slices"
	"sync"
)

// Catalog data is process-wide. Each service owns its registrations and
// may stop without disconnecting the other observers.
type refreshSource struct {
	mu        sync.Mutex
	listeners map[*ModelRefreshSubscription]struct{}
	pending   []string
}

var modelRefreshes refreshSource

type ModelRefreshSubscription struct {
	source   *refreshSource
	ctx      context.Context
	cancel   context.CancelFunc
	dispatch sync.Mutex
	apply    func(context.Context, []string)
}

// NewModelRefreshSubscription lets the owner install its cancellation handle
// before Start delivers changes that arrived during startup.
func NewModelRefreshSubscription(apply func(context.Context, []string)) *ModelRefreshSubscription {
	return modelRefreshes.subscription(apply)
}

func (r *refreshSource) subscription(apply func(context.Context, []string)) *ModelRefreshSubscription {
	ctx, cancel := context.WithCancel(context.Background())
	return &ModelRefreshSubscription{source: r, ctx: ctx, cancel: cancel, apply: apply}
}

// Start is idempotent. A stopped subscription cannot be reactivated.
func (s *ModelRefreshSubscription) Start() {
	s.dispatch.Lock()
	defer s.dispatch.Unlock()
	r := s.source
	r.mu.Lock()
	if _, ok := r.listeners[s]; ok || s.ctx.Err() != nil || s.apply == nil {
		r.mu.Unlock()
		return
	}
	if r.listeners == nil {
		r.listeners = make(map[*ModelRefreshSubscription]struct{})
	}
	r.listeners[s] = struct{}{}
	pending := r.pending
	r.pending = nil
	r.mu.Unlock()
	if len(pending) > 0 {
		s.apply(s.ctx, pending)
	}
}

// Stop cancels an in-progress refresh and joins it. Call from the owner,
// outside the callback and without holding any credential or catalog lock.
func (s *ModelRefreshSubscription) Stop() {
	if s == nil {
		return
	}
	s.cancel()
	s.source.mu.Lock()
	delete(s.source.listeners, s)
	s.source.mu.Unlock()
	s.dispatch.Lock()
	s.dispatch.Unlock()
}

func (s *ModelRefreshSubscription) deliver(providers []string) {
	// Concurrent updates read the latest published catalog, in sequence per
	// service. No observer runs while the shared listener map is locked.
	s.dispatch.Lock()
	defer s.dispatch.Unlock()
	if s.ctx.Err() == nil {
		s.apply(s.ctx, slices.Clone(providers))
	}
}

func (r *refreshSource) notify(providers []string) {
	if len(providers) == 0 {
		return
	}
	r.mu.Lock()
	if len(r.listeners) == 0 {
		r.pending = mergeProviderNames(r.pending, providers)
		r.mu.Unlock()
		return
	}
	subscriptions := make([]*ModelRefreshSubscription, 0, len(r.listeners))
	for s := range r.listeners {
		subscriptions = append(subscriptions, s)
	}
	r.mu.Unlock()
	if len(subscriptions) == 1 {
		subscriptions[0].deliver(providers)
		return
	}
	var wg sync.WaitGroup
	for _, s := range subscriptions {
		wg.Go(func() { s.deliver(providers) })
	}
	wg.Wait()
}
