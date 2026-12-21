package auth

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
)

// Hook captures lifecycle callbacks for observing auth changes.
type Hook interface {
	// OnAuthRegistered fires when a new auth is registered.
	OnAuthRegistered(ctx context.Context, auth *Auth)
	// OnAuthUpdated fires when an existing auth changes state.
	OnAuthUpdated(ctx context.Context, auth *Auth)
	// OnResult fires when execution result is recorded.
	OnResult(ctx context.Context, result Result)
}

// NoopHook provides optional hook defaults.
type NoopHook struct{}

// OnAuthRegistered implements Hook.
func (NoopHook) OnAuthRegistered(context.Context, *Auth) {}

// OnAuthUpdated implements Hook.
func (NoopHook) OnAuthUpdated(context.Context, *Auth) {}

// OnResult implements Hook.
func (NoopHook) OnResult(context.Context, Result) {}

type hookState struct {
	hook Hook
}

// Registering is rare. Serialize writers, publish an immutable order and
// never hold registration or credential locks across observer callbacks.
type lifecycleHooks struct {
	mu      sync.Mutex
	current atomic.Pointer[hookList]
}

func (r *lifecycleHooks) snapshot() *hookList { return r.current.Load() }

type hookList struct{ entries []*hookEntry }
type hookEntry struct {
	scoped bool
	target atomic.Pointer[hookState]
}

func newHookEntry(observer Hook, scoped bool) *hookEntry {
	e := &hookEntry{scoped: scoped}
	e.target.Store(&hookState{hook: observer})
	return e
}

func (r *lifecycleHooks) replace(observer Hook) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, noop := observer.(NoopHook); observer == nil || noop {
		r.current.Store(nil)
		return
	}
	r.current.Store(&hookList{entries: []*hookEntry{newHookEntry(observer, false)}})
}

func (r *lifecycleHooks) add(entry *hookEntry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	next := &hookList{}
	if current := r.current.Load(); current != nil {
		next.entries = make([]*hookEntry, len(current.entries), len(current.entries)+1)
		copy(next.entries, current.entries)
	}
	next.entries = append(next.entries, entry)
	r.current.Store(next)
}

func (r *lifecycleHooks) remove(entry *hookEntry) {
	// A previously captured list must stop retaining the subscriber too.
	entry.target.Store(nil)
	r.mu.Lock()
	defer r.mu.Unlock()
	current := r.current.Load()
	if current == nil {
		return
	}
	index := slices.Index(current.entries, entry)
	if index < 0 {
		return
	}
	if len(current.entries) == 1 {
		r.current.Store(nil)
		return
	}
	entries := make([]*hookEntry, 0, len(current.entries)-1)
	entries = append(entries, current.entries[:index]...)
	entries = append(entries, current.entries[index+1:]...)
	r.current.Store(&hookList{entries: entries})
}

// Hook returns the current observer or an ordered snapshot of subscribers.
func (m *Manager) Hook() Hook {
	if m == nil {
		return NoopHook{}
	}
	current := m.hooks.snapshot()
	if current == nil {
		return NoopHook{}
	}
	if len(current.entries) == 1 && !current.entries[0].scoped {
		return current.entries[0].target.Load().hook
	}
	return current
}

// SetHook replaces all lifecycle observers. A nil hook clears the registry.
func (m *Manager) SetHook(observer Hook) {
	if m != nil {
		m.hooks.replace(observer)
	}
}

// AddHook appends a lifecycle observer without replacing existing hooks.
func (m *Manager) AddHook(observer Hook) {
	if _, noop := observer.(NoopHook); m == nil || observer == nil || noop {
		return
	}
	m.hooks.add(newHookEntry(observer, false))
}

// SubscribeHook registers an observer for a bounded lifetime. Calling the
// returned function more than once is safe. In-flight callbacks may finish.
// Removing a subscription never clears an observer added by a different owner.
func (m *Manager) SubscribeHook(observer Hook) func() {
	if _, noop := observer.(NoopHook); m == nil || observer == nil || noop {
		return func() {}
	}
	entry := newHookEntry(observer, true)
	hooks := &m.hooks
	hooks.add(entry)
	return sync.OnceFunc(func() { hooks.remove(entry) })
}

func (h *hookList) notifyAuth(ctx context.Context, auth *Auth, send func(Hook, context.Context, *Auth)) {
	if h == nil {
		return
	}
	for _, entry := range h.entries {
		if target := entry.target.Load(); target != nil {
			send(target.hook, ctx, auth.clone(true))
		}
	}
}
func (h *hookList) OnAuthRegistered(ctx context.Context, auth *Auth) {
	h.notifyAuth(ctx, auth, Hook.OnAuthRegistered)
}
func (h *hookList) OnAuthUpdated(ctx context.Context, auth *Auth) {
	h.notifyAuth(ctx, auth, Hook.OnAuthUpdated)
}
func (h *hookList) OnResult(ctx context.Context, result Result) {
	if h == nil {
		return
	}
	for _, entry := range h.entries {
		if target := entry.target.Load(); target != nil {
			snapshot := result
			if result.RetryAfter != nil {
				wait := *result.RetryAfter
				snapshot.RetryAfter = &wait
			}
			snapshot.Error = cloneError(result.Error)
			target.hook.OnResult(ctx, snapshot)
		}
	}
}
