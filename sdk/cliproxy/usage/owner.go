package usage

import "context"

type managerKey struct{}

// WithManager routes records from this request, including delayed delivery
// and retry callbacks, to one dispatcher. A stopped owner never falls back
// to another service's queue.
func WithManager(ctx context.Context, m *Manager) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if m == nil || ManagerFromContext(ctx) == m {
		return ctx
	}
	return context.WithValue(ctx, managerKey{}, m)
}

// ManagerFromContext returns the bound dispatcher, or the process default for
// callers that don't participate in service-local usage collection.
func ManagerFromContext(ctx context.Context) *Manager {
	if ctx != nil {
		if m, ok := ctx.Value(managerKey{}).(*Manager); ok && m != nil {
			return m
		}
	}
	return DefaultManager()
}

// InheritManager transfers only dispatch ownership, without retaining the
// request, its body, or its cancellation tree in a deferred callback.
func InheritManager(to, from context.Context) context.Context {
	if from != nil {
		if m, ok := from.Value(managerKey{}).(*Manager); ok && m != nil {
			return WithManager(to, m)
		}
	}
	return to
}

// NewFilteredManager installs the built-in non-reentrant consumer as the
// first plugin. A subsequent user plugin automatically disables compaction.
func NewFilteredManager(plugin Plugin, filter func(context.Context) context.Context) *Manager {
	m := NewManager(0)
	m.register(plugin, filter)
	return m
}
