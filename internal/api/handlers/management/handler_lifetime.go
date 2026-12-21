package management

import (
	"context"
	"errors"
	"sync"
)

// A worker may outlive the HTTP request, but never takes ownership of the
// request context. Admission is sealed before waiting. Repeated shutdown
// calls can wait on the same drain after a caller's context expires.
type managementLifetime struct {
	mu      sync.Mutex
	ctx     context.Context
	cancel  context.CancelFunc
	workers sync.WaitGroup
	drained chan struct{}
}

func (l *managementLifetime) begin() (context.Context, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.drained != nil {
		return nil, false
	}
	if l.ctx == nil {
		l.ctx, l.cancel = context.WithCancel(context.Background())
	}
	l.workers.Add(1)
	return l.ctx, true
}

func (l *managementLifetime) context() context.Context {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ctx
}

func (l *managementLifetime) stop() <-chan struct{} {
	l.mu.Lock()
	if l.drained != nil {
		done := l.drained
		l.mu.Unlock()
		return done
	}
	done := make(chan struct{})
	l.drained = done
	cancel := l.cancel
	l.cancel = nil
	l.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	go func() {
		l.workers.Wait()
		close(done)
	}()
	return done
}

// Capture task owners under the handler lock, but never call their shutdown
// methods while holding it. Every task owner gets the same shutdown budget.
func (h *Handler) taskShutdowns() []func(context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	var calls []func(context.Context) error
	if tasks := h.chatGPTWebTasks; tasks != nil {
		calls = append(calls, tasks.shutdown)
	}
	if tasks := h.chatGPTWebMutationTasks; tasks != nil {
		calls = append(calls, tasks.shutdown)
	}
	if tasks := h.agentIdentityTasks; tasks != nil {
		calls = append(calls, tasks.shutdown)
	}
	if tasks := h.usagePruneTasks; tasks != nil {
		calls = append(calls, tasks.shutdown)
	}
	if tasks := h.libraryCleanupTasks; tasks != nil {
		calls = append(calls, tasks.Shutdown)
	}
	return calls
}

// Shutdown cancels owned workers and waits for provider task managers.
func (h *Handler) Shutdown(ctx context.Context) error {
	if h == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	drained := h.lifetime.stop()
	h.cleanupStopOnce.Do(func() {
		h.captures.Close()
		h.routingBoard.close()
	})
	calls := h.taskShutdowns()
	results := make(chan error, len(calls))
	for _, stop := range calls {
		go func() { results <- stop(ctx) }()
	}
	var shutdownErr error
	for range calls {
		shutdownErr = errors.Join(shutdownErr, <-results)
	}
	select {
	case <-drained:
		return shutdownErr
	default:
	}
	select {
	case <-drained:
		return shutdownErr
	case <-ctx.Done():
		return errors.Join(shutdownErr, ctx.Err())
	}
}
