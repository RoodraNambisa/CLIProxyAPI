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

func (l *managementLifetime) stopping() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.drained != nil
}

func (h *Handler) taskShutdowns() []func(context.Context) error {
	calls := h.tasks.shutdowns()
	// Library cleanup belongs to the current credential manager. Do not
	// initialize its SDK-owned worker just to shut down an idle handler.
	h.mu.Lock()
	library := h.libraryCleanupTasks
	h.mu.Unlock()
	if library != nil {
		calls = append(calls, library.Shutdown)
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
	drained := h.stopLogins()
	h.cleanupStopOnce.Do(func() {
		h.panel.Close()
		h.captures.Close()
		h.logs.previews.close()
		h.credentialResources().routing.close()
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
	return errors.Join(shutdownErr, waitForLogins(ctx, drained))
}

func (h *Handler) stopLogins() <-chan struct{} {
	drained := h.lifetime.stop()
	h.oauth.cancelPending(true)
	h.credentialResources().retireBinding()
	return drained
}

// ShutdownLogins stops a login-only endpoint without creating unused queues.
func (h *Handler) ShutdownLogins(ctx context.Context) error {
	return waitForLogins(ctx, h.stopLogins())
}

func waitForLogins(ctx context.Context, drained <-chan struct{}) error {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-drained:
		return nil
	default:
	}
	select {
	case <-drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
