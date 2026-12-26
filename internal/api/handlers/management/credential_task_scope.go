package management

import (
	"context"
	"sync"
)

// Acquire both snapshots before reading client input. A directory can be
// replaced and selected again while a batch is queued, even on the same manager.
type credentialTaskOperation struct {
	credentialOperation
	lifetime context.Context
	scopeID  string
}

func (h *Handler) credentialTaskOperation() credentialTaskOperation {
	if h == nil {
		return credentialTaskOperation{}
	}
	for {
		view := h.credentialView()
		op := h.credentialOperation()
		b := view.binding
		if view.manager == op.owner.manager && b.generation == op.owner.generation &&
			b.storeRevision == op.storeRevision && b.lifetime.Err() == nil {
			return credentialTaskOperation{credentialOperation: op, lifetime: b.lifetime, scopeID: b.scopeID}
		}
	}
}

// Task results retain only the retirement signal. The operation, provider
// and credential manager can be released as soon as the worker exits.
type credentialTaskLease struct {
	retired <-chan struct{}
	cancel  context.CancelFunc
}

func newCredentialTaskLease(service, owner context.Context) (context.Context, credentialTaskLease) {
	ctx, cancel := context.WithCancel(service)
	stop := context.AfterFunc(owner, cancel)
	if owner.Err() != nil {
		cancel()
	}
	return ctx, credentialTaskLease{retired: owner.Done(), cancel: func() { stop(); cancel() }}
}

func (l credentialTaskLease) expired() bool {
	select {
	case <-l.retired:
		return true
	default:
		return false
	}
}

// Each index belongs to one worker. Finish accounting only after all workers
// return, including workers that have already entered the durable write phase.
func dispatchCredentialBatch(ctx context.Context, count, workers int, process func(int)) {
	if count <= 0 || workers <= 0 || ctx.Err() != nil {
		return
	}
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range min(workers, count) {
		wg.Go(func() {
			for index := range jobs {
				if ctx.Err() != nil {
					return
				}
				process(index)
			}
		})
	}
	defer wg.Wait()
	defer close(jobs)
	for index := range count {
		select {
		case jobs <- index:
		case <-ctx.Done():
			return
		}
	}
}
