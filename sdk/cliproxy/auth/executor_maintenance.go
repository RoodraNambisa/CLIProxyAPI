package auth

import (
	"context"
	"errors"
)

// Maintenance can be queued behind ordinary executions. Pin the executor
// before waiting so a replacement cannot receive work selected for its
// predecessor. Inference does not take this lock or allocate a ticket.
type maintenanceCall struct {
	executor ProviderExecutor
	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{}
}

// The lifecycle lock protects membership. Once detached, only the retiring
// owner reads the set. Callers signal completion without editing that set.
type maintenanceCalls map[*maintenanceCall]struct{}

func (d *executorDirectory) admitMaintenance(ctx context.Context, key string) (*maintenanceCall, error) {
	d.life.mu.Lock()
	defer d.life.mu.Unlock()
	if d.life.phase != executorsRunning {
		return nil, errors.New("auth manager executors are closed")
	}
	executor := d.bindings[key]
	if executor == nil {
		return nil, errors.New("maintenance executor is unavailable")
	}
	if d.maintenance == nil {
		d.maintenance = make(map[string]maintenanceCalls)
	}
	active := d.maintenance[key]
	if active == nil {
		active = make(maintenanceCalls)
		d.maintenance[key] = active
	}
	op, cancel := context.WithCancel(ctx)
	ticket := &maintenanceCall{executor: executor, ctx: op, cancel: cancel, done: make(chan struct{})}
	active[ticket] = struct{}{}
	return ticket, nil
}

func (d *executorDirectory) finishMaintenance(key string, ticket *maintenanceCall) {
	ticket.cancel()
	d.life.mu.Lock()
	// Keep the empty set only for the lifetime of its registered executor.
	// Retirement detaches the entire set. A late callback can delete only
	// its own pointer, never a replacement's ticket.
	delete(d.maintenance[key], ticket)
	d.life.mu.Unlock()
	close(ticket.done)
}

func (d *executorDirectory) retireLocked(key string, executor ProviderExecutor) *executorRetirement {
	job := d.life.reserveCloseLocked(executor)
	job.maintenance = d.maintenance[key]
	delete(d.maintenance, key)
	return job
}

// Admission has already been sealed. No provider code or cancellation runs
// under the registry lock.
func (d *executorDirectory) stopMaintenance() map[string]maintenanceCalls {
	d.life.mu.Lock()
	outstanding := d.maintenance
	d.maintenance = nil
	d.life.mu.Unlock()
	for _, calls := range outstanding {
		calls.stop()
	}
	return outstanding
}

func (calls maintenanceCalls) stop() {
	for call := range calls {
		call.cancel()
	}
}

func (calls maintenanceCalls) wait() {
	for call := range calls {
		<-call.done
	}
}
