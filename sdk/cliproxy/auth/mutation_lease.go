package auth

import (
	"context"
	"sync"
	"sync/atomic"
)

// mutationLease owns one exclusive section. A nested user borrows the same
// lock serially. Escaped contexts must not keep either the manager or the
// release callback alive after the outermost user leaves.
type mutationLease struct {
	owner   atomic.Pointer[Manager]
	nested  chan struct{}
	once    sync.Once
	release func()
}

func (lease *mutationLease) init(owner *Manager, release func()) {
	lease.release = release
	lease.nested = make(chan struct{}, 1)
	lease.nested <- struct{}{}
	lease.owner.Store(owner)
}

func (lease *mutationLease) lockNested(ctx context.Context) (func(), bool, error) {
	select {
	case <-ctx.Done():
		return nil, false, ctx.Err()
	case <-lease.nested:
	}
	giveBack := func() { lease.nested <- struct{}{} }
	if err := ctx.Err(); err != nil || lease.owner.Load() == nil {
		giveBack()
		return nil, false, err
	}
	return sync.OnceFunc(giveBack), true, nil
}

func (lease *mutationLease) unlock() {
	lease.once.Do(func() {
		<-lease.nested
		lease.owner.Store(nil)
		release := lease.release
		lease.release = nil
		if release != nil {
			release()
		}
		lease.nested <- struct{}{}
	})
}
