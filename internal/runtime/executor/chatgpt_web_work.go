package executor

import (
	"context"
	"errors"
	"sync"

	"golang.org/x/sync/singleflight"
)

// chatGPTWebWork owns work admitted by one executor generation. Executors
// may share an account coordinator but never a cancellation or drain signal.
type chatGPTWebWork struct {
	mu                           sync.Mutex
	ctx                          context.Context
	cancel                       context.CancelFunc
	closed                       bool
	refreshes                    sync.WaitGroup
	relogins                     sync.WaitGroup
	logins                       sync.WaitGroup
	coordinator                  *ChatGPTWebLoginCoordinator
	sharedRefresh                singleflight.Group
	reconciling, requested, full bool
}

func (w *chatGPTWebWork) contextLocked() context.Context {
	if w.ctx == nil {
		w.ctx, w.cancel = context.WithCancel(context.Background())
		if w.closed {
			w.cancel()
		}
	}
	return w.ctx
}

func (w *chatGPTWebWork) lifetime() context.Context {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.contextLocked()
}

func (w *chatGPTWebWork) stopped() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.closed
}

// All additions hold the same lock as seal. No external work or wait runs
// under this lock. A nil context means the owner is already stopping.
func (w *chatGPTWebWork) admit(group *sync.WaitGroup) context.Context {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	group.Add(1)
	return w.contextLocked()
}

// seal returns the cancel function for use after releasing the config lock.
func (w *chatGPTWebWork) seal() context.CancelFunc {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	return w.cancel
}

func (w *chatGPTWebWork) loginCoordinator() *ChatGPTWebLoginCoordinator {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.coordinator == nil {
		w.coordinator = NewChatGPTWebLoginCoordinator()
	}
	return w.coordinator
}

// Only a refresh that actually starts holds a drain slot. A canceled
// waiter can return immediately without transferring its channel to a
// second goroutine or canceling work required by other waiters.
func (w *chatGPTWebWork) refresh(ctx context.Context, key string, wait bool, run func() chatGPTWebRefreshResult) (chatGPTWebRefreshResult, error) {
	if err := ctx.Err(); err != nil {
		return chatGPTWebRefreshResult{}, err
	}
	if w.stopped() {
		return chatGPTWebRefreshResult{}, context.Canceled
	}
	results := w.sharedRefresh.DoChan(key, func() (any, error) {
		if w.admit(&w.refreshes) == nil {
			return nil, context.Canceled
		}
		defer w.refreshes.Done()
		return run(), nil
	})
	var stopped <-chan struct{}
	if !wait {
		stopped = ctx.Done()
	}
	select {
	case <-stopped:
		return chatGPTWebRefreshResult{}, ctx.Err()
	case result, ok := <-results:
		if w.stopped() {
			return chatGPTWebRefreshResult{}, context.Canceled
		}
		if !ok {
			return chatGPTWebRefreshResult{}, errors.New("chatgpt web refresh ended without a result")
		}
		if result.Err != nil {
			return chatGPTWebRefreshResult{}, result.Err
		}
		value, valid := result.Val.(chatGPTWebRefreshResult)
		if !valid {
			return chatGPTWebRefreshResult{}, errors.New("chatgpt web refresh returned an invalid result")
		}
		return value, nil
	}
}

// A pending full scan subsumes partial requests. Reserve at most one
// worker, including when a new request arrives as a scan finishes.
func (w *chatGPTWebWork) scheduleReconcile(backpressuredOnly bool, run func(bool)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return
	}
	w.requested = true
	w.full = w.full || !backpressuredOnly
	if w.reconciling {
		return
	}
	w.reconciling = true
	w.relogins.Go(func() {
		for {
			w.mu.Lock()
			if w.closed || !w.requested {
				w.requested, w.full, w.reconciling = false, false, false
				w.mu.Unlock()
				return
			}
			full := w.full
			w.requested, w.full = false, false
			w.mu.Unlock()
			run(!full)
		}
	})
}
