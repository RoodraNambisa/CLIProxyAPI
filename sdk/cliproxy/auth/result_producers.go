package auth

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Admission and release both hold mu. Only shutdown allocates a drain
// channel, so completing the last request wakes shutdown without polling.
type resultProducerGroup struct {
	mu                                sync.Mutex
	active                            map[*resultPersistenceProducer]struct{}
	closing                           bool
	drained                           chan struct{}
	waitTimeout, cancelWait           time.Duration
	timeouts, cancelLimits, abandoned uint64
}

type producerCounts struct {
	active                            int64
	timeouts, cancelLimits, abandoned uint64
}

func (g *resultProducerGroup) snapshot() producerCounts {
	g.mu.Lock()
	defer g.mu.Unlock()
	return producerCounts{active: int64(len(g.active)), timeouts: g.timeouts, cancelLimits: g.cancelLimits, abandoned: g.abandoned}
}

type resultPersistenceProducerContextKey struct{}

type resultPersistenceProducer struct {
	group   *resultProducerGroup
	claimed atomic.Bool
	once    sync.Once
	cancel  context.CancelFunc
}

func (m *Manager) beginResultPersistenceProducer(ctx context.Context) (context.Context, *resultPersistenceProducer, func(), error) {
	if m == nil {
		return ctx, nil, func() {}, errors.New("auth manager is nil")
	}

	return m.outcomes.producers.begin(ctx)
}

func (g *resultProducerGroup) begin(ctx context.Context) (context.Context, *resultPersistenceProducer, func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ctx, nil, func() {}, err
	}
	producerCtx, cancelProducer := context.WithCancel(ctx)
	producer := &resultPersistenceProducer{group: g, cancel: cancelProducer}
	g.mu.Lock()
	if g.closing {
		g.mu.Unlock()
		cancelProducer()
		return ctx, nil, func() {}, &Error{
			Code:       "auth_manager_closing",
			Message:    "auth manager is shutting down",
			Retryable:  true,
			HTTPStatus: http.StatusServiceUnavailable,
		}
	}
	if g.active == nil {
		g.active = make(map[*resultPersistenceProducer]struct{})
	}
	g.active[producer] = struct{}{}
	g.mu.Unlock()
	return context.WithValue(producerCtx, resultPersistenceProducerContextKey{}, producer), producer, producer.release, nil
}

func claimResultPersistenceProducer(ctx context.Context) func() {
	if ctx == nil {
		return func() {}
	}
	producer, _ := ctx.Value(resultPersistenceProducerContextKey{}).(*resultPersistenceProducer)
	if producer == nil || !producer.claimed.CompareAndSwap(false, true) {
		return func() {}
	}
	return producer.release
}

func (producer *resultPersistenceProducer) release() {
	if producer == nil || producer.group == nil {
		return
	}
	producer.once.Do(func() {
		g := producer.group
		g.mu.Lock()
		delete(g.active, producer)
		if g.drained != nil && len(g.active) == 0 {
			close(g.drained)
			g.drained = nil
		}
		g.mu.Unlock()
		if producer.cancel != nil {
			producer.cancel()
		}
	})
}

func (g *resultProducerGroup) seal() {
	g.mu.Lock()
	g.closing = true
	g.mu.Unlock()
}

// Wait for admitted streams to publish their final result, then cancel
// remaining requests. Release stragglers after the bounded grace period.
// Cancellation callbacks may reenter the group and always run outside mu.
func (g *resultProducerGroup) drain() {
	wait, cancelWait := g.waitTimeout, g.cancelWait
	if wait <= 0 {
		wait = resultPersistenceProducerWaitTimeout
	}
	if cancelWait <= 0 {
		cancelWait = resultPersistenceProducerCancelTimeout
	}
	remaining := g.pendingAfter(wait, false)
	if len(remaining) == 0 {
		return
	}
	for _, producer := range remaining {
		producer.cancel()
	}
	for _, producer := range g.pendingAfter(cancelWait, true) {
		producer.release()
	}
}

func (g *resultProducerGroup) pendingAfter(timeout time.Duration, final bool) []*resultPersistenceProducer {
	g.mu.Lock()
	g.closing = true
	if len(g.active) == 0 {
		g.mu.Unlock()
		return nil
	}
	if g.drained == nil {
		g.drained = make(chan struct{})
	}
	done := g.drained
	g.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return nil
	case <-timer.C:
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.active) == 0 {
		return nil
	}
	if final {
		g.cancelLimits++
		g.abandoned += uint64(len(g.active))
	} else {
		g.timeouts++
	}
	remaining := make([]*resultPersistenceProducer, 0, len(g.active))
	for producer := range g.active {
		remaining = append(remaining, producer)
	}
	return remaining
}
