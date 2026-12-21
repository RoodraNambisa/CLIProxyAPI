package usage

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

const (
	usageBatchQueueCapacity = 4096
	usageBatchMaxRecords    = 256
)

type preparedUsageRecord struct {
	apiName   string
	modelName string
	detail    RequestDetail
}

type usageBatchItem struct {
	record  preparedUsageRecord
	barrier chan struct{}
}

type usageBatcher struct {
	gate    sync.RWMutex
	launch  sync.Once
	started atomic.Bool
	closed  bool
	done    chan struct{}
	owner   *RequestStatistics
	queue   chan usageBatchItem

	queuedRecords  atomic.Int64
	processed      atomic.Uint64
	batches        atomic.Uint64
	flushes        atomic.Uint64
	flushWaitNanos atomic.Uint64
}

// UsageBatchRuntimeSnapshot describes the bounded production aggregation queue.
type UsageBatchRuntimeSnapshot struct {
	QueueDepth       int64  `json:"queue_depth"`
	QueueCapacity    int    `json:"queue_capacity"`
	ProcessedRecords uint64 `json:"processed_records"`
	Batches          uint64 `json:"batches"`
	Flushes          uint64 `json:"flushes"`
	FlushWaitNanos   uint64 `json:"flush_wait_nanos"`
}

func newUsageBatcher(owner *RequestStatistics) *usageBatcher {
	return &usageBatcher{
		owner: owner,
		done:  make(chan struct{}),
	}
}

// Lazy admission avoids allocating the aggregation ring for unused stores.
func (b *usageBatcher) startLocked() {
	if b.done == nil {
		return
	}
	b.launch.Do(func() {
		b.queue = make(chan usageBatchItem, usageBatchQueueCapacity)
		b.started.Store(true)
		go b.run()
	})
}

func (b *usageBatcher) start() {
	b.gate.RLock()
	defer b.gate.RUnlock()
	if !b.closed {
		b.startLocked()
	}
}

func (b *usageBatcher) stop(ctx context.Context) error {
	if b == nil || b.done == nil {
		return nil
	}
	b.gate.Lock()
	if !b.closed {
		b.closed = true
		if b.queue != nil {
			close(b.queue)
		} else {
			close(b.done)
		}
	}
	b.gate.Unlock()
	return b.awaitExit(ctx)
}

func (b *usageBatcher) awaitExit(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-b.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *usageBatcher) enqueue(record preparedUsageRecord) {
	if b == nil {
		return
	}
	b.gate.RLock()
	defer b.gate.RUnlock()
	if b.closed {
		return
	}
	b.startLocked()
	b.queuedRecords.Add(1)
	b.queue <- usageBatchItem{record: record}
}

func (b *usageBatcher) flush() {
	_ = b.flushContext(context.Background())
}

func (b *usageBatcher) flushContext(ctx context.Context) error {
	if b == nil {
		return ctx.Err()
	}
	b.gate.RLock()
	if b.closed {
		b.gate.RUnlock()
		return b.awaitExit(ctx)
	}
	if b.done != nil && !b.started.Load() {
		b.gate.RUnlock()
		return ctx.Err()
	}
	startedAt := time.Now()
	done := make(chan struct{})
	select {
	case <-ctx.Done():
		b.gate.RUnlock()
		return ctx.Err()
	case b.queue <- usageBatchItem{barrier: done}:
		b.gate.RUnlock()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
	}
	b.flushes.Add(1)
	b.flushWaitNanos.Add(uint64(time.Since(startedAt)))
	return ctx.Err()
}

func (b *usageBatcher) snapshot() UsageBatchRuntimeSnapshot {
	if b == nil {
		return UsageBatchRuntimeSnapshot{}
	}
	return UsageBatchRuntimeSnapshot{
		QueueDepth:       b.queuedRecords.Load(),
		QueueCapacity:    usageBatchQueueCapacity,
		ProcessedRecords: b.processed.Load(),
		Batches:          b.batches.Load(),
		Flushes:          b.flushes.Load(),
		FlushWaitNanos:   b.flushWaitNanos.Load(),
	}
}

func (b *usageBatcher) run() {
	defer func() {
		b.gate.Lock()
		b.queue = nil
		b.gate.Unlock()
		close(b.done)
	}()
	batch := make([]preparedUsageRecord, 0, usageBatchMaxRecords)
	sweep := time.NewTicker(time.Minute)
	defer sweep.Stop()
	for {
		var item usageBatchItem
		var ok bool
		select {
		case item, ok = <-b.queue:
			if !ok {
				return
			}
		case now := <-sweep.C:
			b.owner.sweepMemory(now.UTC())
			continue
		}
		if item.barrier != nil {
			close(item.barrier)
			continue
		}
		batch = append(batch[:0], item.record)
		var barrier chan struct{}
	collect:
		for len(batch) < usageBatchMaxRecords {
			select {
			case next, ok := <-b.queue:
				if !ok {
					break collect
				}
				if next.barrier != nil {
					barrier = next.barrier
					break collect
				}
				batch = append(batch, next.record)
			default:
				break collect
			}
		}
		b.owner.recordPreparedBatch(batch)
		clear(batch)
		b.queuedRecords.Add(-int64(len(batch)))
		b.processed.Add(uint64(len(batch)))
		b.batches.Add(1)
		if barrier != nil {
			close(barrier)
		}
	}
}

func (s *RequestStatistics) flushPending() {
	if s != nil && s.batch != nil {
		s.batch.flush()
	}
}

// BatchRuntimeSnapshot returns bounded queue metrics for the shared store.
func BatchRuntimeSnapshot() UsageBatchRuntimeSnapshot {
	return defaultRequestStatistics.BatchRuntimeSnapshot()
}

// BatchRuntimeSnapshot returns the aggregation metrics of one store.
func (s *RequestStatistics) BatchRuntimeSnapshot() UsageBatchRuntimeSnapshot {
	if s == nil || s.batch == nil {
		return UsageBatchRuntimeSnapshot{}
	}
	return s.batch.snapshot()
}
