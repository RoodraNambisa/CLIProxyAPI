package auth

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"
)

// resultPipeline tracks pending outcomes until shutdown and serializes
// mutations per credential. Failure history is protected by Manager.mu.
type resultPipeline struct {
	beforeLock func(string)
	writer     *resultPersistenceCoordinator
	locks      [resultPersistenceLockStripes]sync.Mutex
	producers  resultProducerGroup
	models     responseModelStats
	failures   map[string]*authErrorHistory
}

func (p *resultPipeline) removeLocked(id string) {
	delete(p.failures, id)
	p.models.mu.Lock()
	delete(p.models.auths, id)
	p.models.mu.Unlock()
}

const (
	resultPersistenceWorkers     = 32
	resultPersistenceQueueLimit  = 4096
	resultPersistenceLockStripes = 256
	resultPersistenceIdleTimeout = time.Second
	resultPersistenceRetryBase   = time.Second
	resultPersistenceRetryMax    = 30 * time.Second
	// One normal Git refresh transaction may use 30 seconds and an uncertain
	// push may need another 10 seconds for bounded remote verification.
	resultPersistenceDrainTimeout          = 45 * time.Second
	resultPersistenceCancelTimeout         = time.Second
	resultPersistenceProducerWaitTimeout   = 5 * time.Second
	resultPersistenceProducerCancelTimeout = time.Second
)

// ResultPersistenceMetricsSnapshot reports background result-state writes.
type ResultPersistenceMetricsSnapshot struct {
	Workers                int    `json:"workers"`
	QueueLimit             int    `json:"queue_limit"`
	Queued                 int64  `json:"queued"`
	Active                 int64  `json:"active"`
	OldestQueuedNanos      int64  `json:"oldest_queued_nanos"`
	Enqueued               uint64 `json:"enqueued"`
	Coalesced              uint64 `json:"coalesced"`
	BackpressureEvents     uint64 `json:"backpressure_events"`
	Rescans                uint64 `json:"rescans"`
	Persisted              uint64 `json:"persisted"`
	Skipped                uint64 `json:"skipped"`
	Retries                uint64 `json:"retries"`
	Failures               uint64 `json:"failures"`
	Terminal               uint64 `json:"terminal"`
	DrainTimeouts          uint64 `json:"drain_timeouts"`
	CancelTimeouts         uint64 `json:"cancel_timeouts"`
	Abandoned              uint64 `json:"abandoned"`
	PersistenceNanos       uint64 `json:"persistence_nanos"`
	ProducerActive         int64  `json:"producer_active"`
	ProducerTimeouts       uint64 `json:"producer_timeouts"`
	ProducerCancelTimeouts uint64 `json:"producer_cancel_timeouts"`
	ProducerAbandoned      uint64 `json:"producer_abandoned"`
}

type resultPersistenceEntry struct {
	authID     string
	generation uint64
	queued     bool
	active     bool
	enqueuedAt time.Time
	retryAt    time.Time
	retryCount int
}

type resultPersistenceWork struct {
	entry      *resultPersistenceEntry
	generation uint64
}

type resultPersistenceCoordinator struct {
	backend resultStorage

	mu               sync.Mutex
	entries          map[string]*resultPersistenceEntry
	queue            []string
	queueLimit       int
	workerLimit      int
	liveWorkers      int
	active           int
	closing          bool
	closed           bool
	rescanNeeded     bool
	rescanRunning    bool
	wake             chan struct{}
	ctx              context.Context
	cancel           context.CancelFunc
	wg               sync.WaitGroup
	enqueued         uint64
	coalesced        uint64
	backpressure     uint64
	rescans          uint64
	persisted        uint64
	skipped          uint64
	retries          uint64
	failures         uint64
	terminal         uint64
	drainTimeouts    uint64
	cancelTimeouts   uint64
	abandoned        uint64
	persistenceNanos uint64
	drainTimeout     time.Duration
	cancelTimeout    time.Duration
}

func newResultPersistenceCoordinator(backend resultStorage) *resultPersistenceCoordinator {
	ctx, cancel := context.WithCancel(context.Background())
	return &resultPersistenceCoordinator{
		backend:       backend,
		entries:       make(map[string]*resultPersistenceEntry),
		queueLimit:    resultPersistenceQueueLimit,
		workerLimit:   resultPersistenceWorkers,
		wake:          make(chan struct{}, 1),
		ctx:           ctx,
		cancel:        cancel,
		drainTimeout:  resultPersistenceDrainTimeout,
		cancelTimeout: resultPersistenceCancelTimeout,
	}
}

func (coordinator *resultPersistenceCoordinator) enqueue(authID string) bool {
	return coordinator.enqueueInternal(authID, false)
}

func (coordinator *resultPersistenceCoordinator) enqueueInternal(authID string, allowClosing bool) bool {
	if coordinator == nil {
		return false
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return false
	}
	now := time.Now()
	coordinator.mu.Lock()
	if coordinator.closed || coordinator.closing && !allowClosing {
		coordinator.mu.Unlock()
		return false
	}
	if entry := coordinator.entries[authID]; entry != nil {
		entry.generation++
		if entry.queued && entry.retryAt.After(now.Add(resultPersistenceRetryBase)) {
			entry.retryCount = 1
			entry.retryAt = now.Add(resultPersistenceRetryBase)
		}
		coordinator.coalesced++
		coordinator.ensureWorkersLocked()
		coordinator.signalLocked()
		coordinator.mu.Unlock()
		return true
	}
	if len(coordinator.entries) >= coordinator.queueLimit {
		coordinator.backpressure++
		coordinator.rescanNeeded = true
		coordinator.ensureWorkersLocked()
		coordinator.signalLocked()
		coordinator.mu.Unlock()
		return true
	}
	entry := &resultPersistenceEntry{
		authID:     authID,
		generation: 1,
		queued:     true,
		enqueuedAt: now,
	}
	coordinator.entries[authID] = entry
	coordinator.queue = append(coordinator.queue, authID)
	coordinator.enqueued++
	coordinator.ensureWorkersLocked()
	coordinator.signalLocked()
	coordinator.mu.Unlock()
	return true
}

func (coordinator *resultPersistenceCoordinator) ensureWorkersLocked() {
	if coordinator.closed {
		return
	}
	workers := coordinator.workerLimit
	if workers <= 0 {
		workers = 1
	}
	desired := min(workers, len(coordinator.entries))
	missing := desired - coordinator.liveWorkers
	if missing <= 0 {
		return
	}
	coordinator.liveWorkers += missing
	coordinator.wg.Add(missing)
	for range missing {
		go coordinator.runWorker()
	}
}

func (coordinator *resultPersistenceCoordinator) signalLocked() {
	select {
	case coordinator.wake <- struct{}{}:
	default:
	}
}

func (coordinator *resultPersistenceCoordinator) runWorker() {
	for {
		if coordinator.runRescanIfNeeded() {
			continue
		}
		work, wait, closed := coordinator.takeReadyWork()
		if closed {
			coordinator.workerExited()
			return
		}
		if work != nil {
			coordinator.persist(work)
			continue
		}
		if wait <= 0 {
			wait = resultPersistenceIdleTimeout
		}
		timer := time.NewTimer(wait)
		select {
		case <-coordinator.ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			coordinator.workerExited()
			return
		case <-coordinator.wake:
			if !timer.Stop() {
				<-timer.C
			}
		case <-timer.C:
			if wait == resultPersistenceIdleTimeout && coordinator.exitIfIdle() {
				return
			}
		}
	}
}

func (coordinator *resultPersistenceCoordinator) workerExited() {
	coordinator.mu.Lock()
	if coordinator.liveWorkers > 0 {
		coordinator.liveWorkers--
	}
	coordinator.mu.Unlock()
	coordinator.wg.Done()
}

func (coordinator *resultPersistenceCoordinator) exitIfIdle() bool {
	coordinator.mu.Lock()
	if coordinator.closed || len(coordinator.queue) == 0 {
		if coordinator.liveWorkers > 0 {
			coordinator.liveWorkers--
		}
		coordinator.mu.Unlock()
		coordinator.wg.Done()
		return true
	}
	coordinator.mu.Unlock()
	return false
}

func (coordinator *resultPersistenceCoordinator) takeReadyWork() (*resultPersistenceWork, time.Duration, bool) {
	coordinator.mu.Lock()
	defer coordinator.mu.Unlock()
	if coordinator.closed {
		return nil, 0, true
	}
	now := time.Now()
	readyIndex := -1
	wait := time.Duration(0)
	for index, authID := range coordinator.queue {
		entry := coordinator.entries[authID]
		if entry == nil || !entry.queued || entry.active {
			continue
		}
		if entry.retryAt.IsZero() || !now.Before(entry.retryAt) {
			readyIndex = index
			break
		}
		remaining := entry.retryAt.Sub(now)
		if wait == 0 || remaining < wait {
			wait = remaining
		}
	}
	if readyIndex < 0 {
		return nil, wait, false
	}
	authID := coordinator.queue[readyIndex]
	coordinator.queue = append(coordinator.queue[:readyIndex], coordinator.queue[readyIndex+1:]...)
	entry := coordinator.entries[authID]
	entry.queued = false
	entry.active = true
	entry.retryAt = time.Time{}
	coordinator.active++
	return &resultPersistenceWork{entry: entry, generation: entry.generation}, 0, false
}

func (q *resultPersistenceCoordinator) persist(work *resultPersistenceWork) {
	if q == nil || q.backend == nil || work == nil || work.entry == nil {
		return
	}
	q.finish(work, q.backend.writeLatestResult(q.ctx, work.entry.authID))
}

// Complete exactly the claimed generation. A write may have been coalesced
// while the store was busy. A terminal decision only applies to the old write.
func (q *resultPersistenceCoordinator) finish(work *resultPersistenceWork, result resultWrite) {
	q.mu.Lock()
	defer q.mu.Unlock()
	entry := work.entry
	if entry == nil || q.entries[entry.authID] != entry || !entry.active {
		return
	}
	entry.active = false
	q.active--
	q.persistenceNanos += uint64(max(0, result.elapsed))
	terminal := result.terminal || resultPersistenceTerminalError(result.err)
	failed := terminal || result.err != nil
	switch {
	case failed:
		q.failures++
		if terminal {
			q.terminal++
		}
	case result.persisted:
		q.persisted++
	default:
		q.skipped++
	}
	newer := entry.generation > work.generation
	retry := failed && !terminal && !errors.Is(result.err, context.Canceled)
	if q.closed || q.ctx.Err() != nil || (!newer && !retry) {
		delete(q.entries, entry.authID)
	} else {
		if newer {
			entry.retryCount = 0
		}
		now := time.Now()
		entry.retryAt = time.Time{}
		if retry {
			// Keep a minimum backoff even under a steady stream of new results.
			entry.retryCount++
			delay := min(resultPersistenceRetryBase<<min(entry.retryCount-1, 5), resultPersistenceRetryMax)
			entry.retryAt = now.Add(delay)
			q.retries++
		}
		entry.queued = true
		entry.enqueuedAt = now
		q.queue = append(q.queue, entry.authID)
	}
	q.signalLocked()
}

func resultPersistenceTerminalError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrAuthMutationIdentityChanged) || isRuntimeAuthInstanceRetiredError(err) {
		return true
	}
	return false
}

func (coordinator *resultPersistenceCoordinator) runRescanIfNeeded() bool {
	if coordinator == nil || coordinator.backend == nil {
		return false
	}
	coordinator.mu.Lock()
	if coordinator.closed || !coordinator.rescanNeeded || coordinator.rescanRunning || len(coordinator.entries) >= coordinator.queueLimit {
		coordinator.mu.Unlock()
		return false
	}
	coordinator.rescanNeeded = false
	coordinator.rescanRunning = true
	coordinator.rescans++
	limit := coordinator.queueLimit - len(coordinator.entries)
	tracked := make(map[string]struct{}, len(coordinator.entries))
	for authID := range coordinator.entries {
		tracked[authID] = struct{}{}
	}
	coordinator.mu.Unlock()

	ids, more := coordinator.backend.dirtyResultPersistenceAuthIDs(limit, tracked)
	for _, authID := range ids {
		coordinator.enqueueInternal(authID, true)
	}
	coordinator.mu.Lock()
	coordinator.rescanRunning = false
	coordinator.rescanNeeded = coordinator.rescanNeeded || more
	coordinator.signalLocked()
	coordinator.mu.Unlock()
	return true
}

func (coordinator *resultPersistenceCoordinator) close() {
	if coordinator == nil {
		return
	}
	coordinator.mu.Lock()
	if coordinator.closed {
		coordinator.mu.Unlock()
		return
	}
	coordinator.closing = true
	coordinator.ensureWorkersLocked()
	coordinator.signalLocked()
	coordinator.mu.Unlock()

	drainTimeout := coordinator.drainTimeout
	if drainTimeout <= 0 {
		drainTimeout = resultPersistenceDrainTimeout
	}
	drainDeadline := time.Now().Add(drainTimeout)
	for {
		coordinator.mu.Lock()
		drained := len(coordinator.entries) == 0 && coordinator.active == 0 &&
			!coordinator.rescanNeeded && !coordinator.rescanRunning
		if drained || !time.Now().Before(drainDeadline) {
			if !drained {
				coordinator.drainTimeouts++
				coordinator.abandoned += uint64(len(coordinator.entries))
			}
			coordinator.closed = true
			coordinator.cancel()
			coordinator.signalLocked()
			coordinator.mu.Unlock()
			break
		}
		coordinator.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}

	cancelTimeout := coordinator.cancelTimeout
	if cancelTimeout <= 0 {
		cancelTimeout = resultPersistenceCancelTimeout
	}
	cancelDeadline := time.Now().Add(cancelTimeout)
	for {
		coordinator.mu.Lock()
		workers := coordinator.liveWorkers
		if workers == 0 || !time.Now().Before(cancelDeadline) {
			if workers > 0 {
				coordinator.cancelTimeouts++
			}
			coordinator.mu.Unlock()
			return
		}
		coordinator.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
}

func (coordinator *resultPersistenceCoordinator) snapshot(producers producerCounts) ResultPersistenceMetricsSnapshot {
	if coordinator == nil {
		return ResultPersistenceMetricsSnapshot{}
	}
	coordinator.mu.Lock()
	defer coordinator.mu.Unlock()
	oldest := time.Duration(0)
	now := time.Now()
	for _, authID := range coordinator.queue {
		entry := coordinator.entries[authID]
		if entry == nil || !entry.queued {
			continue
		}
		age := now.Sub(entry.enqueuedAt)
		if age > oldest {
			oldest = age
		}
	}
	return ResultPersistenceMetricsSnapshot{
		Workers:                coordinator.workerLimit,
		QueueLimit:             coordinator.queueLimit,
		Queued:                 int64(len(coordinator.queue)),
		Active:                 int64(coordinator.active),
		OldestQueuedNanos:      int64(oldest),
		Enqueued:               coordinator.enqueued,
		Coalesced:              coordinator.coalesced,
		BackpressureEvents:     coordinator.backpressure,
		Rescans:                coordinator.rescans,
		Persisted:              coordinator.persisted,
		Skipped:                coordinator.skipped,
		Retries:                coordinator.retries,
		Failures:               coordinator.failures,
		Terminal:               coordinator.terminal,
		DrainTimeouts:          coordinator.drainTimeouts,
		CancelTimeouts:         coordinator.cancelTimeouts,
		Abandoned:              coordinator.abandoned,
		PersistenceNanos:       coordinator.persistenceNanos,
		ProducerActive:         producers.active,
		ProducerTimeouts:       producers.timeouts,
		ProducerCancelTimeouts: producers.cancelLimits,
		ProducerAbandoned:      producers.abandoned,
	}
}

func (p *resultPipeline) lockMutation(authID string) func() {
	if p == nil {
		return func() {}
	}
	var hash uint32 = 2166136261
	for index := 0; index < len(authID); index++ {
		hash ^= uint32(authID[index])
		hash *= 16777619
	}
	lock := &p.locks[hash%resultPersistenceLockStripes]
	lock.Lock()
	return lock.Unlock
}
