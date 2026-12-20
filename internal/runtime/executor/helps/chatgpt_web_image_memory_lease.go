package helps

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
)

// AcquireTransient borrows completion allowance during finalization. Before
// finalization it either uses a fully funded allowance or acquires immediately,
// so ordinary polling cannot hold a partial allowance while blocking finalizers.
func (leases *ChatGPTWebImageMemoryLeaseSet) AcquireTransient(ctx context.Context, estimatedBytes int64) (func(), error) {
	if leases == nil {
		return AcquireChatGPTWebImageMemory(ctx, estimatedBytes)
	}
	requestedWeight, pendingWeight, err := leases.reserveTransientWeight(estimatedBytes)
	if err != nil {
		return nil, err
	}
	borrowed, releaseMemory, actualWeight, err := leases.acquireLeaseMemory(ctx, requestedWeight)
	if err != nil {
		leases.releaseTransientWeight(pendingWeight, 0)
		return nil, err
	}
	grantedWeight := actualWeight - borrowed
	if err = leases.commitTransientWeight(pendingWeight, actualWeight, grantedWeight); err != nil {
		if releaseMemory != nil {
			releaseMemory()
		}
		leases.restoreCompletion(borrowed)
		return nil, err
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			if releaseMemory != nil {
				releaseMemory()
			}
			leases.restoreCompletion(borrowed)
			leases.releaseTransientWeight(actualWeight, grantedWeight)
		})
	}, nil
}

func (leases *ChatGPTWebImageMemoryLeaseSet) reserveRetainedWeight(estimatedBytes int64) (int64, int64, error) {
	requestedWeight, weight, capacity := normalizedChatGPTWebImageLeaseWeight(estimatedBytes)
	capacity -= leases.externallyHeldBytes
	leases.mu.Lock()
	defer leases.mu.Unlock()
	if leases.released {
		return 0, 0, context.Canceled
	}
	if leases.exactPending || leases.exactRetained {
		return 0, 0, ErrChatGPTWebImageMemoryWorkingSetTooLarge
	}
	used := leases.retainedBytes + leases.pendingRetained + leases.transientBytes
	if used > capacity || weight > capacity-used {
		return 0, 0, ErrChatGPTWebImageMemoryWorkingSetTooLarge
	}
	leases.pendingRetained += weight
	return requestedWeight, weight, nil
}

func (leases *ChatGPTWebImageMemoryLeaseSet) reserveExactRetainedWeight(estimatedBytes int64) (int64, int64, error) {
	requestedWeight := normalizedChatGPTWebImageMemoryRequest(estimatedBytes)
	capacity := ChatGPTWebImageMemorySnapshot().CapacityBytes
	if capacity < 1 {
		capacity = 1
	}
	capacity -= leases.externallyHeldBytes
	leases.mu.Lock()
	defer leases.mu.Unlock()
	if leases.released {
		return 0, 0, context.Canceled
	}
	if leases.inputRelease != nil || leases.exactPending || leases.exactRetained ||
		leases.retainedBytes != 0 || leases.pendingRetained != 0 || leases.transientBytes != 0 {
		return 0, 0, ErrChatGPTWebImageMemoryWorkingSetTooLarge
	}
	if requestedWeight > capacity {
		return 0, 0, ErrChatGPTWebImageMemoryWorkingSetTooLarge
	}
	leases.exactPending = true
	leases.pendingRetained += requestedWeight
	return requestedWeight, requestedWeight, nil
}

func (leases *ChatGPTWebImageMemoryLeaseSet) cancelExactRetainedWeight(weight int64) {
	if leases == nil || weight <= 0 {
		return
	}
	leases.mu.Lock()
	if !leases.released {
		leases.pendingRetained -= weight
		leases.exactPending = false
	}
	leases.mu.Unlock()
}

func (leases *ChatGPTWebImageMemoryLeaseSet) cancelRetainedWeight(weight int64) {
	if leases == nil || weight <= 0 {
		return
	}
	leases.mu.Lock()
	if !leases.released {
		leases.pendingRetained -= weight
	}
	leases.mu.Unlock()
}

func (leases *ChatGPTWebImageMemoryLeaseSet) reserveTransientWeight(estimatedBytes int64) (int64, int64, error) {
	requestedWeight, weight, capacity := normalizedChatGPTWebImageLeaseWeight(estimatedBytes)
	capacity -= leases.externallyHeldBytes
	leases.mu.Lock()
	defer leases.mu.Unlock()
	if leases.released {
		return 0, 0, context.Canceled
	}
	if leases.exactPending || leases.exactRetained {
		return 0, 0, ErrChatGPTWebImageMemoryWorkingSetTooLarge
	}
	used := leases.retainedBytes + leases.pendingRetained + leases.transientBytes
	if used > capacity || weight > capacity-used {
		return 0, 0, ErrChatGPTWebImageMemoryWorkingSetTooLarge
	}
	leases.transientBytes += weight
	return requestedWeight, weight, nil
}

func (leases *ChatGPTWebImageMemoryLeaseSet) commitTransientWeight(pendingWeight, actualWeight, grantedWeight int64) error {
	leases.mu.Lock()
	defer leases.mu.Unlock()
	if leases.released {
		leases.transientBytes -= pendingWeight
		return context.Canceled
	}
	leases.transientBytes += actualWeight - pendingWeight
	leases.transientGrantBytes += grantedWeight
	return nil
}

func (leases *ChatGPTWebImageMemoryLeaseSet) releaseTransientWeight(weight, grantedWeight int64) {
	if leases == nil || weight <= 0 {
		return
	}
	leases.mu.Lock()
	leases.transientBytes -= weight
	leases.transientGrantBytes -= grantedWeight
	leases.mu.Unlock()
}

func normalizedChatGPTWebImageLeaseWeight(estimatedBytes int64) (int64, int64, int64) {
	capacity := ChatGPTWebImageMemorySnapshot().CapacityBytes
	if capacity < 1 {
		capacity = 1
	}
	requestedWeight := normalizedChatGPTWebImageMemoryRequest(estimatedBytes)
	weight := requestedWeight
	if weight > capacity {
		weight = capacity
	}
	return requestedWeight, weight, capacity
}

func (leases *ChatGPTWebImageMemoryLeaseSet) acquireLeaseMemory(ctx context.Context, requestedWeight int64) (int64, func(), int64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	targetWeight := defaultChatGPTWebImageMemoryAdmission.currentGrantWeight(requestedWeight, 0)
	leases.mu.Lock()
	if leases.released {
		leases.mu.Unlock()
		return 0, nil, 0, context.Canceled
	}
	critical := leases.finalizationOwned
	if !critical && !leases.completionRevoked && leases.completionAvailable >= targetWeight {
		leases.completionAvailable -= targetWeight
		leases.mu.Unlock()
		return targetWeight, nil, targetWeight, nil
	}
	leases.mu.Unlock()
	if !critical {
		if err := ctx.Err(); err != nil {
			return 0, nil, 0, err
		}
		release, actualWeight, acquired := defaultChatGPTWebImageMemoryAdmission.tryAcquire(requestedWeight)
		if !acquired {
			return 0, nil, 0, ErrChatGPTWebImageMemoryQueueFull
		}
		return 0, release, actualWeight, nil
	}
	borrowed, selfHeldWeight, err := leases.borrowCompletion(requestedWeight)
	if err != nil {
		return 0, nil, 0, err
	}
	remainingWeight := max(requestedWeight-borrowed, int64(0))
	if remainingWeight == 0 {
		return borrowed, nil, borrowed, nil
	}
	release, grantedWeight, err := defaultChatGPTWebImageMemoryAdmission.acquireCritical(ctx, remainingWeight, selfHeldWeight)
	if err != nil {
		leases.restoreCompletion(borrowed)
		return 0, nil, 0, err
	}
	return borrowed, release, borrowed + grantedWeight, nil
}

func (leases *ChatGPTWebImageMemoryLeaseSet) acquireExactLeaseMemory(ctx context.Context, requestedWeight int64) (int64, func(), int64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	leases.mu.Lock()
	if leases.released {
		leases.mu.Unlock()
		return 0, nil, 0, context.Canceled
	}
	critical := leases.finalizationOwned
	leases.mu.Unlock()
	if !critical {
		return 0, nil, 0, ErrChatGPTWebImageMemoryWorkingSetTooLarge
	}
	borrowed, selfHeldWeight, err := leases.borrowCompletion(requestedWeight)
	if err != nil {
		return 0, nil, 0, err
	}
	remainingWeight := max(requestedWeight-borrowed, int64(0))
	if remainingWeight == 0 {
		return borrowed, nil, borrowed, nil
	}
	release, grantedWeight, err := defaultChatGPTWebImageMemoryAdmission.acquireExactCritical(ctx, remainingWeight, selfHeldWeight)
	if err != nil {
		leases.restoreCompletion(borrowed)
		return 0, nil, 0, err
	}
	return borrowed, release, borrowed + grantedWeight, nil
}

func (leases *ChatGPTWebImageMemoryLeaseSet) borrowCompletion(estimatedBytes int64) (int64, int64, error) {
	if leases == nil {
		return 0, 0, nil
	}
	weight := defaultChatGPTWebImageMemoryAdmission.currentGrantWeight(estimatedBytes, 0)
	leases.mu.Lock()
	defer leases.mu.Unlock()
	if leases.released {
		return 0, 0, context.Canceled
	}
	selfHeldWeight := leases.completionBytes + leases.retainedGrantBytes + leases.transientGrantBytes
	if leases.completionRevoked {
		return 0, selfHeldWeight, nil
	}
	borrowed := min(weight, leases.completionAvailable)
	leases.completionAvailable -= borrowed
	return borrowed, selfHeldWeight, nil
}

func (leases *ChatGPTWebImageMemoryLeaseSet) restoreCompletion(bytes int64) {
	if leases == nil || bytes <= 0 {
		return
	}
	var release func()
	leases.mu.Lock()
	if !leases.released {
		leases.completionAvailable += bytes
		if leases.completionAvailable > leases.completionBytes {
			leases.completionAvailable = leases.completionBytes
		}
		if leases.completionRevoked && leases.completionAvailable >= leases.completionBytes {
			release = leases.detachCompletionReservationLocked()
		}
	}
	leases.mu.Unlock()
	if release != nil {
		unregisterChatGPTWebImageCompletionReservation(leases, true)
		release()
	}
}

func (leases *ChatGPTWebImageMemoryLeaseSet) retain(release func(), pendingWeight, actualWeight, grantedWeight int64) error {
	if leases == nil {
		if release != nil {
			release()
		}
		return nil
	}
	leases.mu.Lock()
	if leases.released {
		leases.mu.Unlock()
		if release != nil {
			release()
		}
		return context.Canceled
	}
	leases.pendingRetained -= pendingWeight
	leases.retainedBytes += actualWeight
	leases.retainedGrantBytes += grantedWeight
	if release != nil {
		leases.releases = append(leases.releases, release)
	}
	leases.mu.Unlock()
	return nil
}

func (leases *ChatGPTWebImageMemoryLeaseSet) retainExact(release func(), pendingWeight, actualWeight, grantedWeight int64) error {
	if leases == nil {
		if release != nil {
			release()
		}
		return nil
	}
	leases.mu.Lock()
	if leases.released {
		leases.mu.Unlock()
		if release != nil {
			release()
		}
		return context.Canceled
	}
	if !leases.exactPending || leases.exactRetained {
		leases.mu.Unlock()
		if release != nil {
			release()
		}
		return ErrChatGPTWebImageMemoryWorkingSetTooLarge
	}
	leases.pendingRetained -= pendingWeight
	leases.retainedBytes += actualWeight
	leases.retainedGrantBytes += grantedWeight
	leases.exactPending = false
	leases.exactRetained = true
	if release != nil {
		leases.releases = append(leases.releases, release)
	}
	leases.mu.Unlock()
	return nil
}

// Release drops every retained request buffer lease exactly once.
func (leases *ChatGPTWebImageMemoryLeaseSet) Release() {
	if leases == nil {
		return
	}
	leases.mu.Lock()
	if leases.released {
		leases.mu.Unlock()
		return
	}
	leases.released = true
	inputRelease := leases.inputRelease
	leases.inputRelease = nil
	completionWasRevoked := leases.completionRevoked
	completionRelease := leases.detachCompletionReservationLocked()
	releases := leases.releases
	leases.releases = nil
	leases.retainedBytes = 0
	leases.retainedGrantBytes = 0
	leases.pendingRetained = 0
	leases.exactPending = false
	leases.exactRetained = false
	leases.mu.Unlock()
	unregisterChatGPTWebImageCompletionReservation(leases, completionWasRevoked)
	for index := len(releases) - 1; index >= 0; index-- {
		release := releases[index]
		if release != nil {
			release()
		}
	}
	if completionRelease != nil {
		completionRelease()
	}
	if inputRelease != nil {
		inputRelease()
	}
}

// ChatGPTWebImageMemoryLeaseSetFromMetadata returns the request lease owner.
func ChatGPTWebImageMemoryLeaseSetFromMetadata(metadata map[string]any) *ChatGPTWebImageMemoryLeaseSet {
	if len(metadata) == 0 {
		return nil
	}
	leases, _ := metadata[ChatGPTWebImageMemoryLeaseSetMetadataKey].(*ChatGPTWebImageMemoryLeaseSet)
	return leases
}

// WithChatGPTWebImageMemoryLeaseSet attaches request-owned memory leases.
func WithChatGPTWebImageMemoryLeaseSet(ctx context.Context, leases *ChatGPTWebImageMemoryLeaseSet) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if leases == nil {
		return ctx
	}
	return context.WithValue(ctx, chatGPTWebImageMemoryLeaseSetContextKey{}, leases)
}

// ChatGPTWebImageMemoryLeaseSetFromContext returns request-owned memory leases.
func ChatGPTWebImageMemoryLeaseSetFromContext(ctx context.Context) *ChatGPTWebImageMemoryLeaseSet {
	if ctx == nil {
		return nil
	}
	leases, _ := ctx.Value(chatGPTWebImageMemoryLeaseSetContextKey{}).(*ChatGPTWebImageMemoryLeaseSet)
	return leases
}

// WithChatGPTWebImageWholeFinalization marks a context whose complete
// download/decode/encode and response materialization working set has already
// been admitted as one indivisible lease.
func WithChatGPTWebImageWholeFinalization(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, chatGPTWebImageWholeFinalizationContextKey{}, true)
}

// ChatGPTWebImageWholeFinalizationFromContext reports whether nested image
// operations must consume an already admitted whole-finalization workspace.
func ChatGPTWebImageWholeFinalizationFromContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	admitted, _ := ctx.Value(chatGPTWebImageWholeFinalizationContextKey{}).(bool)
	return admitted
}

// Snapshot returns a point-in-time view of the controller.
func (admission *ChatGPTWebImageMemoryAdmission) Snapshot() ChatGPTWebImageMemoryRuntimeSnapshot {
	if admission == nil {
		return ChatGPTWebImageMemoryRuntimeSnapshot{}
	}
	admission.mu.Lock()
	capacity := admission.capacity
	queueLimit := admission.queueLimit
	admission.mu.Unlock()
	coordinator := defaultChatGPTWebImageCompletionCoordinator
	return ChatGPTWebImageMemoryRuntimeSnapshot{
		CapacityBytes:                  capacity,
		QueueLimit:                     queueLimit,
		WaitingTasks:                   admission.waitingTasks.Load(),
		WaitingBytes:                   admission.waitingBytes.Load(),
		ProcessingTasks:                admission.processingTasks.Load(),
		ProcessingBytes:                admission.processingBytes.Load(),
		PeakProcessingBytes:            admission.peakProcessingBytes.Load(),
		Acquisitions:                   admission.acquisitions.Load(),
		CanceledWaits:                  admission.canceledWaits.Load(),
		QueueRejected:                  admission.queueRejected.Load(),
		ImmediateRejected:              admission.immediateRejected.Load(),
		CompletionReservations:         coordinator.reservationCount.Load(),
		RevokedCompletionReservations:  coordinator.revokedCount.Load(),
		BypassedCompletionReservations: coordinator.bypassedCount.Load(),
		FinalizationActive:             coordinator.active.Load(),
		FinalizationWaiting:            coordinator.waiting.Load(),
	}
}

func chatGPTWebImageMemoryQueueLimit() int {
	limit := 8 * runtime.GOMAXPROCS(0)
	if limit < 64 {
		return 64
	}
	if limit > 512 {
		return 512
	}
	return limit
}

func updateChatGPTWebImageMemoryPeak(peak *atomic.Int64, value int64) {
	for {
		current := peak.Load()
		if value <= current || peak.CompareAndSwap(current, value) {
			return
		}
	}
}
