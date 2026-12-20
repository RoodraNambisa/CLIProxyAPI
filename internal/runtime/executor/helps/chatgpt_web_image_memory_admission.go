package helps

import (
	"context"
	"sync"
)

// Acquire waits for memory and retains the lease until Release is called.
func (leases *ChatGPTWebImageMemoryLeaseSet) Acquire(ctx context.Context, estimatedBytes int64) error {
	if leases == nil {
		release, err := AcquireChatGPTWebImageMemory(ctx, estimatedBytes)
		if err != nil {
			return err
		}
		release()
		return nil
	}
	requestedWeight, pendingWeight, err := leases.reserveRetainedWeight(estimatedBytes)
	if err != nil {
		return err
	}
	borrowed, release, actualWeight, err := leases.acquireLeaseMemory(ctx, requestedWeight)
	if err != nil {
		leases.cancelRetainedWeight(pendingWeight)
		return err
	}
	if err = leases.retain(release, pendingWeight, actualWeight, actualWeight-borrowed); err != nil {
		leases.restoreCompletion(borrowed)
		return err
	}
	return nil
}

// AcquireExact retains one complete working-set grant. Unlike Acquire, it
// never clamps an oversized request to the current process capacity. This is
// used after a completed image has been spooled to disk and its entire
// download/decode/encode/response working set can be estimated as one unit.
func (leases *ChatGPTWebImageMemoryLeaseSet) AcquireExact(ctx context.Context, estimatedBytes int64) error {
	if leases == nil {
		return ErrChatGPTWebImageMemoryWorkingSetTooLarge
	}
	requestedWeight, pendingWeight, err := leases.reserveExactRetainedWeight(estimatedBytes)
	if err != nil {
		return err
	}
	borrowed, release, actualWeight, err := leases.acquireExactLeaseMemory(ctx, requestedWeight)
	if err != nil {
		leases.cancelExactRetainedWeight(pendingWeight)
		return err
	}
	if err = leases.retainExact(release, pendingWeight, actualWeight, actualWeight-borrowed); err != nil {
		leases.restoreCompletion(borrowed)
		return err
	}
	return nil
}

// TryAcquireInput reserves request input memory without joining the weighted
// FIFO wait queue. This prevents large uploads from blocking small requests.
func (leases *ChatGPTWebImageMemoryLeaseSet) TryAcquireInput(estimatedBytes int64) bool {
	release, acquired := TryAcquireChatGPTWebImageMemory(estimatedBytes)
	if !acquired {
		return false
	}
	if leases == nil {
		release()
		return true
	}
	leases.mu.Lock()
	if leases.released || leases.exactPending || leases.exactRetained {
		leases.mu.Unlock()
		release()
		return false
	}
	previous := leases.inputRelease
	leases.inputRelease = release
	leases.mu.Unlock()
	if previous != nil {
		previous()
	}
	return true
}

// TryAcquireInputExact reserves the complete input working set without
// clamping an oversized request to the current process capacity.
func (leases *ChatGPTWebImageMemoryLeaseSet) TryAcquireInputExact(estimatedBytes int64) bool {
	release, acquired := defaultChatGPTWebImageMemoryAdmission.tryAcquireExact(estimatedBytes)
	if !acquired {
		return false
	}
	if leases == nil {
		release()
		return true
	}
	leases.mu.Lock()
	if leases.released || leases.exactPending || leases.exactRetained {
		leases.mu.Unlock()
		release()
		return false
	}
	previous := leases.inputRelease
	leases.inputRelease = release
	leases.mu.Unlock()
	if previous != nil {
		previous()
	}
	return true
}

// TryReserveCompletion holds a small allowance before upstream image work so
// polling and completion do not discover total local exhaustion after generation.
func (leases *ChatGPTWebImageMemoryLeaseSet) TryReserveCompletion(estimatedBytes int64) bool {
	if leases == nil || estimatedBytes <= 0 {
		return true
	}
	requestedWeight := normalizedChatGPTWebImageMemoryRequest(estimatedBytes)
	targetWeight := defaultChatGPTWebImageMemoryAdmission.currentGrantWeight(requestedWeight, 0)
	coordinator := defaultChatGPTWebImageCompletionCoordinator
	coordinator.mu.Lock()
	defer coordinator.mu.Unlock()
	leases.mu.Lock()
	if leases.released || leases.exactPending || leases.exactRetained {
		leases.mu.Unlock()
		return false
	}
	if leases.completionRelease != nil {
		reserved := !leases.completionRevoked && leases.completionBytes >= targetWeight
		leases.mu.Unlock()
		return reserved
	}
	// The active finalizer already owns forward progress and revokes idle
	// reservations. Admit new bounded executions without another reservation
	// instead of turning its entire critical section into a zero-capacity window.
	// Their pre-finalization transient allocations remain non-blocking, so they
	// cannot reintroduce a reservation hold-and-wait cycle.
	if coordinator.finalizing {
		firstBypass := !leases.completionBypassed
		leases.completionBypassed = true
		leases.mu.Unlock()
		if firstBypass {
			coordinator.bypassedCount.Add(1)
		}
		return true
	}
	leases.mu.Unlock()
	release, actualWeight, acquired := defaultChatGPTWebImageMemoryAdmission.tryAcquire(requestedWeight)
	if !acquired {
		return false
	}
	leases.mu.Lock()
	if leases.released {
		leases.mu.Unlock()
		release()
		return false
	}
	if leases.completionRelease != nil {
		reserved := leases.completionBytes >= actualWeight
		leases.mu.Unlock()
		release()
		return reserved
	}
	leases.completionRelease = release
	leases.completionBytes = actualWeight
	leases.completionAvailable = actualWeight
	leases.completionRevoked = false
	leases.mu.Unlock()
	if _, exists := coordinator.reservations[leases]; !exists {
		coordinator.reservations[leases] = struct{}{}
		coordinator.reservationCount.Add(1)
	}
	return true
}

// BeginFinalization serializes ownership of retained completion buffers. It
// revokes idle reservations from other in-flight requests before this request
// can hold a download while waiting for decode or encode memory.
func (leases *ChatGPTWebImageMemoryLeaseSet) BeginFinalization(ctx context.Context) (func(), error) {
	if leases == nil {
		return func() {}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	leases.mu.Lock()
	if leases.released {
		leases.mu.Unlock()
		return nil, context.Canceled
	}
	leases.mu.Unlock()

	coordinator := defaultChatGPTWebImageCompletionCoordinator
	coordinator.waiting.Add(1)
	select {
	case coordinator.turn <- struct{}{}:
		coordinator.waiting.Add(-1)
	case <-ctx.Done():
		coordinator.waiting.Add(-1)
		return nil, ctx.Err()
	}
	coordinator.active.Add(1)
	coordinator.mu.Lock()
	coordinator.finalizing = true
	others := make([]*ChatGPTWebImageMemoryLeaseSet, 0, len(coordinator.reservations))
	for candidate := range coordinator.reservations {
		if candidate != leases {
			others = append(others, candidate)
		}
	}
	coordinator.mu.Unlock()
	for _, candidate := range others {
		candidate.revokeCompletionReservation()
	}

	var releaseOnce sync.Once
	releaseTurn := func() {
		releaseOnce.Do(func() {
			leases.mu.Lock()
			leases.finalizationOwned = false
			leases.mu.Unlock()
			coordinator.mu.Lock()
			coordinator.finalizing = false
			coordinator.mu.Unlock()
			coordinator.active.Add(-1)
			<-coordinator.turn
		})
	}
	leases.mu.Lock()
	released := leases.released
	if !released {
		leases.finalizationOwned = true
	}
	leases.mu.Unlock()
	if released {
		releaseTurn()
		return nil, context.Canceled
	}
	return releaseTurn, nil
}

func (leases *ChatGPTWebImageMemoryLeaseSet) revokeCompletionReservation() {
	if leases == nil {
		return
	}
	var release func()
	leases.mu.Lock()
	if leases.completionRelease != nil {
		leases.completionRevoked = true
		if leases.completionAvailable >= leases.completionBytes {
			release = leases.detachCompletionReservationLocked()
		}
	}
	leases.mu.Unlock()
	if release != nil {
		unregisterChatGPTWebImageCompletionReservation(leases, true)
		release()
	}
}

func (leases *ChatGPTWebImageMemoryLeaseSet) detachCompletionReservationLocked() func() {
	release := leases.completionRelease
	leases.completionRelease = nil
	leases.completionBytes = 0
	leases.completionAvailable = 0
	leases.completionRevoked = false
	return release
}

func unregisterChatGPTWebImageCompletionReservation(leases *ChatGPTWebImageMemoryLeaseSet, revoked bool) {
	coordinator := defaultChatGPTWebImageCompletionCoordinator
	coordinator.mu.Lock()
	if _, exists := coordinator.reservations[leases]; exists {
		delete(coordinator.reservations, leases)
		coordinator.reservationCount.Add(-1)
		if revoked {
			coordinator.revokedCount.Add(1)
		}
	}
	coordinator.mu.Unlock()
}

// ReleaseInput drops multipart, data URL, and normalized request allowances.
func (leases *ChatGPTWebImageMemoryLeaseSet) ReleaseInput() {
	if leases == nil {
		return
	}
	leases.mu.Lock()
	release := leases.inputRelease
	leases.inputRelease = nil
	leases.mu.Unlock()
	if release != nil {
		release()
	}
}
