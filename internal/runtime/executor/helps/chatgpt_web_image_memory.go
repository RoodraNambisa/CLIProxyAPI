package helps

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

const (
	defaultChatGPTWebImageMemoryBytes = 512 << 20
)

// ErrChatGPTWebImageMemoryQueueFull reports admission overload before work starts.
var ErrChatGPTWebImageMemoryQueueFull = errors.New("chatgpt web image memory wait queue is full")

// ErrChatGPTWebImageMemoryWorkingSetTooLarge reports a single request whose
// retained and transient buffers cannot fit in the configured process budget.
var ErrChatGPTWebImageMemoryWorkingSetTooLarge = errors.New("chatgpt web image request working set exceeds memory capacity")

// ChatGPTWebImageMemoryLeaseSetMetadataKey carries a request-scoped lease set
// from the HTTP image handler into the ChatGPT Web executor.
const ChatGPTWebImageMemoryLeaseSetMetadataKey = "chatgpt_web_image_memory_lease_set"

// ChatGPTWebImageMemoryRuntimeSnapshot describes image post-processing
// admission without exposing request or credential data.
type ChatGPTWebImageMemoryRuntimeSnapshot struct {
	CapacityBytes                 int64  `json:"capacity_bytes"`
	QueueLimit                    int64  `json:"queue_limit"`
	WaitingTasks                  int64  `json:"waiting_tasks"`
	WaitingBytes                  int64  `json:"waiting_bytes"`
	ProcessingTasks               int64  `json:"processing_tasks"`
	ProcessingBytes               int64  `json:"processing_bytes"`
	PeakProcessingBytes           int64  `json:"peak_processing_bytes"`
	Acquisitions                  uint64 `json:"acquisitions"`
	CanceledWaits                 uint64 `json:"canceled_waits"`
	QueueRejected                 uint64 `json:"queue_rejected"`
	ImmediateRejected             uint64 `json:"immediate_rejected"`
	CompletionReservations        int64  `json:"completion_reservations"`
	RevokedCompletionReservations uint64 `json:"revoked_completion_reservations"`
	// BypassedCompletionReservations counts unique request lease sets admitted
	// without an idle reservation while another request owned finalization.
	BypassedCompletionReservations uint64 `json:"bypassed_completion_reservations"`
	FinalizationActive             int64  `json:"finalization_active"`
	FinalizationWaiting            int64  `json:"finalization_waiting"`
}

// ChatGPTWebImageMemoryAdmission bounds concurrent decoded image working sets.
type ChatGPTWebImageMemoryAdmission struct {
	mu         sync.Mutex
	capacity   int64
	used       int64
	queueLimit int64
	waiters    []*chatGPTWebImageMemoryWaiter

	waitingTasks        atomic.Int64
	waitingBytes        atomic.Int64
	processingTasks     atomic.Int64
	processingBytes     atomic.Int64
	peakProcessingBytes atomic.Int64
	acquisitions        atomic.Uint64
	canceledWaits       atomic.Uint64
	queueRejected       atomic.Uint64
	immediateRejected   atomic.Uint64
}

type chatGPTWebImageMemoryWaiter struct {
	ready           chan struct{}
	requestedWeight int64
	creditWeight    int64
	grantWeight     int64
	exact           bool
	err             error
	granted         bool
}

// ChatGPTWebImageMemoryLeaseSet owns all long-lived image buffers for one request.
type ChatGPTWebImageMemoryLeaseSet struct {
	mu                  sync.Mutex
	externallyHeldBytes int64
	inputRelease        func()
	completionRelease   func()
	completionBytes     int64
	completionAvailable int64
	completionRevoked   bool
	completionBypassed  bool
	finalizationOwned   bool
	retainedBytes       int64
	retainedGrantBytes  int64
	pendingRetained     int64
	transientBytes      int64
	transientGrantBytes int64
	exactPending        bool
	exactRetained       bool
	releases            []func()
	released            bool
}

type chatGPTWebImageMemoryLeaseSetContextKey struct{}
type chatGPTWebImageWholeFinalizationContextKey struct{}

type chatGPTWebImageCompletionCoordinator struct {
	mu           sync.Mutex
	turn         chan struct{}
	finalizing   bool
	reservations map[*ChatGPTWebImageMemoryLeaseSet]struct{}

	reservationCount atomic.Int64
	revokedCount     atomic.Uint64
	bypassedCount    atomic.Uint64
	active           atomic.Int64
	waiting          atomic.Int64
}

var defaultChatGPTWebImageMemoryAdmission = NewChatGPTWebImageMemoryAdmission(defaultChatGPTWebImageMemoryBytes)

var defaultChatGPTWebImageCompletionCoordinator = &chatGPTWebImageCompletionCoordinator{
	turn:         make(chan struct{}, 1),
	reservations: make(map[*ChatGPTWebImageMemoryLeaseSet]struct{}),
}

// NewChatGPTWebImageMemoryAdmission creates a resizable admission controller.
// Values below one are normalized to one byte for tests.
func NewChatGPTWebImageMemoryAdmission(capacityBytes int64) *ChatGPTWebImageMemoryAdmission {
	if capacityBytes < 1 {
		capacityBytes = 1
	}
	return &ChatGPTWebImageMemoryAdmission{
		capacity:   capacityBytes,
		queueLimit: int64(chatGPTWebImageMemoryQueueLimit()),
	}
}

// NewChatGPTWebImageMemoryLeaseSet creates an empty request-scoped lease owner.
func NewChatGPTWebImageMemoryLeaseSet() *ChatGPTWebImageMemoryLeaseSet {
	return &ChatGPTWebImageMemoryLeaseSet{}
}

// NewChatGPTWebImageChildMemoryLeaseSet accounts for shared input retained by
// a parallel aggregation parent. Impossible allocations fail rather than wait
// for input that cannot be released until this child completes.
func NewChatGPTWebImageChildMemoryLeaseSet(inputBytes int64) *ChatGPTWebImageMemoryLeaseSet {
	return &ChatGPTWebImageMemoryLeaseSet{externallyHeldBytes: max(inputBytes, 0)}
}

// AcquireChatGPTWebImageMemory reserves estimated decoded image memory. A
// request larger than the controller capacity runs exclusively instead of
// waiting forever for an impossible weight.
func AcquireChatGPTWebImageMemory(ctx context.Context, estimatedBytes int64) (func(), error) {
	return defaultChatGPTWebImageMemoryAdmission.Acquire(ctx, estimatedBytes)
}

// TryAcquireChatGPTWebImageMemory reserves memory without joining the wait queue.
func TryAcquireChatGPTWebImageMemory(estimatedBytes int64) (func(), bool) {
	return defaultChatGPTWebImageMemoryAdmission.TryAcquire(estimatedBytes)
}

// ChatGPTWebImageMemorySnapshot returns process-wide image admission metrics.
func ChatGPTWebImageMemorySnapshot() ChatGPTWebImageMemoryRuntimeSnapshot {
	return defaultChatGPTWebImageMemoryAdmission.Snapshot()
}

// ConfigureChatGPTWebImageMemoryCapacity applies a process-wide byte budget
// without replacing the admission controller or revoking active leases.
func ConfigureChatGPTWebImageMemoryCapacity(capacityBytes int64) {
	defaultChatGPTWebImageMemoryAdmission.Resize(capacityBytes)
}

// Resize updates the admission target in place. Existing leases remain valid;
// queued work resumes in FIFO order when the new target has room.
func (admission *ChatGPTWebImageMemoryAdmission) Resize(capacityBytes int64) {
	if admission == nil {
		return
	}
	if capacityBytes < 1 {
		capacityBytes = 1
	}
	admission.mu.Lock()
	admission.capacity = capacityBytes
	waitingBytes := int64(0)
	for _, waiter := range admission.waiters {
		waiter.grantWeight, waiter.err = admission.waiterGrantLocked(waiter)
		waitingBytes += waiter.grantWeight
	}
	admission.waitingBytes.Store(waitingBytes)
	admission.grantWaitersLocked()
	admission.mu.Unlock()
}

// Acquire reserves estimated decoded image memory until the returned release
// function is called.
func (admission *ChatGPTWebImageMemoryAdmission) Acquire(ctx context.Context, estimatedBytes int64) (func(), error) {
	release, _, err := admission.acquire(ctx, estimatedBytes, 0, false, false)
	return release, err
}

func (admission *ChatGPTWebImageMemoryAdmission) acquireCritical(ctx context.Context, requestedBytes, selfHeldBytes int64) (func(), int64, error) {
	return admission.acquire(ctx, requestedBytes, selfHeldBytes, true, false)
}

func (admission *ChatGPTWebImageMemoryAdmission) acquireExactCritical(ctx context.Context, requestedBytes, selfHeldBytes int64) (func(), int64, error) {
	return admission.acquire(ctx, requestedBytes, selfHeldBytes, true, true)
}

func (admission *ChatGPTWebImageMemoryAdmission) acquire(ctx context.Context, estimatedBytes, selfHeldBytes int64, critical, exact bool) (func(), int64, error) {
	if admission == nil {
		weight := normalizedChatGPTWebImageMemoryRequest(estimatedBytes)
		return func() {}, weight, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		admission.canceledWaits.Add(1)
		return nil, 0, err
	}

	admission.mu.Lock()
	requestedWeight := normalizedChatGPTWebImageMemoryRequest(estimatedBytes)
	creditWeight := max(selfHeldBytes, int64(0))
	waiter := &chatGPTWebImageMemoryWaiter{
		ready:           make(chan struct{}),
		requestedWeight: requestedWeight,
		creditWeight:    creditWeight,
		exact:           exact,
	}
	weight, errWeight := admission.waiterGrantLocked(waiter)
	if errWeight != nil {
		admission.immediateRejected.Add(1)
		admission.mu.Unlock()
		return nil, 0, errWeight
	}
	if len(admission.waiters) == 0 && admission.used <= admission.capacity && admission.used+weight <= admission.capacity {
		if weight > 0 {
			admission.activateLocked(weight)
		}
		admission.mu.Unlock()
		return admission.releaseFunc(weight), weight, nil
	}
	if !critical && int64(len(admission.waiters)) >= admission.queueLimit {
		admission.queueRejected.Add(1)
		admission.mu.Unlock()
		return nil, 0, ErrChatGPTWebImageMemoryQueueFull
	}
	waiter.grantWeight = weight
	admission.waiters = append(admission.waiters, waiter)
	admission.waitingTasks.Add(1)
	admission.waitingBytes.Add(weight)
	admission.mu.Unlock()

	select {
	case <-waiter.ready:
		if err := ctx.Err(); err != nil {
			admission.cancelWaiter(waiter)
			return nil, 0, err
		}
		if waiter.err != nil {
			return nil, 0, waiter.err
		}
		return admission.releaseFunc(waiter.grantWeight), waiter.grantWeight, nil
	case <-ctx.Done():
		admission.cancelWaiter(waiter)
		return nil, 0, ctx.Err()
	}
}

// TryAcquire reserves memory immediately or reports current capacity pressure.
func (admission *ChatGPTWebImageMemoryAdmission) TryAcquire(estimatedBytes int64) (func(), bool) {
	release, _, acquired := admission.tryAcquire(estimatedBytes)
	return release, acquired
}

func (admission *ChatGPTWebImageMemoryAdmission) tryAcquire(estimatedBytes int64) (func(), int64, bool) {
	if admission == nil {
		return func() {}, normalizedChatGPTWebImageMemoryRequest(estimatedBytes), true
	}
	admission.mu.Lock()
	weight := admission.grantWeightLocked(normalizedChatGPTWebImageMemoryRequest(estimatedBytes), 0)
	if len(admission.waiters) > 0 || admission.used+weight > admission.capacity {
		admission.immediateRejected.Add(1)
		admission.mu.Unlock()
		return nil, 0, false
	}
	admission.activateLocked(weight)
	admission.mu.Unlock()
	return admission.releaseFunc(weight), weight, true
}

func (admission *ChatGPTWebImageMemoryAdmission) tryAcquireExact(estimatedBytes int64) (func(), bool) {
	requestedWeight := normalizedChatGPTWebImageMemoryRequest(estimatedBytes)
	if admission == nil {
		return func() {}, true
	}
	admission.mu.Lock()
	if requestedWeight > admission.capacity || len(admission.waiters) > 0 || admission.used+requestedWeight > admission.capacity {
		admission.immediateRejected.Add(1)
		admission.mu.Unlock()
		return nil, false
	}
	admission.activateLocked(requestedWeight)
	admission.mu.Unlock()
	return admission.releaseFunc(requestedWeight), true
}

func normalizedChatGPTWebImageMemoryRequest(estimatedBytes int64) int64 {
	if estimatedBytes < 1 {
		return 1
	}
	return estimatedBytes
}

func (admission *ChatGPTWebImageMemoryAdmission) grantWeightLocked(requestedWeight, creditWeight int64) int64 {
	availableWeight := max(admission.capacity-max(creditWeight, int64(0)), int64(0))
	return min(normalizedChatGPTWebImageMemoryRequest(requestedWeight), availableWeight)
}

func (admission *ChatGPTWebImageMemoryAdmission) waiterGrantLocked(waiter *chatGPTWebImageMemoryWaiter) (int64, error) {
	if waiter == nil {
		return 0, ErrChatGPTWebImageMemoryWorkingSetTooLarge
	}
	if waiter.exact {
		if waiter.requestedWeight > max(admission.capacity-waiter.creditWeight, int64(0)) {
			return 0, ErrChatGPTWebImageMemoryWorkingSetTooLarge
		}
		return waiter.requestedWeight, nil
	}
	return admission.grantWeightLocked(waiter.requestedWeight, waiter.creditWeight), nil
}

func (admission *ChatGPTWebImageMemoryAdmission) currentGrantWeight(requestedWeight, creditWeight int64) int64 {
	if admission == nil {
		return normalizedChatGPTWebImageMemoryRequest(requestedWeight)
	}
	admission.mu.Lock()
	weight := admission.grantWeightLocked(requestedWeight, creditWeight)
	admission.mu.Unlock()
	return weight
}

func (admission *ChatGPTWebImageMemoryAdmission) releaseFunc(weight int64) func() {
	if admission == nil || weight <= 0 {
		return func() {}
	}
	var releaseOnce sync.Once
	return func() {
		releaseOnce.Do(func() {
			admission.mu.Lock()
			admission.deactivateLocked(weight)
			admission.grantWaitersLocked()
			admission.mu.Unlock()
		})
	}
}

func (admission *ChatGPTWebImageMemoryAdmission) cancelWaiter(waiter *chatGPTWebImageMemoryWaiter) {
	admission.mu.Lock()
	defer admission.mu.Unlock()
	if waiter.granted {
		waiter.granted = false
		if waiter.grantWeight > 0 {
			admission.deactivateLocked(waiter.grantWeight)
		}
	} else {
		for index, candidate := range admission.waiters {
			if candidate != waiter {
				continue
			}
			admission.waiters = append(admission.waiters[:index], admission.waiters[index+1:]...)
			admission.waitingTasks.Add(-1)
			admission.waitingBytes.Add(-waiter.grantWeight)
			break
		}
	}
	admission.canceledWaits.Add(1)
	admission.grantWaitersLocked()
}

func (admission *ChatGPTWebImageMemoryAdmission) activateLocked(weight int64) {
	admission.used += weight
	admission.acquisitions.Add(1)
	admission.processingTasks.Add(1)
	processingBytes := admission.processingBytes.Add(weight)
	updateChatGPTWebImageMemoryPeak(&admission.peakProcessingBytes, processingBytes)
}

func (admission *ChatGPTWebImageMemoryAdmission) deactivateLocked(weight int64) {
	admission.used -= weight
	admission.processingBytes.Add(-weight)
	admission.processingTasks.Add(-1)
}

func (admission *ChatGPTWebImageMemoryAdmission) grantWaitersLocked() {
	for len(admission.waiters) > 0 {
		waiter := admission.waiters[0]
		if waiter.err != nil {
			admission.waiters = admission.waiters[1:]
			admission.waitingTasks.Add(-1)
			admission.waitingBytes.Add(-waiter.grantWeight)
			close(waiter.ready)
			continue
		}
		if admission.used > admission.capacity {
			return
		}
		if waiter.grantWeight > 0 && admission.used+waiter.grantWeight > admission.capacity {
			return
		}
		admission.waiters = admission.waiters[1:]
		admission.waitingTasks.Add(-1)
		admission.waitingBytes.Add(-waiter.grantWeight)
		waiter.granted = true
		if waiter.grantWeight > 0 {
			admission.activateLocked(waiter.grantWeight)
		}
		close(waiter.ready)
	}
}
