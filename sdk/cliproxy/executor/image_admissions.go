package executor

import (
	"context"
	"sync"
	"time"
)

// ImageAdmissions owns a single set of execution, completion and polling
// queues and their measurements. Construct one per independent budget.
// Requests already holding a grant keep it across a configuration change.
type ImageAdmissions struct {
	bootstrap                                   imageBootstrapCounters
	execution, finalizer, poll, memoryFinalizer *imageExecutionAdmission
	breaker                                     *imagePollStallBreaker
	phases                                      *imageRequestPhaseObserver
	rolling                                     *imageRequestPhaseRollingSampler
}

// NewImageAdmissions constructs independent gates for image requests.
func NewImageAdmissions() *ImageAdmissions {
	return &ImageAdmissions{
		execution:       newImageExecutionAdmission(),
		finalizer:       newImageExecutionAdmission(),
		poll:            newConfiguredImageExecutionAdmission(64, 128),
		breaker:         newImagePollStallBreaker(time.Now),
		memoryFinalizer: newConfiguredImageExecutionAdmission(1, 64),
		phases:          newImageRequestPhaseObserver(),
		rolling:         newImageRequestPhaseRollingSampler(time.Minute, 128),
	}
}

var defaultImageAdmissions = NewImageAdmissions()

// DefaultImageAdmissions is the compatibility scope used by package-level
// functions. Embedded services construct their own ImageAdmissions.
func DefaultImageAdmissions() *ImageAdmissions { return defaultImageAdmissions }

func (r *ImageAdmissions) Configure(maxInFlight, queueLimit, maxFinalizers int) {
	r.execution.configure(maxInFlight, queueLimit)
	activeExecution := r.execution.snapshot().Active
	finalizerQueueLimit := max(maxInFlight, activeExecution)
	r.finalizer.configure(maxFinalizers, finalizerQueueLimit)
}

func (r *ImageAdmissions) ConfigureRuntime(maxInFlight, pollConcurrency, memoryFinalizerConcurrency int) {
	activeExecution := r.execution.snapshot().Active
	queueLimit := max(maxInFlight, activeExecution)
	pollQueueLimit := queueLimit
	if queueLimit <= int(^uint(0)>>1)/2 {
		pollQueueLimit = queueLimit * 2
	} else {
		pollQueueLimit = int(^uint(0) >> 1)
	}
	r.poll.configure(pollConcurrency, pollQueueLimit)
	r.memoryFinalizer.configure(memoryFinalizerConcurrency, queueLimit)
}

func (r *ImageAdmissions) ConfigurePollBreaker(enabled bool, stallDuration time.Duration) {
	r.breaker.configure(enabled, stallDuration)
}

func (r *ImageAdmissions) AcquireExecution(ctx context.Context, wait time.Duration) (func(), error) {
	if r.breaker.reject(r.poll.snapshot()) {
		return nil, &ImagePollStallError{}
	}
	release, err := r.execution.acquire(ctx, wait)
	if err != nil {
		return nil, err
	}
	if r.breaker.reject(r.poll.snapshot()) {
		release()
		return nil, &ImagePollStallError{}
	}
	return release, nil
}

func (r *ImageAdmissions) AcquireFinalizer(ctx context.Context) (func(), error) {
	return r.finalizer.acquire(ctx, -1)
}

func (r *ImageAdmissions) AcquirePoll(ctx context.Context) (func(), error) {
	release, err := r.poll.acquire(ctx, -1)
	if err != nil {
		return nil, err
	}
	r.breaker.observeAdmission(r.poll.snapshot())
	var once sync.Once
	return func() {
		once.Do(func() {
			release()
			r.breaker.observeAdmission(r.poll.snapshot())
		})
	}, nil
}

func (r *ImageAdmissions) ObservePollCompletion(canceled bool) {
	r.breaker.observeCompletion(canceled, r.poll.snapshot())
}

func (r *ImageAdmissions) AcquireMemoryFinalizer(ctx context.Context) (func(), error) {
	return r.memoryFinalizer.acquire(ctx, -1)
}

func (r *ImageAdmissions) ExecutionSnapshot() ImageExecutionAdmissionSnapshot {
	return r.execution.snapshot()
}

func (r *ImageAdmissions) FinalizerSnapshot() ImageExecutionAdmissionSnapshot {
	return r.finalizer.snapshot()
}

func (r *ImageAdmissions) PollSnapshot() ImageExecutionAdmissionSnapshot {
	return r.poll.snapshot()
}

func (r *ImageAdmissions) PollBreakerSnapshot() ImagePollStallBreakerSnapshot {
	return r.breaker.snapshot(r.poll.snapshot())
}

func (r *ImageAdmissions) MemoryFinalizerSnapshot() ImageExecutionAdmissionSnapshot {
	return r.memoryFinalizer.snapshot()
}

func (r *ImageAdmissions) PhaseObserver() RequestPhaseObserver {
	return r.phases
}

func (r *ImageAdmissions) PhaseSnapshot() map[string]ImageRequestPhaseMetricSnapshot {
	snapshot := make(map[string]ImageRequestPhaseMetricSnapshot, len(r.phases.metrics))
	for name, metric := range r.phases.metrics {
		value := ImageRequestPhaseMetricSnapshot{
			Count:                   metric.count.Load(),
			TotalNanos:              metric.totalNanos.Load(),
			MaxNanos:                metric.maxNanos.Load(),
			UpTo1Millisecond:        metric.buckets[0].Load(),
			Over1To10Milliseconds:   metric.buckets[1].Load(),
			Over10To100Milliseconds: metric.buckets[2].Load(),
			Over100MillisecondsTo1S: metric.buckets[3].Load(),
			Over1To10Seconds:        metric.buckets[4].Load(),
			Over10Seconds:           metric.buckets[5].Load(),
		}
		snapshot[name] = value
	}
	return snapshot
}

func (r *ImageAdmissions) RollingPhaseSnapshot() ImageRequestPhaseRollingSnapshot {
	return r.rolling.observe(time.Now(), r.PhaseSnapshot())
}
