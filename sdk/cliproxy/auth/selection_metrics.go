package auth

import (
	"sync/atomic"
	"time"
)

// The SDK aggregate is monotonic. The management API reads the scope of
// the manager it serves. Do not retain managers in a process registry.
type selectionCounter struct {
	value     atomic.Uint64
	aggregate *selectionCounter
}

func (c *selectionCounter) Add(n uint64) {
	c.value.Add(n)
	if c.aggregate != nil {
		c.aggregate.value.Add(n)
	}
}

func (c *selectionCounter) Load() uint64 { return c.value.Load() }

var selectionRuntime selectionCounters

func newSelectionCounters() *selectionCounters {
	return &selectionCounters{
		schedulerLockWait:  selectionCounter{aggregate: &selectionRuntime.schedulerLockWait},
		providerLockWait:   selectionCounter{aggregate: &selectionRuntime.providerLockWait},
		candidateNanos:     selectionCounter{aggregate: &selectionRuntime.candidateNanos},
		reservationNanos:   selectionCounter{aggregate: &selectionRuntime.reservationNanos},
		cloneNanos:         selectionCounter{aggregate: &selectionRuntime.cloneNanos},
		fastPaths:          selectionCounter{aggregate: &selectionRuntime.fastPaths},
		compatibilityPaths: selectionCounter{aggregate: &selectionRuntime.compatibilityPaths},
		candidates:         selectionCounter{aggregate: &selectionRuntime.candidates},
		reservations:       selectionCounter{aggregate: &selectionRuntime.reservations},
		clones:             selectionCounter{aggregate: &selectionRuntime.clones},
		exclusions:         selectionCounter{aggregate: &selectionRuntime.exclusions},
		indexRebuilds:      selectionCounter{aggregate: &selectionRuntime.indexRebuilds},
	}
}

func (l *authRequestWindowLimiter) counters() *selectionCounters {
	if l == nil || l.selections == nil {
		return &selectionRuntime
	}
	return l.selections
}

func (m *Manager) selectionCounters() *selectionCounters {
	if m == nil || m.scheduler == nil {
		return &selectionRuntime
	}
	return m.scheduler.requestLimiter.counters()
}

// SelectionMetricsSnapshot reports the costs recorded by this manager only.
func (m *Manager) SelectionMetricsSnapshot() SelectionRuntimeSnapshot {
	if m == nil || m.scheduler == nil || m.scheduler.requestLimiter == nil || m.scheduler.requestLimiter.selections == nil {
		return SelectionRuntimeSnapshot{}
	}
	return m.selectionCounters().snapshot()
}

type selectionCounters struct {
	schedulerLockWait, providerLockWait, candidateNanos, reservationNanos, cloneNanos          selectionCounter
	fastPaths, compatibilityPaths, candidates, reservations, clones, exclusions, indexRebuilds selectionCounter
}

// SelectionRuntimeSnapshot contains cumulative selection costs.
// Candidate time includes reservation time; these nested measurements must not
// be added together. No credential identity or high-cardinality label is used.
type SelectionRuntimeSnapshot struct {
	SchedulerLockWaitNanos uint64 `json:"scheduler_lock_wait_nanos"`
	ProviderLockWaitNanos  uint64 `json:"provider_lock_wait_nanos"`
	CandidateCheckNanos    uint64 `json:"candidate_check_nanos"`
	ReservationNanos       uint64 `json:"reservation_nanos"`
	CloneNanos             uint64 `json:"clone_nanos"`
	FastPaths              uint64 `json:"fast_paths"`
	CompatibilityPaths     uint64 `json:"compatibility_paths"`
	CandidateChecks        uint64 `json:"candidate_checks"`
	Reservations           uint64 `json:"reservations"`
	Clones                 uint64 `json:"clones"`
	Exclusions             uint64 `json:"request_limit_exclusions"`
	IndexRebuilds          uint64 `json:"request_limit_index_rebuilds"`
}

// SelectionMetricsSnapshot returns cumulative costs across all managers.
func SelectionMetricsSnapshot() SelectionRuntimeSnapshot { return selectionRuntime.snapshot() }

func (c *selectionCounters) snapshot() SelectionRuntimeSnapshot {
	return SelectionRuntimeSnapshot{
		SchedulerLockWaitNanos: c.schedulerLockWait.Load(), ProviderLockWaitNanos: c.providerLockWait.Load(),
		CandidateCheckNanos: c.candidateNanos.Load(), ReservationNanos: c.reservationNanos.Load(), CloneNanos: c.cloneNanos.Load(),
		FastPaths: c.fastPaths.Load(), CompatibilityPaths: c.compatibilityPaths.Load(), CandidateChecks: c.candidates.Load(),
		Reservations: c.reservations.Load(), Clones: c.clones.Load(), Exclusions: c.exclusions.Load(), IndexRebuilds: c.indexRebuilds.Load(),
	}
}

func observeSelectionTime(counter *selectionCounter, start time.Time) {
	counter.Add(uint64(max(0, time.Since(start).Nanoseconds())))
}
