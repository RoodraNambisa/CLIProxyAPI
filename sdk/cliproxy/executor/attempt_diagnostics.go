package executor

import (
	"context"
	"hash/maphash"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// RequestExecutionDiagnostics records request ownership and upstream commit
// boundaries without attaching provider secrets to usage records.
type RequestExecutionDiagnostics struct {
	mu           sync.Mutex
	committed    bool
	slotConsumed bool
	first        executionAttempt
	current      *executionAttempt
	counts       executionCounts
	trace        attemptTrace
}

// The slot and its transport callbacks share one marker per binding. Keep the
// first marker inline so a request without retries needs no extra allocation.
type executionAttempt struct {
	target       string
	sse          bool
	diagnostics  *RequestExecutionDiagnostics
	credential   uint64
	failureStage string
	errorCode    string
	dispatched   atomic.Bool // Also read while settling usage, without taking the diagnostics lock.
	committed    bool
	number       uint16 // Zero until a dispatch is counted.
	ws           WSTransportInfo
}

type executionCounts struct {
	seed               maphash.Seed
	lastCredential     uint64
	attempts           uint16
	credentialSwitches uint16
}

// ForBootstrapRetry carries only dispatch history into a fresh stream round.
// A late reporter from the old stream cannot change the new round's state.
func (d *RequestExecutionDiagnostics) ForBootstrapRetry() *RequestExecutionDiagnostics {
	next := &RequestExecutionDiagnostics{}
	if d != nil {
		d.mu.Lock()
		next.counts = d.counts
		next.trace.first = d.trace.first
		next.trace.history = d.trace.history
		d.mu.Unlock()
	}
	return next
}

// ClearFailure removes attempt-local failure metadata before the next
// credential attempt while preserving request-level selection and commit
// ownership flags.
func (d *RequestExecutionDiagnostics) ClearFailure() {
	d.SetFailure("", "")
}

// ClearFailureForAttempt keeps a late successful reporter from clearing a
// newer attempt's failure. The transport observations survive success.
func (d *RequestExecutionDiagnostics) ClearFailureForAttempt(ctx context.Context) {
	binding, _ := executionBinding(ctx)
	d.setFailure(binding, "", "")
}

// RequestExecutionDiagnosticsSnapshot is the immutable public view persisted
// with one request usage detail.
type RequestExecutionDiagnosticsSnapshot struct {
	WSTransportInfo
	FailureStage            string
	ErrorCode               string
	CredentialSelected      bool
	UpstreamCommitted       bool
	AuthRequestSlotConsumed bool
	// Attempts counts observed upstream executions, including the first.
	// Zero means no dispatch was observed.
	Attempts uint16
	// CredentialSwitches counts changes between consecutive observed attempts.
	CredentialSwitches uint16
}

// RequestExecutionMetricsSnapshot is a monotonic process-local view of
// request preflight, selection, and upstream commit boundaries.
type RequestExecutionMetricsSnapshot struct {
	PreflightRejected       uint64 `json:"preflight_rejected"`
	AuthSlotReserved        uint64 `json:"auth_slot_reserved"`
	AuthSlotReleased        uint64 `json:"auth_slot_released"`
	UpstreamCommitted       uint64 `json:"upstream_committed"`
	AuthRequestLimited      uint64 `json:"auth_request_limited"`
	SelectedButNotCommitted uint64 `json:"selected_but_not_committed"`
}

// RequestExecutionMetrics owns process-local counters shared by all attempts
// of user model requests. Lifecycle and maintenance traffic must not use it.
type RequestExecutionMetrics struct {
	preflightRejected       atomic.Uint64
	authSlotReserved        atomic.Uint64
	authSlotReleased        atomic.Uint64
	upstreamCommitted       atomic.Uint64
	authRequestLimited      atomic.Uint64
	selectedButNotCommitted atomic.Uint64
}

// RecordPreflightRejected records one request rejected before credential
// selection.
func (m *RequestExecutionMetrics) RecordPreflightRejected() {
	if m != nil {
		m.preflightRejected.Add(1)
	}
}

// RecordAuthRequestLimited records one final request-limit rejection.
func (m *RequestExecutionMetrics) RecordAuthRequestLimited() {
	if m != nil {
		m.authRequestLimited.Add(1)
	}
}

// Snapshot returns the current monotonic counters.
func (m *RequestExecutionMetrics) Snapshot() RequestExecutionMetricsSnapshot {
	if m == nil {
		return RequestExecutionMetricsSnapshot{}
	}
	return RequestExecutionMetricsSnapshot{
		PreflightRejected:       m.preflightRejected.Load(),
		AuthSlotReserved:        m.authSlotReserved.Load(),
		AuthSlotReleased:        m.authSlotReleased.Load(),
		UpstreamCommitted:       m.upstreamCommitted.Load(),
		AuthRequestLimited:      m.authRequestLimited.Load(),
		SelectedButNotCommitted: m.selectedButNotCommitted.Load(),
	}
}

// SetFailure stores the final safe failure classification for the request.
func (d *RequestExecutionDiagnostics) SetFailure(stage, code string) {
	d.setFailure(nil, stage, code)
}

func (d *RequestExecutionDiagnostics) setFailure(binding *executionAttempt, stage, code string) {
	if d == nil {
		return
	}
	d.mu.Lock()
	a := d.attemptLocked(binding)
	a.failureStage = strings.TrimSpace(stage)
	a.errorCode = strings.TrimSpace(code)
	d.mu.Unlock()
}

// Transport callbacks keep the original reservation across retries. A stream
// can also carry just its usage token, or inherit a parent turn's binding.
func executionBinding(ctx context.Context) (*executionAttempt, *upstreamAttemptState) {
	state := usageAttemptState(ctx)
	if state != nil && state.commit.attempt != nil {
		return state.commit.attempt, state
	}
	if attempt := RequestUsageAttemptFromContext(ctx); attempt != nil {
		return attempt.binding, state
	}
	return nil, state
}

func (d *RequestExecutionDiagnostics) attemptLocked(binding *executionAttempt) *executionAttempt {
	if binding != nil && binding.diagnostics == d {
		return binding
	}
	if d.current != nil {
		return d.current
	}
	// Preflight diagnostics use the inline entry until a credential is bound.
	return &d.first
}

func (d *RequestExecutionDiagnostics) beginAttempt(credentialID string) *executionAttempt {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	attempt := &d.first
	if d.current != nil {
		attempt = &executionAttempt{}
	}
	attempt.failureStage, attempt.errorCode = "", ""
	attempt.diagnostics = d
	if credentialID != "" {
		if d.counts.seed == (maphash.Seed{}) {
			d.counts.seed = maphash.MakeSeed()
		}
		attempt.credential = maphash.String(d.counts.seed, credentialID)
	}
	d.current = attempt
	return attempt
}

func (attempt *executionAttempt) markUpstreamCommitted(slotConsumed, dispatched bool) {
	if attempt == nil {
		return
	}
	d := attempt.diagnostics
	d.mu.Lock()
	defer d.mu.Unlock()
	d.committed = true
	d.slotConsumed = d.slotConsumed || slotConsumed
	attempt.committed = true
	if !dispatched || attempt.number != 0 {
		return
	}
	attempt.dispatched.Store(true)
	if d.counts.attempts == math.MaxUint16 {
		return
	}
	d.counts.attempts++
	attempt.number = d.counts.attempts
	d.trace.started = time.Since(attemptClockOrigin)
	if last := d.counts.lastCredential; last != 0 && attempt.credential != 0 && last != attempt.credential {
		d.counts.credentialSwitches++
	}
	d.counts.lastCredential = attempt.credential
}

// CurrentAttemptCommitted reports whether the currently bound credential
// attempt crossed its upstream commit boundary.
func (d *RequestExecutionDiagnostics) CurrentAttemptCommitted() bool {
	if d == nil {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.current != nil && d.current.committed
}

// Snapshot returns a concurrency-safe copy of the current diagnostics.
func (d *RequestExecutionDiagnostics) Snapshot() RequestExecutionDiagnosticsSnapshot {
	return d.SnapshotForAttempt(nil)
}

// SnapshotForAttempt reads the reporting attempt's observations even if a
// later selection has already rebound the slot. Counts remain request-wide.
func (d *RequestExecutionDiagnostics) SnapshotForAttempt(ctx context.Context) RequestExecutionDiagnosticsSnapshot {
	if d == nil {
		return RequestExecutionDiagnosticsSnapshot{}
	}
	binding, _ := executionBinding(ctx)
	d.mu.Lock()
	defer d.mu.Unlock()
	a := d.attemptLocked(binding)
	return RequestExecutionDiagnosticsSnapshot{
		WSTransportInfo:         a.ws.snapshot(),
		FailureStage:            a.failureStage,
		ErrorCode:               a.errorCode,
		CredentialSelected:      d.current != nil,
		UpstreamCommitted:       d.committed,
		AuthRequestSlotConsumed: d.slotConsumed,
		Attempts:                d.counts.attempts,
		CredentialSwitches:      d.counts.credentialSwitches,
	}
}
