package executor

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// AuthRequestSlot carries an attempt-local request-limit reservation from auth
// selection to the executor that owns the upstream commit boundary.
type AuthRequestSlot struct {
	mu                       sync.RWMutex
	reservation              AuthRequestReservation
	diagnostics              *RequestExecutionDiagnostics
	attempt                  *executionAttempt
	metrics                  *RequestExecutionMetrics
	reservationDurationNanos atomic.Uint64
}

// SetDiagnostics binds request-scoped diagnostics before auth selection.
func (s *AuthRequestSlot) SetDiagnostics(diagnostics *RequestExecutionDiagnostics) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.diagnostics = diagnostics
	s.mu.Unlock()
}

// SetMetrics attaches the model-request metrics sink used by this slot.
func (s *AuthRequestSlot) SetMetrics(metrics *RequestExecutionMetrics) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.metrics = metrics
	s.mu.Unlock()
}

// RecordReservationDuration accumulates time spent reserving fixed-window
// request capacity while the scheduler selects a credential.
func (s *AuthRequestSlot) RecordReservationDuration(duration time.Duration) {
	if s == nil || duration <= 0 {
		return
	}
	s.reservationDurationNanos.Add(uint64(duration.Nanoseconds()))
}

// ReservationDurationNanos returns the cumulative request-capacity
// reservation duration for the current downstream request.
func (s *AuthRequestSlot) ReservationDurationNanos() uint64 {
	if s == nil {
		return 0
	}
	return s.reservationDurationNanos.Load()
}

// Bind replaces the previous attempt's reservation with the next one. A still
// pending reservation is released before replacement so retries do not retain
// capacity that never reached an upstream request.
func (s *AuthRequestSlot) Bind(reservation AuthRequestReservation) {
	s.BindCredential(reservation, "")
}

// BindCredential associates a reservation with a routing identity for switch
// counting. Diagnostics retain only a request-local hash of that identity.
func (s *AuthRequestSlot) BindCredential(reservation AuthRequestReservation, credentialID string) {
	if s == nil || reservation == nil {
		return
	}
	s.mu.Lock()
	previous := s.reservation
	s.reservation = reservation
	s.attempt = s.diagnostics.beginAttempt(credentialID)
	metrics := s.metrics
	s.mu.Unlock()
	if metrics != nil && reservation.Consumed() {
		metrics.authSlotReserved.Add(1)
	}
	if previous != nil {
		if previous.Reserved() {
			settleReleasedReservation(previous, metrics)
		}
		if finished, ok := previous.(interface{ Finish() }); ok {
			finished.Finish()
		}
	}
}

func settleReleasedReservation(reservation AuthRequestReservation, metrics *RequestExecutionMetrics) bool {
	if reservation == nil || !reservation.Release() {
		return false
	}
	if metrics != nil {
		metrics.selectedButNotCommitted.Add(1)
		if reservation.Consumed() {
			metrics.authSlotReleased.Add(1)
		}
	}
	return true
}

const (
	requestUsageOutcomeOpen uint8 = iota
	requestUsageOutcomeStreamAccepted
	requestUsageOutcomeAwaitingFailure
	requestUsageOutcomeSucceeded
	requestUsageOutcomeFailed
)

// RequestUsageOutcome coordinates attempt-local usage reporters so an
// internal credential retry cannot publish multiple primary failures for one
// downstream request.
type RequestUsageOutcome struct {
	mu            sync.Mutex
	state         uint8
	bootstrap     bool
	localFailure  bool
	selected      bool // Accepted or canceled stream, including a pending late callback.
	streamAttempt *RequestUsageAttempt
	pending       requestUsagePublication // Latest report while routing is open.
	upstream      requestUsagePublication // Last dispatch, possibly awaiting its reporter.
}

// NewBootstrapUsageOutcome defers one ExecuteStream call's primary record
// until the handler commits the response or replaces this stream.
func NewBootstrapUsageOutcome() *RequestUsageOutcome {
	return &RequestUsageOutcome{bootstrap: true}
}

// ReplaceBootstrap keeps the dispatched failure when a replay fails locally.
// Retire the other round before either can publish a late report.
func (o *RequestUsageOutcome) ReplaceBootstrap(retry *RequestUsageOutcome) *RequestUsageOutcome {
	if retry == nil || retry == o {
		return o
	}
	var observed bool
	if o != nil {
		o.mu.Lock()
		observed = o.streamAttempt.dispatched() || (o.pending.publish != nil && !o.localFailure)
		o.mu.Unlock()
	}
	retry.mu.Lock()
	if !retry.selected && !retry.streamAttempt.dispatched() &&
		(retry.pending.publish == nil || observed && retry.localFailure) {
		retry.pending = requestUsagePublication{}
		retry.upstream = requestUsagePublication{}
		retry.state = requestUsageOutcomeFailed
		retry.mu.Unlock()
		return o
	}
	retry.mu.Unlock()
	if o != nil {
		o.mu.Lock()
		o.state = requestUsageOutcomeFailed
		o.pending = requestUsagePublication{}
		o.upstream = requestUsagePublication{}
		o.mu.Unlock()
	}
	return retry
}

// CommitBootstrap releases the selected round's record. The reporter may
// also finish after this call, including after downstream cancellation.
func (o *RequestUsageOutcome) CommitBootstrap() {
	if o == nil {
		return
	}
	o.mu.Lock()
	if !o.bootstrap {
		o.mu.Unlock()
		return
	}
	o.bootstrap = false
	if o.state == requestUsageOutcomeOpen {
		o.mu.Unlock()
		return
	}
	publish := o.pending.publish
	o.pending = requestUsagePublication{}
	o.mu.Unlock()
	if publish != nil {
		publish()
	}
}

// finishLocked consumes the lock. Never invoke a usage callback under it.
func (o *RequestUsageOutcome) finishLocked(state uint8, publish func()) {
	o.state = state
	o.pending = requestUsagePublication{}
	o.upstream = requestUsagePublication{}
	if o.bootstrap {
		o.pending.publish = publish
		publish = nil
	}
	o.mu.Unlock()
	if publish != nil {
		publish()
	}
}

type requestUsageOutcomeContextKey struct{}
type requestUsageAttemptContextKey struct{}

// RequestUsageAttempt identifies one provider stream attempt within a
// downstream request. Pointer identity is intentionally request-local.
type RequestUsageAttempt struct {
	binding *executionAttempt
}

func (a *RequestUsageAttempt) dispatched() bool {
	return a != nil && a.binding != nil && a.binding.dispatched.Load()
}

func usageAttemptState(ctx context.Context) *upstreamAttemptState {
	if ctx == nil {
		return nil
	}
	state, _ := ctx.Value(upstreamAttemptContextKey{}).(*upstreamAttemptState)
	return state
}

func (s *upstreamAttemptState) localFailure(cause error) bool {
	return s != nil && !s.attempted.Load() && (s.commit.attempt == nil || !s.commit.attempt.dispatched.Load()) &&
		!IsUpstreamAttemptError(cause)
}

// FailureForAttempt reads the reporting binding even if selection has moved
// on. An undispatched retry can inherit a frozen history, but cannot add a
// result or change the duration of an earlier dispatch.
func (d *RequestExecutionDiagnostics) FailureForAttempt(ctx context.Context, cause error) (stage, code string, prior *AttemptHistory) {
	if d == nil {
		return "", "", nil
	}
	binding, state := executionBinding(ctx)
	d.mu.Lock()
	a := d.attemptLocked(binding)
	if binding != nil && binding == d.current && !a.dispatched.Load() {
		prior = d.trace.history
	}
	stage, code = a.failureStage, a.errorCode
	d.mu.Unlock()
	if stage == "" && state != nil {
		if state.localFailure(cause) {
			stage = "execution"
		} else {
			stage = "upstream"
		}
	}
	return stage, code, prior
}

type requestUsagePublication struct {
	attempt *RequestUsageAttempt
	publish func()
}

// WithRequestUsageOutcome returns a context that shares one primary usage
// outcome across every provider attempt belonging to the same request.
func WithRequestUsageOutcome(ctx context.Context, outcome *RequestUsageOutcome) context.Context {
	if ctx == nil || outcome == nil {
		return ctx
	}
	return context.WithValue(ctx, requestUsageOutcomeContextKey{}, outcome)
}

// RequestUsageOutcomeFromContext returns the request-scoped primary usage
// outcome installed by Manager.
func RequestUsageOutcomeFromContext(ctx context.Context) *RequestUsageOutcome {
	if ctx == nil {
		return nil
	}
	outcome, _ := ctx.Value(requestUsageOutcomeContextKey{}).(*RequestUsageOutcome)
	return outcome
}

// WithRequestUsageAttempt returns a child context and an opaque attempt token
// used to distinguish an accepted stream from superseded provider attempts.
func WithRequestUsageAttempt(ctx context.Context) (context.Context, *RequestUsageAttempt) {
	attempt := &RequestUsageAttempt{}
	if ctx == nil {
		return ctx, attempt
	}
	// Capture this binding before the next credential can replace it.
	// Cancellation or a first-chunk error may precede the usage callback.
	if d := RequestExecutionDiagnosticsFromContext(ctx); d != nil {
		d.mu.Lock()
		attempt.binding = d.current
		d.mu.Unlock()
	}
	if outcome := RequestUsageOutcomeFromContext(ctx); outcome != nil {
		outcome.mu.Lock()
		if outcome.state == requestUsageOutcomeOpen {
			// Keep a slot for a late failure if the next attempt never dispatches.
			if prev := outcome.streamAttempt; prev != outcome.upstream.attempt && prev.dispatched() {
				outcome.upstream = requestUsagePublication{attempt: prev}
			}
			outcome.streamAttempt = attempt
		}
		outcome.mu.Unlock()
	}
	return context.WithValue(ctx, requestUsageAttemptContextKey{}, attempt), attempt
}

// RequestUsageAttemptFromContext returns the current provider stream attempt.
func RequestUsageAttemptFromContext(ctx context.Context) *RequestUsageAttempt {
	if ctx == nil {
		return nil
	}
	attempt, _ := ctx.Value(requestUsageAttemptContextKey{}).(*RequestUsageAttempt)
	return attempt
}

// Unscoped SDK callers may report without a token before stream selection.
// Once selected, only the matching stream can publish.
func (o *RequestUsageOutcome) matchesAttemptLocked(attempt *RequestUsageAttempt) bool {
	return o.streamAttempt == attempt || (o.state == requestUsageOutcomeOpen && (o.streamAttempt == nil || attempt == nil))
}

// StageFailure stages an unscoped failure until routing decides the outcome.
func (o *RequestUsageOutcome) StageFailure(publish func()) {
	o.StageFailureForAttempt(nil, publish)
}

// StageFailureForAttempt freezes the latest failed provider attempt until
// routing decides whether it was superseded or was the accepted stream.
func (o *RequestUsageOutcome) StageFailureForAttempt(attempt *RequestUsageAttempt, publish func()) {
	o.StageExecutionFailure(nil, attempt, nil, publish)
}

// StageExecutionFailure gives a dispatched failure the same priority as
// PreferUpstreamError. Cancellation and deadlines remain authoritative.
func (o *RequestUsageOutcome) StageExecutionFailure(ctx context.Context, attempt *RequestUsageAttempt, cause error, publish func()) {
	if o == nil || publish == nil {
		return
	}
	state := usageAttemptState(ctx)
	local := state.localFailure(cause)
	if state == nil && attempt != nil && attempt.binding != nil {
		// Legacy reporters may provide only the stream token.
		local = !attempt.dispatched() && !IsUpstreamAttemptError(cause)
	}
	canceled := local && executionCanceled(cause)
	o.mu.Lock()
	switch o.state {
	case requestUsageOutcomeOpen:
		if o.matchesAttemptLocked(attempt) {
			if attempt == nil {
				attempt = o.streamAttempt
			}
			o.localFailure = local && !canceled
			o.pending = requestUsagePublication{attempt: attempt, publish: publish}
			if !local {
				o.upstream = o.pending
			}
		} else if attempt != nil && o.upstream.attempt == attempt {
			o.upstream.publish = publish
		}
		o.mu.Unlock()
	case requestUsageOutcomeStreamAccepted, requestUsageOutcomeAwaitingFailure:
		if o.streamAttempt != attempt {
			o.mu.Unlock()
			return
		}
		o.localFailure = local && !canceled
		o.finishLocked(requestUsageOutcomeFailed, publish)
	default:
		o.mu.Unlock()
	}
}

// PublishSuccess clears any superseded attempt failure and publishes the
// successful primary record exactly once.
func (o *RequestUsageOutcome) PublishSuccess(publish func()) {
	o.PublishSuccessForAttempt(nil, publish)
}

// PublishSuccessForAttempt publishes a successful primary record only when
// it belongs to the accepted stream attempt, or before a stream is selected.
func (o *RequestUsageOutcome) PublishSuccessForAttempt(attempt *RequestUsageAttempt, publish func()) {
	if publish == nil {
		return
	}
	if o == nil {
		publish()
		return
	}
	o.mu.Lock()
	if o.state != requestUsageOutcomeOpen && o.state != requestUsageOutcomeStreamAccepted {
		o.mu.Unlock()
		return
	}
	if !o.matchesAttemptLocked(attempt) {
		o.mu.Unlock()
		return
	}
	o.localFailure = false
	o.finishLocked(requestUsageOutcomeSucceeded, publish)
}

// FinalizeFailure publishes the selected attempt failure when routing has
// exhausted all candidates and request rounds. A missing asynchronous report
// is eligible to arrive later without blocking the caller.
func (o *RequestUsageOutcome) FinalizeFailure() {
	o.FinalizeExecutionFailure(nil)
}

func executionCanceled(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// FinalizeExecutionFailure pins cancellation to the active stream even when
// its reporter has not yet run and no transport mark was made.
func (o *RequestUsageOutcome) FinalizeExecutionFailure(err error) {
	if o == nil {
		return
	}
	canceled := executionCanceled(err)
	o.mu.Lock()
	if o.state != requestUsageOutcomeOpen {
		o.mu.Unlock()
		return
	}
	// Keep both candidates until routing has finished. In particular, a
	// locally failed stream may still be accepted before its first read.
	current := o.streamAttempt
	o.selected = canceled && current != nil
	missing := current != o.pending.attempt || o.pending.publish == nil
	if missing && (o.selected || current.dispatched()) {
		o.pending = requestUsagePublication{attempt: current}
		o.localFailure = false
	} else if !canceled && (o.localFailure || missing) &&
		(o.upstream.attempt != nil || o.upstream.publish != nil) {
		o.pending = o.upstream
		o.localFailure = false
	}
	o.upstream = requestUsagePublication{}
	if o.pending.attempt != nil {
		o.streamAttempt = o.pending.attempt
	}
	if o.pending.publish == nil && o.streamAttempt != nil {
		o.state = requestUsageOutcomeAwaitingFailure
		o.mu.Unlock()
		return
	}
	o.finishLocked(requestUsageOutcomeFailed, o.pending.publish)
}

// FinalizeSuccess discards failures from internal attempts when another
// provider or credential ultimately succeeds.
func (o *RequestUsageOutcome) FinalizeSuccess() {
	if o == nil {
		return
	}
	o.mu.Lock()
	if o.state == requestUsageOutcomeOpen {
		o.state = requestUsageOutcomeSucceeded
		o.streamAttempt = nil
		o.pending = requestUsagePublication{}
		o.upstream = requestUsagePublication{}
	}
	o.mu.Unlock()
}

// AcceptStream marks a returned stream as the final selected attempt. Any
// later consume, settle, download, or downstream cancellation failure is no
// longer eligible for credential fallback.
func (o *RequestUsageOutcome) AcceptStream() {
	o.AcceptStreamAttempt(nil)
}

// AcceptStreamAttempt marks one returned stream as final. If that same stream
// already failed asynchronously before ExecuteStream returned, its frozen
// failure is published instead of being mistaken for a superseded attempt.
func (o *RequestUsageOutcome) AcceptStreamAttempt(attempt *RequestUsageAttempt) {
	if o == nil {
		return
	}
	o.mu.Lock()
	if o.state != requestUsageOutcomeOpen {
		o.mu.Unlock()
		return
	}
	o.streamAttempt = attempt
	o.selected = true
	if attempt != nil && o.pending.attempt == attempt && o.pending.publish != nil {
		o.finishLocked(requestUsageOutcomeFailed, o.pending.publish)
		return
	}
	o.state = requestUsageOutcomeStreamAccepted
	o.pending = requestUsagePublication{}
	o.upstream = requestUsagePublication{}
	o.localFailure = false
	o.mu.Unlock()
}

func (s *AuthRequestSlot) current() AuthRequestReservation {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	reservation := s.reservation
	s.mu.RUnlock()
	return reservation
}

// Commit keeps the reserved capacity until its original request window ends.
func (s *AuthRequestSlot) Commit() bool {
	return s.commitSnapshot().commit(true)
}

// CommitAtSelection preserves legacy capacity accounting before preparation.
// Only a later transport mark or explicit executor Commit proves dispatch.
func (s *AuthRequestSlot) CommitAtSelection() bool {
	return s.commitSnapshot().commit(false)
}

type authRequestCommit struct {
	reservation AuthRequestReservation
	attempt     *executionAttempt
	metrics     *RequestExecutionMetrics
}

// commitSnapshot pins one reservation so late transport callbacks cannot
// consume the next credential's slot after a retry rebinds AuthRequestSlot.
func (s *AuthRequestSlot) commitSnapshot() authRequestCommit {
	if s == nil {
		return authRequestCommit{}
	}
	s.mu.RLock()
	snapshot := authRequestCommit{s.reservation, s.attempt, s.metrics}
	s.mu.RUnlock()
	return snapshot
}

func (s authRequestCommit) commit(dispatched bool) bool {
	if s.reservation == nil {
		return false
	}
	committed := s.reservation.Commit()
	if committed && s.metrics != nil {
		s.metrics.upstreamCommitted.Add(1)
	}
	if committed || s.reservation.Committed() {
		s.attempt.markUpstreamCommitted(s.reservation.Consumed(), dispatched)
	}
	return committed
}

// Release returns capacity only when the attached reservation is still pending.
func (s *AuthRequestSlot) Release() bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	reservation := s.reservation
	metrics := s.metrics
	s.mu.RUnlock()
	return settleReleasedReservation(reservation, metrics)
}

// Bound reports whether selection attached a reservation to this slot.
func (s *AuthRequestSlot) Bound() bool {
	return s.current() != nil
}

// Reserved reports whether the attached reservation still awaits settlement.
func (s *AuthRequestSlot) Reserved() bool {
	reservation := s.current()
	return reservation != nil && reservation.Reserved()
}

// Committed reports whether an upstream request consumed the attached slot.
func (s *AuthRequestSlot) Committed() bool {
	reservation := s.current()
	return reservation != nil && reservation.Committed()
}

// Consumed reports whether the attached policy reserves real capacity.
func (s *AuthRequestSlot) Consumed() bool {
	reservation := s.current()
	return reservation != nil && reservation.Consumed()
}
