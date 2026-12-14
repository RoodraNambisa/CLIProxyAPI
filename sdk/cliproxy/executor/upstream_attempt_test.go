package executor

import (
	"context"
	"errors"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestUpstreamAttemptTrackerIsolationAndErrorPriority(t *testing.T) {
	ctx := WithUpstreamAttempt(t.Context())
	cause := errors.New("upstream")
	if got := ErrorFromUpstreamAttempt(ctx, cause); got != cause {
		t.Fatal("local error was marked as an upstream attempt")
	}
	var work sync.WaitGroup
	for range 8 {
		work.Go(func() { MarkUpstreamAttempt(ctx) })
	}
	work.Wait()
	marked := ErrorFromUpstreamAttempt(ctx, cause)
	if _, ok := marked.(StatusError); ok {
		t.Fatal("status-less transport error gained an invented HTTP status")
	}
	if !IsUpstreamAttemptError(marked) || !errors.Is(marked, cause) || marked.Error() != cause.Error() {
		t.Fatal("marker lost upstream cause or text")
	}
	next := WithUpstreamAttempt(ctx)
	if IsUpstreamAttemptError(ErrorFromUpstreamAttempt(next, cause)) {
		t.Fatal("next attempt inherited the earlier network marker")
	}
	if PreferUpstreamError(marked, errors.New("no auth")) != marked || PreferUpstreamError(marked, context.Canceled) != context.Canceled || PreferUpstreamError(marked, nil) != nil {
		t.Fatal("error preference changed success or cancellation semantics")
	}
}

type observedStatusError struct{}

func (observedStatusError) Error() string              { return "rate limited" }
func (observedStatusError) StatusCode() int            { return 429 }
func (observedStatusError) Headers() http.Header       { return http.Header{"Retry-After": []string{"12"}} }
func (observedStatusError) RetryAfter() *time.Duration { value := 12 * time.Second; return &value }

func TestObservedUpstreamErrorKeepsDirectStatusHeadersAndRetryInterfaces(t *testing.T) {
	ctx := WithUpstreamAttempt(t.Context())
	MarkUpstreamAttempt(ctx)
	err := ErrorFromUpstreamAttempt(ctx, observedStatusError{})
	status, ok := err.(StatusError)
	if !ok || status.StatusCode() != 429 {
		t.Fatal("direct status interface was lost")
	}
	if err.(interface{ Headers() http.Header }).Headers().Get("Retry-After") != "12" {
		t.Fatal("response headers were lost")
	}
	if value := err.(interface{ RetryAfter() *time.Duration }).RetryAfter(); value == nil || *value != 12*time.Second {
		t.Fatal("retry hint was lost")
	}
}

type attemptTestReservation struct{ state atomic.Int32 }

func (r *attemptTestReservation) Commit() bool    { return r.state.CompareAndSwap(0, 1) }
func (r *attemptTestReservation) Release() bool   { return r.state.CompareAndSwap(0, 2) }
func (r *attemptTestReservation) Reserved() bool  { return r.state.Load() == 0 }
func (r *attemptTestReservation) Committed() bool { return r.state.Load() == 1 }
func (*attemptTestReservation) Consumed() bool    { return true }

func TestUpstreamAttemptCommitsOnlyItsCapturedReservationOnce(t *testing.T) {
	for _, dispatch := range []bool{false, true} {
		first, next := &attemptTestReservation{}, &attemptTestReservation{}
		slot := &AuthRequestSlot{}
		metrics, diagnostics := &RequestExecutionMetrics{}, &RequestExecutionDiagnostics{}
		slot.SetMetrics(metrics)
		slot.SetDiagnostics(diagnostics)
		slot.Bind(first)
		ctx := WithUpstreamAttemptSlot(t.Context(), slot)
		if dispatch {
			var work sync.WaitGroup
			for range 16 {
				work.Go(func() { MarkUpstreamAttempt(ctx) })
			}
			work.Wait()
			if !first.Committed() || metrics.Snapshot().UpstreamCommitted != 1 || !diagnostics.CurrentAttemptCommitted() {
				t.Fatal("transport did not commit exactly once")
			}
		} else if !slot.Release() || metrics.Snapshot().UpstreamCommitted != 0 {
			t.Fatal("local rejection consumed its reservation")
		}
		slot.Bind(next)
		MarkUpstreamAttempt(ctx)
		if !next.Reserved() || diagnostics.CurrentAttemptCommitted() {
			t.Fatal("late callback consumed or attributed the next attempt")
		}
		MarkUpstreamAttempt(WithUpstreamAttemptSlot(t.Context(), slot))
		if !next.Committed() {
			t.Fatal("new attempt could not commit its own reservation")
		}
	}
}

func TestExecutionDiagnosticsCountDispatchesAcrossBindings(t *testing.T) {
	d, metrics := &RequestExecutionDiagnostics{}, &RequestExecutionMetrics{}
	slot := &AuthRequestSlot{}
	slot.SetDiagnostics(d)
	slot.SetMetrics(metrics)
	check := func(attempts, switches uint16) {
		t.Helper()
		if got := d.Snapshot(); got.Attempts != attempts || got.CredentialSwitches != switches {
			t.Fatalf("dispatches = %+v, want %d attempts, %d switches", got, attempts, switches)
		}
	}
	bind := func(id string) context.Context {
		slot.BindCredential(&attemptTestReservation{}, id)
		if d.CurrentAttemptCommitted() {
			t.Fatal("new binding inherited commit evidence")
		}
		return WithUpstreamAttemptSlot(t.Context(), slot)
	}
	first := bind("a")
	check(0, 0)
	slot.Commit()
	late := bind("skipped")
	MarkUpstreamAttempt(first)
	if d.CurrentAttemptCommitted() || !slot.Reserved() {
		t.Fatal("duplicate transport mark reached the next binding")
	}
	if !slot.Release() {
		t.Fatal("local failure lost its refund")
	}
	MarkUpstreamAttempt(late)
	check(1, 0)
	MarkUpstreamAttempt(bind("a"))
	check(2, 0)
	MarkUpstreamAttempt(bind("b"))
	d.SetFailure("transport", "unavailable")
	d.ClearFailure()
	check(3, 1)
	MarkUpstreamAttempt(bind("a"))
	check(4, 2)
	if got := metrics.Snapshot(); got.UpstreamCommitted != 4 || got.AuthSlotReleased != 1 || got.SelectedButNotCommitted != 1 {
		t.Fatalf("unexpected reservation metrics: %+v", got)
	}
}

func TestExecutionDiagnosticsConcurrentCommitAndTransport(t *testing.T) {
	for _, early := range []bool{false, true} {
		d, metrics := &RequestExecutionDiagnostics{}, &RequestExecutionMetrics{}
		slot := &AuthRequestSlot{}
		slot.SetDiagnostics(d)
		slot.SetMetrics(metrics)
		slot.BindCredential(&attemptTestReservation{}, "synthetic")
		if early {
			slot.CommitAtSelection()
			if got := d.Snapshot(); !got.UpstreamCommitted || got.Attempts != 0 {
				t.Fatalf("early capacity accounting claimed a dispatch: %+v", got)
			}
		}
		ctx := WithUpstreamAttemptSlot(t.Context(), slot)
		var workers sync.WaitGroup
		for range 16 {
			workers.Go(func() {
				MarkUpstreamAttempt(ctx)
				MarkUpstreamAttempt(WithUpstreamAttemptSlot(ctx, slot))
				_ = d.Snapshot()
			})
			workers.Go(func() { slot.Commit() })
		}
		workers.Wait()
		if got := d.Snapshot(); got.Attempts != 1 || got.CredentialSwitches != 0 || metrics.Snapshot().UpstreamCommitted != 1 {
			t.Fatalf("duplicate commit (early=%t): %+v, metrics=%+v", early, got, metrics.Snapshot())
		}
	}
}

func TestExecutionDiagnosticsCommitReleaseRace(t *testing.T) {
	for range 32 {
		d := &RequestExecutionDiagnostics{}
		slot := &AuthRequestSlot{}
		slot.SetDiagnostics(d)
		slot.Bind(&attemptTestReservation{})
		ctx := WithUpstreamAttemptSlot(t.Context(), slot)
		var workers sync.WaitGroup
		workers.Go(func() { MarkUpstreamAttempt(ctx) })
		workers.Go(slot.FinishReservation())
		workers.Wait()
		got := d.Snapshot()
		if slot.Reserved() || got.Attempts > 1 || (got.Attempts == 1) != slot.Committed() || got.UpstreamCommitted != slot.Committed() {
			t.Fatalf("dispatch and capacity disagree: %+v, committed=%t", got, slot.Committed())
		}
	}
}

func TestExecutionDiagnosticsSaturateWithoutWrapping(t *testing.T) {
	d := &RequestExecutionDiagnostics{}
	slot := &AuthRequestSlot{}
	slot.SetDiagnostics(d)
	for i := range math.MaxUint16 + 2 {
		slot.BindCredential(&attemptTestReservation{}, []string{"a", "b"}[i%2])
		slot.Commit()
	}
	if got := d.Snapshot(); got.Attempts != math.MaxUint16 || got.CredentialSwitches != math.MaxUint16-1 {
		t.Fatalf("counters wrapped or exceeded retries: %+v", got)
	}
}
