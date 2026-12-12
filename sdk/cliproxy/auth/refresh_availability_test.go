package auth

import (
	"context"
	"testing"
	"time"
)

func TestInFlightSuccessPreservesActiveCooldown(t *testing.T) {
	for _, model := range []string{"", "one"} {
		m := NewManager(nil, nil, nil)
		a, err := m.Register(t.Context(), &Auth{ID: "a", Provider: "test"})
		if err != nil {
			t.Fatal(err)
		}
		older := resultForAuth(a, "test", model, true)
		delay := 20 * time.Minute
		m.MarkResult(t.Context(), Result{AuthID: a.ID, Model: model, Error: &Error{HTTPStatus: 429}, RetryAfter: &delay})
		before, _ := m.GetByID(a.ID)
		m.markExecutionResult(t.Context(), older)
		after, _ := m.GetByID(a.ID)
		if !after.NextRetryAfter.Equal(before.NextRetryAfter) || !after.Quota.Exceeded {
			t.Fatalf("late success cleared newer quota on %q", model)
		}
	}
}

func TestRefreshAvailabilityProtectsLifecycle(t *testing.T) {
	now := time.Now()
	for _, disabled := range []bool{false, true} {
		m := NewManager(nil, nil, nil)
		status := StatusError
		if disabled {
			status = StatusDisabled
		}
		a, err := m.Register(t.Context(), &Auth{ID: "a", Provider: "test", Disabled: disabled, Status: status, Unavailable: true, CooldownScope: cooldownScopeAuth, NextRetryAfter: now.Add(time.Hour), Quota: QuotaState{Exceeded: true}, ModelStates: map[string]*ModelState{"one": {Status: StatusDisabled, LastError: &Error{HTTPStatus: 401}}}})
		if err != nil {
			t.Fatal(err)
		}
		_, err = m.applyRefreshedAuth(t.Context(), a, a.Clone(), &Auth{ID: "a", Provider: "test", Status: StatusActive}, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		got, _ := m.GetByID(a.ID)
		if got.Disabled != disabled || got.Status != status || !got.NextRetryAfter.Equal(a.NextRetryAfter) || got.ModelStates["one"] == nil || got.ModelStates["one"].Status != StatusDisabled {
			t.Fatalf("refresh discarded prior state (disabled=%t)", disabled)
		}
	}
}

func TestCanceledRefreshWaitClearsOnlyItsPendingMarker(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.RegisterExecutor(schedulerTestExecutor{})
	a, err := m.Register(t.Context(), &Auth{ID: "a", Provider: "test"})
	if err != nil {
		t.Fatal(err)
	}
	job, ok := m.markRefreshPending(a.ID, time.Now())
	if !ok {
		t.Fatal("missing job")
	}
	release, err := m.LockCredentialRefresh(t.Context(), a.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	m.refreshAuthJob(ctx, job)
	current, _ := m.GetByID(a.ID)
	if !current.NextRefreshAfter.IsZero() {
		t.Fatal("cancellation left a pending refresh")
	}
	current.NextRefreshAfter = job.pendingUntil.Add(time.Second)
	if _, err := m.Update(WithForceRuntimeReplacement(t.Context()), current); err != nil {
		t.Fatal(err)
	}
	m.clearRefreshPendingJob(job)
	current, _ = m.GetByID(a.ID)
	if !current.NextRefreshAfter.Equal(job.pendingUntil.Add(time.Second)) {
		t.Fatal("old worker cleared replacement marker")
	}
}
