package auth

import (
	"testing"
	"time"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestAttemptPreservesTierMembershipAcrossRetries(t *testing.T) {
	s := newSchedulerForTest(&RoundRobinSelector{})
	slot := &core.AuthRequestSlot{}
	allowed := func(a *Auth) bool { return a.ID != "excluded" }
	s.mu.RLock()
	defer s.mu.RUnlock()
	a := s.attemptLocked(t.Context(), "", core.Options{AuthRequestSlot: slot}, map[string]struct{}{"tried": {}}, []func(*Auth) bool{allowed})
	a.checkBusyFirst = true
	rules := a.candidates()
	for _, id := range []string{"tried", "excluded", "available"} {
		e := &scheduledAuth{auth: &Auth{Provider: "alpha", ID: id}}
		if !rules.member(e) || rules.allowed(e) != (id == "available") {
			t.Fatalf("incorrect candidate scope for %q", id)
		}
		policy := rules.policy(e.auth)
		if !policy.checkBusyFirst || policy.requestSlot != slot {
			t.Fatal("lost request-local reservation or session policy")
		}
	}
}

func TestSelectionResetUsesEarliestCapacityAndKeepsTies(t *testing.T) {
	now := time.Unix(1800000015, 0)
	limits := selectionLimiters{
		requests: &authRequestWindowLimiter{now: func() time.Time { return now }},
		rpm:      &fillFirstMinuteLimiter{now: func() time.Time { return now.Add(time.Second) }},
	}
	for _, tc := range []struct {
		name    string
		wait    time.Duration
		rpm     bool
		want    time.Duration
		wantRPM bool
	}{
		{"earlier request", 20 * time.Second, true, 20 * time.Second, false},
		{"same", 45 * time.Second, true, 45 * time.Second, false},
		{"earlier rpm", 50 * time.Second, true, 45 * time.Second, true},
		{"only request", 50 * time.Second, false, 50 * time.Second, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, at, useRPM := selectionReset(authRequestLimitBlock{limit: 1, resetIn: tc.wait}, tc.rpm, limits)
			if got != tc.want || !now.Equal(at) || useRPM != tc.wantRPM {
				t.Errorf("got %v at %v rpm=%t", got, at, useRPM)
			}
		})
	}
	if wait, at, rpm := selectionReset(authRequestLimitBlock{}, true, limits); !rpm || !at.Equal(now.Add(time.Second)) || wait != 44*time.Second {
		t.Fatalf("RPM-only reset = %v, %v, %t", wait, at, rpm)
	}
}
