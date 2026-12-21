package cliproxy

import (
	"fmt"
	"testing"
)

func TestMaintenanceCancellationDoesNotRetainInactiveKeys(t *testing.T) {
	s := &Service{}
	for i := range 4096 {
		if s.cancelAuthMaintenanceKey(fmt.Sprintf("missing-%d", i)) {
			t.Fatal("unexpected cancellation")
		}
	}
	if n := len(s.maintenance.inFlight); n != 0 {
		t.Fatalf("%d inactive identities retained", n)
	}
}

func TestCanceledMaintenanceAttemptCannotResubmit(t *testing.T) {
	s := &Service{}
	q := &s.maintenance
	c := authMaintenanceCandidate{Key: "same", IDs: []string{"fixture"}, Reason: "http_401"}
	if !q.enqueueCandidate(c) {
		t.Fatal("failed to queue original")
	}
	old, ok := q.dequeueProcessableCandidate(true)
	if !ok {
		t.Fatal("failed to take original")
	}
	s.cancelAuthMaintenanceKey(c.Key)
	if !q.candidateCanceled(old) {
		t.Fatal("lost cancellation")
	}
	if q.requeueCandidate(old) {
		t.Fatal("canceled attempt scheduled a fresh deletion")
	}
	if !q.enqueueCandidate(c) {
		t.Fatal("failed to queue replacement")
	}
	next, ok := q.dequeueProcessableCandidate(true)
	if !ok || q.candidateCanceled(next) || !q.candidateCanceled(old) {
		t.Fatal("replacement and original share the same lease")
	}
	q.finish(old)
	if q.candidateCanceled(next) {
		t.Fatal("late cleanup canceled the replacement")
	}
	q.finish(next)
	if len(q.inFlight) != 0 || q.requeueCandidate(next) {
		t.Fatal("completed attempt survived release")
	}
}
