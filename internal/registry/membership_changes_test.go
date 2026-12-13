package registry

import (
	"sync"
	"testing"
)

func TestClientModelChangeCursor(t *testing.T) {
	r := &ModelRegistry{mutex: &sync.RWMutex{}}
	first, ids, reset := r.ClientModelChanges(0)
	if first == 0 || !reset || len(ids) != 0 {
		t.Fatal("no initial reconciliation")
	}
	r.routes.add("initial")
	r.routes.add("another")
	current, ids, reset := r.ClientModelChanges(first)
	if reset || len(ids) != 2 || ids[0] != "initial" || ids[1] != "another" {
		t.Fatalf("invalid change set: %v", ids)
	}
	ids[0] = "wrong"
	_, ids, _ = r.ClientModelChanges(first)
	if ids[0] != "initial" {
		t.Fatal("internal history escaped")
	}
	if n, delta, expired := r.ClientModelChanges(current); expired || n != current || delta != nil {
		t.Fatal("steady state must return an empty delta")
	}
	for range membershipHistory {
		r.routes.add("update")
	}
	if _, _, reset = r.ClientModelChanges(first); !reset {
		t.Fatal("failed to detect expired cursor")
	}
	if _, ids, reset = r.ClientModelChanges(current); reset || len(ids) != membershipHistory {
		t.Fatal("incorrect ring boundary")
	}
}
