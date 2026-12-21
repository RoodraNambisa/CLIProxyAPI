package cliproxy

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestModelOperationsOwnIndependentLockLifetimes(t *testing.T) {
	s := &Service{}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	const id = "same"
	unlock, err := s.catalogFetches.acquire(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	publish, err := s.modelTransitions.acquire(ctx, id)
	if err != nil {
		t.Fatalf("catalog fetch blocked registry update: %v", err)
	}
	publish()
	publish()
	stopped, stop := context.WithCancel(ctx)
	stop()
	for range 512 {
		if release, err := s.catalogFetches.acquire(stopped, id); !errors.Is(err, context.Canceled) || release != nil {
			t.Fatalf("canceled fetch returned err=%v", err)
		}
	}
	s.catalogFetches.retire(id)
	if entry := s.catalogFetches.entries[id]; entry == nil || entry.references != 1 {
		t.Fatal("retiring a busy ID split its lock")
	}
	unlock()
	if len(s.catalogFetches.entries) != 0 || len(s.modelTransitions.entries) != 0 {
		t.Fatal("idle locks not reclaimed")
	}
}
