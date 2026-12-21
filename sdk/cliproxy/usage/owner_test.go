package usage

import (
	"context"
	"sync/atomic"
	"testing"
)

type ownerCount struct {
	count  atomic.Int64
	failed atomic.Bool
}

func (o *ownerCount) HandleUsage(_ context.Context, r Record) {
	o.failed.Store(r.Failed)
	o.count.Add(1)
}

func TestUsageOwnerSurvivesDeferredDeliveryAndCancellation(t *testing.T) {
	left, right := NewManager(2), NewManager(2)
	defer left.Stop()
	defer right.Stop()
	a, b := &ownerCount{}, &ownerCount{}
	left.Register(a)
	right.Register(b)
	parent, cancel := context.WithCancel(WithManager(t.Context(), left))
	ctx, d := WithStreamDelivery(parent)
	publish := StreamSuccessPublisher(ctx, Record{Model: "test"}, nil, 200)
	cancel()
	publish()
	d.Finish(499)
	PublishRecord(WithManager(t.Context(), right), Record{Model: "test"})
	if err := left.StopAndDrain(t.Context()); err != nil {
		t.Fatal(err)
	}
	PublishRecord(ctx, Record{Model: "late"})
	if err := right.StopAndDrain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if a.count.Load() != 1 || !a.failed.Load() || b.count.Load() != 1 || b.failed.Load() {
		t.Fatalf("left %d failure %t; right %d failure %t", a.count.Load(), a.failed.Load(), b.count.Load(), b.failed.Load())
	}
	if ManagerFromContext(ctx) != left || ManagerFromContext(nil) != DefaultManager() || ManagerFromContext(context.Background()) != DefaultManager() {
		t.Fatal("dispatcher ownership was lost")
	}
}

func TestInheritUsageOwnerDoesNotCarryRequestState(t *testing.T) {
	type requestKey struct{}
	m := NewManager(1)
	defer m.Stop()
	source := WithManager(context.WithValue(t.Context(), requestKey{}, 1), m)
	target := InheritManager(context.Background(), source)
	if target.Value(requestKey{}) != nil || ManagerFromContext(target) != m {
		t.Fatal("detached owner is invalid")
	}
	if WithManager(target, m) != target || WithManager(t.Context(), DefaultManager()) != t.Context() {
		t.Fatal("duplicate binding allocated a new context")
	}
}

func BenchmarkUsageOwnerLookup(b *testing.B) {
	m := NewManager(1)
	defer m.Stop()
	ctx := WithManager(b.Context(), m)
	b.ReportAllocs()
	for b.Loop() {
		if ManagerFromContext(ctx) != m {
			b.Fatal("wrong owner")
		}
	}
}
