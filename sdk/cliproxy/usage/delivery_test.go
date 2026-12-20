package usage

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
)

func TestStreamDeliveryFirstResult(t *testing.T) {
	for _, first := range []int{0, 408, 502} {
		for _, early := range []bool{true, false} {
			ctx, d := WithStreamDelivery(nil)
			_, nested := WithStreamDelivery(ctx)
			nested.Finish(499)
			if early {
				d.Finish(first)
				d.Finish(500)
			}
			calls, got := 0, -1
			d.report(func(status int) {
				calls++
				got = status
				d.Finish(503) // Publication must run outside the lock.
			})
			if !early && calls != 0 {
				t.Fatal("published before confirmation")
			}
			d.Finish(first)
			d.Finish(500)
			if calls != 1 || got != first || d.pending != nil {
				t.Fatalf("early=%v: calls=%d status=%d, want one with %d", early, calls, got, first)
			}
		}
	}
}

func TestStreamDeliveryConcurrentFinish(t *testing.T) {
	for range 100 {
		var d StreamDelivery
		var calls, result atomic.Int32
		var wg sync.WaitGroup
		wg.Go(func() {
			d.report(func(status int) {
				calls.Add(1)
				result.Store(int32(status))
			})
		})
		wg.Go(func() { d.Finish(408) })
		wg.Go(func() { d.Finish(0) })
		wg.Wait()
		if calls.Load() != 1 || int(result.Load()) != d.status || d.pending != nil {
			t.Fatalf("calls=%d result=%d first=%d", calls.Load(), result.Load(), d.status)
		}
	}
}

func TestStreamDeliverySteering(t *testing.T) {
	var d StreamDelivery
	var published int
	for i := range 100 {
		if i%2 == 0 {
			d.ConfirmTerminal()
		}
		d.report(func(status int) {
			want := 0
			if i == 99 {
				want = 502
			}
			if published != i || status != want {
				t.Fatalf("turn %d published at %d with status %d", i, published, status)
			}
			published++
		})
		if i%2 != 0 && i != 99 {
			if published != i {
				t.Fatal("turn published before the terminal write")
			}
			d.ConfirmTerminal()
		}
		if i != 99 && (published != i+1 || d.pending != nil) {
			t.Fatal("confirmed turn still pending")
		}
	}
	d.Finish(502)
	d.ConfirmTerminal()
	if published != 100 || d.pending != nil {
		t.Fatal("unfinished steering chain")
	}
}

func TestStreamDeliverySteeringReadAhead(t *testing.T) {
	for _, early := range []bool{false, true} {
		var d StreamDelivery
		if early {
			d.ConfirmTerminal()
			d.Finish(499)
		}
		var got []int
		d.report(func(status int) { got = append(got, status) })
		d.report(func(status int) { got = append(got, status) })
		if !early {
			if len(got) != 0 {
				t.Fatal("reading a successor confirmed an unwritten parent")
			}
			d.ConfirmTerminal()
			d.Finish(499)
		}
		if len(got) != 2 || got[0] != 0 || got[1] != 499 || d.pending != nil {
			t.Fatalf("early=%v: statuses=%v", early, got)
		}
	}
}

func TestStreamDeliveryConcurrentSteering(t *testing.T) {
	const turns = 256
	var d StreamDelivery
	var got []int
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range turns {
			d.report(func(status int) {
				if i != len(got) {
					t.Errorf("turn %d published at position %d", i, len(got))
				}
				got = append(got, status)
			})
		}
	})
	wg.Go(func() {
		for range turns - 1 {
			d.ConfirmTerminal()
		}
		d.Finish(499)
		d.Finish(0)
	})
	wg.Wait()
	if len(got) != turns || d.confirmed != 0 || d.pending != nil || d.publishing {
		t.Fatalf("published %d of %d turns or retained unfinished work", len(got), turns)
	}
	for i, status := range got {
		if i < turns-1 && status != 0 || i == turns-1 && status != 499 {
			t.Fatalf("turn %d status %d", i, status)
		}
	}
}

func TestStreamDeliveryDetachedMetadata(t *testing.T) {
	type requestKey struct{}
	ctx, cancel := context.WithCancel(context.WithValue(t.Context(), requestKey{}, "request"))
	meta := RequestMetadata{APIIdentifier: "POST /v1/responses", ClientIP: "127.0.0.1", Method: "POST", Path: "/v1/responses"}
	ctx, d := WithStreamDelivery(WithRequestMetadata(ctx, meta))
	received := make(chan context.Context, 1)
	id, done := t.Name(), t.Context().Done()
	RegisterPlugin(managerPluginFunc(func(ctx context.Context, r Record) {
		if r.RequestID == id {
			select {
			case received <- ctx:
			case <-done:
			}
		}
	}))
	publish := StreamSuccessPublisher(ctx, Record{RequestID: id, Stream: true}, nil, 200)
	publish()
	cancel()
	d.Finish(0)
	if err := DefaultManager().Barrier(t.Context()); err != nil || len(received) != 1 {
		t.Fatalf("received=%d, barrier=%v", len(received), err)
	}
	got := <-received
	if captured, ok := RequestMetadataFromContext(got); !ok || captured != meta ||
		got.Value(requestKey{}) != nil || got.Value(streamDeliveryKey{}) != nil || got.Done() != nil {
		t.Fatal("publication lost metadata or retained request state")
	}
}
