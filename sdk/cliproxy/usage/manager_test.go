package usage

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"weak"
)

type orderedBlockingUsagePlugin struct {
	firstStarted  chan struct{}
	firstRelease  chan struct{}
	secondStarted chan struct{}
	secondRelease chan struct{}
	thirdStarted  chan struct{}
	thirdRelease  chan struct{}

	mu    sync.Mutex
	order []string
}

func TestManagerReleasesDeliveredRequestContext(t *testing.T) {
	manager := NewManager(3)
	plugin := &orderedBlockingUsagePlugin{
		firstStarted: make(chan struct{}), firstRelease: make(chan struct{}),
		secondStarted: make(chan struct{}), secondRelease: make(chan struct{}),
		thirdStarted: make(chan struct{}), thirdRelease: make(chan struct{}),
	}
	manager.Register(plugin)
	t.Cleanup(func() {
		for _, release := range []chan struct{}{plugin.firstRelease, plugin.secondRelease, plugin.thirdRelease} {
			select {
			case <-release:
			default:
				close(release)
			}
		}
		manager.Stop()
	})
	wait := func(started <-chan struct{}) {
		t.Helper()
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("usage dispatcher did not reach the expected record")
		}
	}
	manager.Publish(context.Background(), Record{Model: "first"})
	wait(plugin.firstStarted)
	// Keep the only strong reference in the queued request context. The large
	// object cannot share a tiny-allocation slot with unrelated live values.
	publishContext := func() weak.Pointer[[1 << 20]byte] {
		payload := new([1 << 20]byte)
		ref := weak.Make(payload)
		ctx := context.WithValue(context.Background(), struct{}{}, payload)
		manager.Publish(ctx, Record{Model: "payload"})
		return ref
	}
	ref := publishContext()
	manager.Publish(context.Background(), Record{Model: "second"})
	manager.Publish(context.Background(), Record{Model: "third"})
	close(plugin.firstRelease)
	wait(plugin.secondStarted)
	for range 5 {
		runtime.GC()
	}
	if ref.Value() != nil {
		t.Fatal("delivered usage retained its request context while later records remained queued")
	}
	close(plugin.secondRelease)
	wait(plugin.thirdStarted)
	close(plugin.thirdRelease)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := manager.Barrier(ctx); err != nil {
		t.Fatal(err)
	}
	// A worker parked on the empty ring must not pin the most recent request.
	last := publishContext()
	if err := manager.Barrier(ctx); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		runtime.GC()
	}
	if last.Value() != nil {
		t.Fatal("idle dispatcher retained its last request context")
	}
	manager.mu.Lock()
	defer manager.mu.Unlock()
	for i := range manager.queue {
		if manager.queue[i] != (queueItem{}) {
			t.Fatalf("drained slot %d retained a record, context or barrier", i)
		}
	}
}

func (p *orderedBlockingUsagePlugin) HandleUsage(_ context.Context, record Record) {
	switch record.Model {
	case "first":
		close(p.firstStarted)
		<-p.firstRelease
	case "second":
		close(p.secondStarted)
		<-p.secondRelease
	case "third":
		close(p.thirdStarted)
		<-p.thirdRelease
	}
	p.mu.Lock()
	p.order = append(p.order, record.Model)
	p.mu.Unlock()
}

func (p *orderedBlockingUsagePlugin) handledOrder() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.order...)
}

func TestManagerBarrierPreservesFIFOQueueBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		manager := NewManager(1)
		defer manager.Stop()
		plugin := &orderedBlockingUsagePlugin{
			firstStarted: make(chan struct{}), firstRelease: make(chan struct{}),
			secondStarted: make(chan struct{}), secondRelease: make(chan struct{}),
			thirdStarted: make(chan struct{}), thirdRelease: make(chan struct{}),
		}
		manager.Register(plugin)
		manager.Publish(t.Context(), Record{Model: "first"})
		<-plugin.firstStarted
		manager.Publish(t.Context(), Record{Model: "second"})

		// A full ring must allow a barrier without admitting another record.
		barrier := make(chan error, 1)
		go func() { barrier <- manager.Barrier(nil) }()
		published := make(chan struct{})
		go func() {
			manager.Publish(t.Context(), Record{Model: "third"})
			close(published)
		}()
		synctest.Wait()
		select {
		case <-published:
			t.Fatal("third publish bypassed a full queue")
		default:
		}
		close(plugin.firstRelease)
		<-plugin.secondStarted
		<-published
		synctest.Wait()
		select {
		case <-barrier:
			t.Fatal("barrier completed before the second callback returned")
		default:
		}
		close(plugin.secondRelease)
		<-plugin.thirdStarted
		if err := <-barrier; err != nil {
			t.Fatal(err)
		}
		if got := plugin.handledOrder(); !slices.Equal(got, []string{"first", "second"}) {
			t.Fatalf("handled order at barrier = %v, want [first second]", got)
		}
		close(plugin.thirdRelease)
	})
}

func TestManagerBarrierAndStopCanStartConcurrently(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for range 100 {
			manager := NewManager(1)
			var delivered int
			manager.Register(managerPluginFunc(func(context.Context, Record) { delivered++ }))
			start := make(chan struct{})
			var accepted bool
			var err error
			go func() {
				<-start
				accepted = manager.TryPublish(nil, Record{})
			}()
			go func() {
				<-start
				manager.Start(nil)
				err = manager.Barrier(nil)
			}()
			go func() {
				<-start
				manager.Stop()
			}()
			close(start)
			synctest.Wait()
			if err != nil && !errors.Is(err, ErrManagerClosed) {
				t.Fatalf("Barrier() error = %v, want nil or ErrManagerClosed", err)
			}
			if (accepted && delivered != 1) || (!accepted && delivered != 0) {
				t.Fatalf("accepted = %t, delivered = %d", accepted, delivered)
			}
		}
	})
}

func TestManagerBarrierRejectsClosedManager(t *testing.T) {
	manager := NewManager(1)
	manager.Stop()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, c := range []context.Context{context.Background(), ctx} {
		if err := manager.Barrier(c); !errors.Is(err, ErrManagerClosed) {
			t.Fatalf("Barrier() error = %v, want ErrManagerClosed", err)
		}
	}
}

type managerPluginFunc func(context.Context, Record)

func (f managerPluginFunc) HandleUsage(ctx context.Context, record Record) { f(ctx, record) }

func TestManagerNonPositiveBufferUsesDefaultCapacity(t *testing.T) {
	for _, size := range []int{0, -1} {
		if manager := NewManager(size); len(manager.queue) != defaultQueueCapacity {
			t.Fatalf("NewManager(%d) capacity = %d, want %d", size, len(manager.queue), defaultQueueCapacity)
		}
	}
}

func TestManagerCancellationOnlyStopsBarrierWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		manager := NewManager(1)
		defer manager.Stop()
		ctx, cancel := context.WithCancel(WithServiceTier(t.Context(), "synthetic"))
		manager.Start(ctx)
		release := make(chan struct{})
		var got []string
		manager.Register(managerPluginFunc(func(c context.Context, record Record) {
			<-release
			if c != ctx || !errors.Is(c.Err(), context.Canceled) || ServiceTierFromContext(c) != "synthetic" {
				t.Error("plugin lost the original canceled request context")
			}
			got = append(got, record.Model)
		}))
		manager.Publish(ctx, Record{Model: "active"})
		synctest.Wait()
		inFlight := make(chan error, 1)
		go func() { inFlight <- manager.Barrier(ctx) }()
		synctest.Wait()
		manager.Publish(ctx, Record{Model: "queued"})
		full := make(chan error, 1)
		go func() { full <- manager.Barrier(ctx) }()
		go manager.Publish(ctx, Record{Model: "blocked"})
		synctest.Wait()
		cancel()
		for _, done := range []chan error{inFlight, full} {
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("Barrier() = %v, want cancellation", err)
			}
		}
		close(release)
		synctest.Wait()
		if err := manager.Barrier(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("idle Barrier() = %v, want cancellation", err)
		}
		if !slices.Equal(got, []string{"active", "queued", "blocked"}) {
			t.Fatalf("delivered %v after cancellation", got)
		}
	})
}

func TestManagerStopWakesPublishersAndDrainsAcceptedRecords(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		manager := NewManager(1)
		release := make(chan struct{})
		var got []string
		manager.Register(managerPluginFunc(func(_ context.Context, r Record) {
			<-release
			got = append(got, r.Model)
		}))
		manager.Publish(nil, Record{Model: "active"})
		synctest.Wait()
		manager.Publish(nil, Record{Model: "queued"})
		var publishers sync.WaitGroup
		for range 16 {
			publishers.Go(func() { manager.Publish(nil, Record{Model: "blocked"}) })
		}
		barriers := make(chan error, 2)
		for range cap(barriers) {
			go func() { barriers <- manager.Barrier(nil) }()
		}
		synctest.Wait()
		manager.Stop()
		publishers.Wait()
		manager.Stop()
		manager.Publish(nil, Record{Model: "late"})
		if manager.TryPublish(nil, Record{}) || len(barriers) != 0 {
			t.Fatal("closed manager admitted a record or skipped a pending barrier")
		}
		close(release)
		for range cap(barriers) {
			if err := <-barriers; err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		if !slices.Equal(got, []string{"active", "queued"}) || manager.queue != nil {
			t.Fatalf("Stop delivered %v and retained %d slots", got, len(manager.queue))
		}
	})
}

func TestManagerReentrantPlugin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		manager := NewManager(1)
		var got []string
		manager.Register(managerPluginFunc(func(ctx context.Context, record Record) {
			got = append(got, record.Model)
			if record.Model != "first" {
				return
			}
			manager.Register(managerPluginFunc(func(_ context.Context, r Record) {
				got = append(got, "registered-"+r.Model)
			}))
			if !manager.TryPublish(ctx, Record{Model: "second"}) || manager.TryPublish(ctx, Record{Model: "full"}) {
				t.Error("reentrant publish did not report available capacity")
			}
			manager.Stop()
		}))
		manager.Publish(nil, Record{Model: "first"})
		synctest.Wait()
		if !slices.Equal(got, []string{"first", "second", "registered-second"}) {
			t.Fatalf("unexpected plugin order %v", got)
		}
	})
}

func TestManagerWaitingPublishersInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		manager := NewManager(4)
		defer manager.Stop()
		release := make(chan struct{})
		var got []int64
		manager.Register(managerPluginFunc(func(_ context.Context, record Record) {
			<-release
			got = append(got, record.Detail.InputTokens)
		}))
		const records = 16
		for i := range records {
			go manager.Publish(nil, Record{Detail: Detail{InputTokens: int64(i)}})
			// Establish arrival order before freeing several slots together.
			synctest.Wait()
		}
		close(release)
		synctest.Wait()
		if len(got) != records {
			t.Fatalf("delivered %d records, want %d", len(got), records)
		}
		for i, value := range got {
			if value != int64(i) {
				t.Fatalf("out-of-order delivery: %v", got)
			}
		}
	})
}

func TestManagerConcurrentPublishPreservesPerProducerOrder(t *testing.T) {
	const producers, records = 8, 300
	manager := NewManager(3)
	defer manager.Stop()
	var counts [producers]int
	flags := make(map[*bool]bool)
	manager.Register(managerPluginFunc(func(_ context.Context, r Record) {
		id := r.StatusCode
		if got := r.Detail.InputTokens; got != int64(counts[id]) {
			t.Errorf("producer %d delivered %d, want %d", id, got, counts[id])
		}
		counts[id]++
		flags[r.Generate] = r.Detail.InputTokens%2 == 0
	}))
	var group sync.WaitGroup
	for i := range producers {
		group.Go(func() {
			manager.Start(t.Context())
			for n := range records {
				flag := n%2 == 0
				manager.Publish(t.Context(), Record{StatusCode: i, Generate: &flag, Detail: Detail{InputTokens: int64(n)}})
				flag = !flag
			}
		})
	}
	group.Wait()
	if err := manager.Barrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	for i, count := range counts {
		if count != records {
			t.Fatalf("producer %d delivered %d records, want %d", i, count, records)
		}
	}
	if len(flags) != producers*records {
		t.Fatal("retained records share a generate flag")
	}
	for flag, want := range flags {
		if flag == nil || *flag != want {
			t.Fatal("retained flag changed after ring reuse")
		}
	}
}

type discardBenchmarkPlugin struct{}

func (discardBenchmarkPlugin) HandleUsage(context.Context, Record) {}

func BenchmarkManagerPublish(b *testing.B) {
	for _, tc := range []struct {
		name     string
		buffer   int
		parallel bool
	}{
		{"one", 1, false},
		{"default", 512, false},
		{"parallel", 512, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			manager := NewManager(tc.buffer)
			defer manager.Stop()
			manager.Register(discardBenchmarkPlugin{})
			ctx := WithServiceTier(context.Background(), "synthetic")
			record := Record{Model: "synthetic"}
			manager.Start(ctx)
			b.ReportAllocs()
			b.ResetTimer()
			if tc.parallel {
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						manager.Publish(ctx, record)
					}
				})
			} else {
				for range b.N {
					manager.Publish(ctx, record)
				}
			}
			if err := manager.Barrier(ctx); err != nil {
				b.Fatal(err)
			}
		})
	}
}
