package auth

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestProducerShutdownConcurrentRelease(t *testing.T) {
	g := resultProducerGroup{waitTimeout: time.Second}
	var group sync.WaitGroup
	start := make(chan struct{})
	for range 64 {
		ctx, _, release, err := g.begin(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		claim := claimResultPersistenceProducer(ctx)
		group.Go(func() { <-start; claim(); release(); <-ctx.Done() })
	}
	g.seal()
	if _, _, _, err := g.begin(context.Background()); err == nil {
		t.Fatal("admitted work after shutdown")
	}
	group.Go(g.drain)
	close(start)
	group.Wait()
	if got := g.snapshot(); got != (producerCounts{}) {
		t.Fatalf("leaked producer or spurious timeout: %+v", got)
	}
}

func TestProducerCancellationCallbackCanReenter(t *testing.T) {
	g := resultProducerGroup{waitTimeout: time.Millisecond, cancelWait: time.Second}
	ctx, _, release, err := g.begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	context.AfterFunc(ctx, func() { g.snapshot(); release() })
	g.drain()
	if got := g.snapshot(); got != (producerCounts{timeouts: 1}) {
		t.Fatalf("unexpected shutdown counts: %+v", got)
	}
}
