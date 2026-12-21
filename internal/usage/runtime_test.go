package usage

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestRuntimeDrainPreservesExactlyAcceptedRecords(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	r := NewRuntime(nil)
	stats := r.Statistics()
	r.Start(ctx)
	var count atomic.Int64
	var producers sync.WaitGroup
	started := make(chan struct{}, 8)
	for range cap(started) {
		producers.Go(func() {
			for i := 0; i < 1000; i++ {
				if r.Dispatcher().TryPublish(ctx, coreusage.Record{APIKey: "example", Model: "shared", Detail: coreusage.Detail{TotalTokens: 1}}) {
					count.Add(1)
				}
				if i == 1 {
					started <- struct{}{}
				}
			}
		})
	}
	for range cap(started) {
		<-started
	}
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for range 3 {
				if err := stats.batch.flushContext(ctx); err != nil {
					t.Error(err)
				}
			}
		})
	}
	for range 3 {
		readers.Go(func() {
			if err := r.Drain(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	producers.Wait()
	readers.Wait()
	totals := stats.Meta()
	if count.Load() == 0 || totals.TotalTokens != count.Load() || totals.TotalRequests != count.Load() {
		t.Fatalf("accepted %d, received %d requests %d tokens", count.Load(), totals.TotalRequests, totals.TotalTokens)
	}
	if stats.batch.queue != nil || stats.BatchRuntimeSnapshot().QueueDepth != 0 {
		t.Fatal("aggregation ring retained after drain")
	}
	if r.Dispatcher().TryPublish(ctx, coreusage.Record{}) {
		t.Fatal("record accepted after drain")
	}
}

func TestUnusedAndDisabledRuntimeDoNotAllocateBatchOrAffectDefault(t *testing.T) {
	enabled := StatisticsEnabled()
	r := NewRuntime(nil)
	r.SetEnabled(false)
	r.Start(t.Context())
	if r.Statistics().Meta().Enabled || r.Statistics().batch.started.Load() || StatisticsEnabled() != enabled {
		t.Fatal("disabled collection changed the shared scope or allocated a worker")
	}
	if err := r.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if r.Statistics().batch.started.Load() {
		t.Fatal("shutdown started unused worker")
	}
	if err := (*Runtime)(nil).Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := coreusage.DefaultManager().Barrier(t.Context()); errors.Is(err, coreusage.ErrManagerClosed) {
		t.Fatal("a shared runtime took ownership of the process dispatcher")
	}
}

func TestRuntimeEnableAfterStartResumesRetention(t *testing.T) {
	r := NewRuntime(nil)
	r.SetEnabled(false)
	r.Start(t.Context())
	r.SetEnabled(true)
	if !r.Statistics().batch.started.Load() {
		t.Fatal("enabling collection did not start retention")
	}
	if err := r.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	r.SetEnabled(true)
	if r.Statistics().batch.queue != nil {
		t.Fatal("a late reload reopened the stopped worker")
	}
}

func TestIsolatedRuntimeDefersPrimaryAndAuxiliaryUntilDelivery(t *testing.T) {
	r := NewRuntime(nil)
	defer r.Drain(context.Background())
	base := coreusage.WithManager(t.Context(), r.Dispatcher())
	ctx, delivery := coreusage.WithStreamDelivery(coreusage.WithRequestMetadata(base, coreusage.RequestMetadata{Method: "POST", Path: "/fixture"}))
	publish := coreusage.StreamSuccessPublisher(ctx, coreusage.Record{Model: "primary", Detail: coreusage.Detail{TotalTokens: 3}}, []coreusage.Record{{Model: "secondary", Detail: coreusage.Detail{TotalTokens: 7}}}, 200)
	publish()
	if err := r.Dispatcher().Barrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	if r.Statistics().Meta().TotalRequests != 0 {
		t.Fatal("delivery was not confirmed yet")
	}
	delivery.ConfirmTerminal()
	delivery.Finish(0)
	if err := r.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := r.Statistics().Meta(); got.TotalTokens != 10 || got.TotalRequests != 2 {
		t.Fatalf("got %d and %d", got.TotalTokens, got.TotalRequests)
	}
}

func BenchmarkOwnedUsageCollection(b *testing.B) {
	r := NewRuntime(nil)
	r.Start(b.Context())
	defer r.Drain(context.Background())
	r.Statistics().SetMemoryRetention(1024, 0)
	ctx := coreusage.WithManager(b.Context(), r.Dispatcher())
	ctx = coreusage.WithRequestMetadata(ctx, coreusage.RequestMetadata{Method: "POST", Path: "/v1/responses"})
	record := coreusage.Record{APIKey: "fixture", Model: "fixture", Detail: coreusage.Detail{TotalTokens: 4}}
	b.ReportAllocs()
	for b.Loop() {
		coreusage.PublishRecord(ctx, record)
	}
	if err := r.Dispatcher().Barrier(b.Context()); err != nil {
		b.Fatal(err)
	}
	r.Statistics().flushPending()
	if got := r.Statistics().BatchRuntimeSnapshot().ProcessedRecords; got != uint64(b.N) {
		b.Fatalf("processed %d, want %d", got, b.N)
	}
}
