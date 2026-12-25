package auth

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestStreamDeliveryHasOneTerminalOutcome(t *testing.T) {
	m := NewManagerWithIsolatedModels(nil, nil, nil)
	auth := &Auth{ID: "fixture", Provider: "codex", Status: StatusActive}
	early := errors.New("provider ended first")
	for _, test := range []struct {
		name          string
		timeoutBefore bool
		live          bool
		chunk         core.StreamChunk
		want          error
	}{
		{"timeout buffered", true, false, core.StreamChunk{Payload: []byte("undeliverable")}, nil},
		{"timeout while reading", true, true, core.StreamChunk{Err: context.Canceled}, nil},
		{"success before cleanup timeout", false, false, core.SuccessfulStreamTerminalChunk(), nil},
		{"upstream failure before cleanup timeout", false, true, core.StreamChunk{Err: early}, early},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			timeout := &core.ImageRequestTimeoutError{Limit: time.Second}
			if test.timeoutBefore {
				cancel(timeout)
			}
			remaining := make(chan core.StreamChunk, 1)
			var buffered []core.StreamChunk
			if test.live {
				remaining <- test.chunk
			} else {
				buffered = []core.StreamChunk{test.chunk}
			}
			close(remaining)
			var calls atomic.Int32
			out := m.wrapStreamResult(&streamAttempt{
				ctx:         ctx,
				resultCtx:   t.Context(),
				auth:        auth,
				provider:    auth.Provider,
				routeModel:  "fixture",
				resultModel: "fixture",
			}, nil, buffered, remaining, OAuthModelAliasResult{}, func() bool {
				calls.Add(1)
				cancel(timeout)
				return false
			})
			var chunks []core.StreamChunk
			for chunk := range out.Chunks {
				chunks = append(chunks, chunk)
			}
			if calls.Load() != 1 {
				t.Fatalf("lease released %d times", calls.Load())
			}
			switch {
			case test.timeoutBefore:
				if len(chunks) != 1 || !core.IsImageRequestTimeout(chunks[0].Err) || len(chunks[0].Payload) > 0 {
					t.Fatalf("timeout returned %d chunks, want one error without payload", len(chunks))
				}
			case test.want != nil:
				if len(chunks) != 1 || !errors.Is(chunks[0].Err, test.want) {
					t.Fatalf("first failure was lost or followed by another terminal: %+v", chunks)
				}
			default:
				if len(chunks) != 0 {
					t.Fatalf("terminal success followed by %d chunks", len(chunks))
				}
			}
		})
	}
}

func TestStreamDeliveryFreesSlotAtImageDeadlineWithSlowReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewManagerWithIsolatedModels(nil, nil, nil)
		auth := &Auth{ID: "fixture", Provider: "codex", Status: StatusActive}
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		chunks := make([]core.StreamChunk, core.StreamBufferSize+2)
		for i := range chunks {
			chunks[i].Payload = []byte{byte(i)}
		}
		remaining := make(chan core.StreamChunk)
		close(remaining)
		var calls atomic.Int32
		entity := &admission.Entity{}
		if !entity.TryAcquire(1) {
			t.Fatal("could not reserve a credential slot")
		}
		reservation := &authRequestReservation{entity: entity}
		slot := &core.AuthRequestSlot{}
		slot.Bind(reservation)
		if !slot.Commit() {
			t.Fatal("reservation was not committed")
		}
		out := m.wrapStreamResult(&streamAttempt{
			ctx:         ctx,
			resultCtx:   t.Context(),
			auth:        auth,
			provider:    auth.Provider,
			routeModel:  "fixture",
			resultModel: "fixture",
			opts:        core.Options{AuthRequestSlot: slot},
		}, nil, chunks, remaining, OAuthModelAliasResult{}, func() bool { calls.Add(1); return false })
		synctest.Wait()
		if !entity.Busy(1) || len(out.Chunks) != cap(out.Chunks) || calls.Load() != 0 {
			t.Fatal("test did not create backpressure")
		}
		cancel(&core.ImageRequestTimeoutError{Limit: time.Second})
		synctest.Wait()
		if calls.Load() != 1 {
			t.Error("lease remained held by a full downstream queue")
		}
		if s := entity.Snapshot(time.Now()); s.Active != 0 || s.CompletedRPM60 != 1 {
			t.Errorf("reservation active=%d completed=%d", s.Active, s.CompletedRPM60)
		}
		count, failures := 0, 0
		for chunk := range out.Chunks {
			if core.IsImageRequestTimeout(chunk.Err) && count == core.StreamBufferSize {
				failures++
				continue
			}
			if chunk.Err != nil || len(chunk.Payload) != 1 || chunk.Payload[0] != byte(count) {
				t.Errorf("unexpected buffered chunk at %d", count)
				break
			}
			count++
		}
		synctest.Wait()
		if s := entity.Snapshot(time.Now()); s.CompletedRPM60 != 1 {
			t.Errorf("reservation completed %d times", s.CompletedRPM60)
		}
		if count != core.StreamBufferSize || failures != 1 {
			t.Errorf("delivered %d buffered payloads and %d timeouts", count, failures)
		}

	})
}

func BenchmarkStreamDelivery(b *testing.B) {
	m := NewManagerWithIsolatedModels(nil, nil, nil)
	auth := &Auth{ID: "fixture", Provider: "codex", Status: StatusActive}
	ctx := b.Context()
	for _, tc := range []struct {
		name        string
		count, size int
	}{{"short", 1, 64}, {"stream", 128, 2048}, {"large", 4, 1 << 20}} {
		b.Run(tc.name, func(b *testing.B) {
			remaining := make(chan core.StreamChunk)
			close(remaining)
			buffered := make([]core.StreamChunk, tc.count)
			payload := bytes.Repeat([]byte("x"), tc.size)
			for i := range buffered {
				buffered[i].Payload = payload
			}
			b.ReportAllocs()
			for b.Loop() {
				result := m.wrapStreamResult(&streamAttempt{
					ctx:         ctx,
					resultCtx:   ctx,
					auth:        auth,
					provider:    auth.Provider,
					routeModel:  "fixture",
					resultModel: "fixture",
				}, nil, buffered, remaining, OAuthModelAliasResult{}, nil)
				n := 0
				for chunk := range result.Chunks {
					if chunk.Err != nil || len(chunk.Payload) != len(payload) || &chunk.Payload[0] != &payload[0] {
						b.Fatal("payload copied or lost")
					}
					n++
				}
				if n != tc.count {
					b.Fatal(n)
				}
			}
		})
	}
}

func TestStreamDeliveryAbandonedReaderDoesNotHoldLocalInterruption(t *testing.T) {
	for _, test := range []struct {
		name  string
		cause error
	}{
		{"image", &core.ImageRequestTimeoutError{Limit: time.Second}},
		{"replacement", errRuntimeAuthInstanceRetired},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := NewManagerWithIsolatedModels(nil, nil, nil)
				auth := &Auth{ID: "fixture", Provider: "codex"}
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				remaining := make(chan core.StreamChunk)
				defer close(remaining)
				buffered := make([]core.StreamChunk, core.StreamBufferSize+1)
				for i := range buffered {
					buffered[i].Payload = []byte("data")
				}
				out := m.wrapStreamResult(&streamAttempt{
					ctx:         ctx,
					resultCtx:   t.Context(),
					auth:        auth,
					provider:    auth.Provider,
					routeModel:  "fixture",
					resultModel: "fixture",
				}, nil, buffered, remaining, OAuthModelAliasResult{}, nil)
				synctest.Wait()
				cancel(test.cause)
				synctest.Wait()
				time.Sleep(2 * streamDiscardDrainTimeout)
				synctest.Wait()
				for range core.StreamBufferSize {
					if c, ok := <-out.Chunks; !ok || c.Err != nil {
						t.Fatal("queued data was lost")
					}
				}
				select {
				case _, ok := <-out.Chunks:
					if ok {
						t.Fatal("timed out terminal arrived after cleanup")
					}
				default:
					t.Fatal("stream did not close after bounded drain")
				}
			})
		})
	}
}
