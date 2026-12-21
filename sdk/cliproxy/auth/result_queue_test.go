package auth

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestResultQueueKeepsNewGenerationAfterOldFailure(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"stale", ErrAuthMutationIdentityChanged},
		{"unserializable", nil},
		{"operation-canceled", context.Canceled},
		{"temporary", errors.New("temporary")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := newResultPersistenceCoordinator(nil)
			defer q.cancel()
			entry := &resultPersistenceEntry{authID: "fixture", generation: 2, active: true, retryCount: 5}
			q.entries[entry.authID] = entry
			q.active = 1
			work := &resultPersistenceWork{entry: entry, generation: 1}
			q.finish(work, resultWrite{err: tc.err, terminal: tc.err == nil})
			if tc.name == "temporary" {
				if delay := time.Until(entry.retryAt); delay <= 0 || delay > resultPersistenceRetryBase || entry.retryCount != 1 {
					t.Fatal("stale backoff or no throttling")
				}
				entry.retryAt = time.Time{}
			}
			next, wait, closed := q.takeReadyWork()
			if next == nil || next.generation != 2 || tc.name != "temporary" && next.entry.retryCount != 0 || wait != 0 || closed {
				t.Fatalf("newer write was discarded or inherited stale retry delay (%v)", wait)
			}
			q.finish(next, resultWrite{persisted: true})
			if len(q.entries) != 0 || q.active != 0 || len(q.queue) != 0 {
				t.Fatal("queue did not drain")
			}
		})
	}
}

type queuedWriteFixture struct {
	started   chan struct{}
	release   chan struct{}
	persisted chan struct{}
	attempts  int
}

func (f *queuedWriteFixture) dirtyResultPersistenceAuthIDs(int, map[string]struct{}) ([]string, bool) {
	return nil, false
}
func (f *queuedWriteFixture) writeLatestResult(ctx context.Context, id string) resultWrite {
	f.attempts++
	if f.attempts == 1 {
		close(f.started)
		select {
		case <-ctx.Done():
			return resultWrite{err: ctx.Err()}
		case <-f.release:
		}
		return resultWrite{err: ErrAuthMutationIdentityChanged}
	}
	if f.attempts == 2 && id == "fixture" {
		close(f.persisted)
	}
	return resultWrite{persisted: true}
}

func TestResultQueueDrainsReplacementAfterStaleCommit(t *testing.T) {
	backend := &queuedWriteFixture{started: make(chan struct{}), release: make(chan struct{}), persisted: make(chan struct{})}
	q := newResultPersistenceCoordinator(backend)
	q.workerLimit = 1
	q.drainTimeout = time.Second
	defer q.close()
	if !q.enqueue("fixture") {
		t.Fatal("initial enqueue failed")
	}
	select {
	case <-backend.started:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not claim write")
	}
	if !q.enqueue("fixture") {
		t.Fatal("replacement enqueue failed")
	}
	close(backend.release)
	select {
	case <-backend.persisted:
	case <-time.After(2 * time.Second):
		t.Fatal("new result lost during stale commit")
	}
	q.close()
	metrics := q.snapshot(producerCounts{})
	if metrics.Persisted != 1 || metrics.Coalesced != 1 || metrics.Terminal != 1 || metrics.Abandoned != 0 || metrics.Active != 0 {
		t.Fatalf("unexpected queue outcome %#v", metrics)
	}
}
