package cliproxy

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestModelSyncOverflowBoundedUnderCancellation(t *testing.T) {
	q := modelSyncQueue{queue: make(chan string, 1), cancel: func() {}}
	q.queue <- "running"
	if !q.enqueue("first", "", false) {
		t.Fatal("older task rejected")
	}
	for range 4096 {
		if !q.enqueue("replace", "", false) {
			t.Fatal("replacement rejected")
		}
		q.cancelTask("replace")
	}
	if len(q.overflow.links) != 1 {
		t.Fatalf("%d entries retained for one waiting task", len(q.overflow.links))
	}
	if !q.enqueue("replace", "", false) {
		t.Fatal("final replacement rejected")
	}
	for _, want := range []string{"running", "first", "replace"} {
		select {
		case got := <-q.queue:
			if got != want {
				t.Fatalf("delivery %q, want %q", got, want)
			}
		default:
			t.Fatalf("%q was lost", want)
		}
		q.promoteOverflowLocked()
	}
	if len(q.overflow.links) != 0 || len(q.queue) != 0 {
		t.Fatal("canceled generations delivered twice")
	}
}

func TestModelSyncBacklogMatchesFIFO(t *testing.T) {
	rng := rand.New(rand.NewPCG(32, 19))
	var got modelSyncBacklog
	var expected []string
	for range 10000 {
		id := fmt.Sprint(rng.IntN(80))
		switch rng.IntN(5) {
		case 0, 1:
			got.push(id)
			if !slices.Contains(expected, id) {
				expected = append(expected, id)
			}
		case 2:
			if len(expected) > 0 {
				id = expected[0]
			}
			fallthrough
		default:
			got.remove(id)
			if i := slices.Index(expected, id); i >= 0 {
				expected = slices.Delete(expected, i, i+1)
			}
		}
		cur, prev := got.first, ""
		for _, want := range expected {
			if cur != want || got.links[cur].prev != prev {
				t.Fatalf("order mismatch at %q after %q", cur, prev)
			}
			prev, cur = cur, got.links[cur].next
		}
		if cur != "" || got.last != prev || len(got.links) != len(expected) {
			t.Fatal("stale link or wrong tail")
		}
	}
}
func BenchmarkModelSyncOverflowChurn(b *testing.B) {
	var overflow modelSyncBacklog
	overflow.push("waiting")
	overflow.push("canceled")
	overflow.remove("canceled")
	b.ReportAllocs()
	for b.Loop() {
		overflow.push("canceled")
		overflow.remove("canceled")
	}
}
