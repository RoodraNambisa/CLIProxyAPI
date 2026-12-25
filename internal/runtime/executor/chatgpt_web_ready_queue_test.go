package executor

import (
	"math/rand"
	"slices"
	"strconv"
	"testing"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

// Keeping a single worker busy must not let repeated credential replacement
// accumulate an unbounded sequence of empty queue slots.
func TestChatGPTWebAccountInfoQueueReplacementBound(t *testing.T) {
	r := newChatGPTWebAccountInfoRuntime(nil, nil)
	defer r.close()
	r.cfg.RefreshWorkers = 1
	r.cfg.RefreshQueueSize = 2
	work := func(id string) chatGPTWebAccountInfoWork {
		return chatGPTWebAccountInfoWork{target: chatgptwebauth.AccountInfoRefreshTarget{AuthID: id, AuthInstanceID: "one"}}
	}
	if !r.enqueueLocked(work("retained")) {
		t.Fatal("initial enqueue")
	}
	for i := 0; i < 4096; i++ {
		if !r.enqueueLocked(work("replaced")) {
			t.Fatalf("enqueue %d", i)
		}
		r.removeAuthInstance("replaced", "one")
	}
	if live, slots := r.queueLengthLocked(), len(r.ready.items); live != 1 || slots > 64 {
		t.Fatalf("after replacement: live=%d retained slots=%d", live, slots)
	}
	if next, ok := r.dequeueLocked(); !ok || next.target.AuthID != "retained" {
		t.Fatal("surviving item changed")
	}
}

func BenchmarkChatGPTWebAccountInfoReadyQueue(b *testing.B) {
	for _, tc := range []struct {
		name     string
		distinct int
	}{{"unique", 512}, {"repeated", 8}} {
		b.Run(tc.name, func(b *testing.B) {
			r := newChatGPTWebAccountInfoRuntime(nil, nil)
			defer r.close()
			r.cfg.RefreshWorkers = 1
			r.cfg.RefreshQueueSize = 512
			work := make([]chatGPTWebAccountInfoWork, 512)
			for i := range work {
				work[i].target = chatgptwebauth.AccountInfoRefreshTarget{AuthID: "item-" + strconv.Itoa(i%tc.distinct), AuthInstanceID: "instance"}
			}
			b.ReportAllocs()
			for b.Loop() {
				for _, item := range work {
					if !r.enqueueLocked(item) {
						b.Fatal("queue full")
					}
				}
				for range work {
					item, ok := r.dequeueLocked()
					if !ok {
						b.Fatal("queue empty")
					}
					r.releaseWorkEpochLocked(item)
				}
			}
		})
	}
}

// Compare the index with a simple reference FIFO across mixed removals,
// repeated credentials, partial cancellation, compaction and draining.
func TestChatGPTWebReadyQueueMatchesFIFO(t *testing.T) {
	var q accountInfoReadyQueue
	var want []chatGPTWebAccountInfoWork
	rng := rand.New(rand.NewSource(17))
	for step := range 20000 {
		key := "target-" + strconv.Itoa(rng.Intn(13))
		switch rng.Intn(10) {
		case 0, 1:
			var removed []int
			q.remove(key, func(work chatGPTWebAccountInfoWork) { removed = append(removed, work.index) })
			kept := want[:0]
			for _, w := range want {
				if w.target.AuthID == key {
					if len(removed) == 0 || removed[0] != w.index {
						t.Fatalf("step %d: removal order", step)
					}
					removed = removed[1:]
				} else {
					kept = append(kept, w)
				}
			}
			if len(removed) != 0 {
				t.Fatalf("step %d: unexpected removals", step)
			}
			want = kept
		case 2, 3:
			got, ok := q.pop()
			if ok != (len(want) > 0) || ok && got.index != want[0].index {
				t.Fatalf("step %d: pop returned %d", step, got.index)
			}
			if ok {
				want = want[1:]
			}
		case 4:
			ignore := func(w chatGPTWebAccountInfoWork) bool { return w.index%7 == 0 }
			q.replace(slices.DeleteFunc(q.active(), ignore))
			want = slices.DeleteFunc(want, ignore)
		default:
			w := chatGPTWebAccountInfoWork{target: chatgptwebauth.AccountInfoRefreshTarget{AuthID: key}, index: step}
			q.push(key, w)
			want = append(want, w)
		}
		if q.count != len(want) {
			t.Fatalf("step %d: live=%d, want %d", step, q.count, len(want))
		}
		matches := q.matching(key)
		var positions []int
		for w := range matches {
			positions = append(positions, w.index)
		}
		var expected []int
		for _, w := range want {
			if w.target.AuthID == key {
				expected = append(expected, w.index)
			}
		}
		if !slices.Equal(positions, expected) {
			t.Fatalf("step %d: indices=%v, want %v", step, positions, expected)
		}
	}
}
