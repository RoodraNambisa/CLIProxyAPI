package executor

import (
	"strconv"
	"testing"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func delayedFixture() *chatGPTWebAccountInfoRuntime {
	return &chatGPTWebAccountInfoRuntime{
		cfg:    config.ResolvedChatGPTWebAccountInfoConfig{RefreshWorkers: 2, RefreshQueueSize: 4},
		states: make(map[string]chatgptwebauth.AccountInfoAuthRuntimeState),

		wake: make(chan struct{}, 1),
	}
}

func TestChatGPTWebScheduleChoosesEarliestWork(t *testing.T) {
	target := chatgptwebauth.AccountInfoRefreshTarget{AuthID: "fixture"}
	now := time.Unix(1000, 0)
	for _, mode := range []chatGPTWebAccountInfoTriggerMode{chatGPTWebAccountInfoTriggerAutomaticRecheck, chatGPTWebAccountInfoTriggerForce} {
		for _, gap := range []time.Duration{0, time.Minute} {
			rt := delayedFixture()
			for i := range 4 {
				id := strconv.Itoa(i)
				work := chatGPTWebAccountInfoWork{target: target, taskID: id}
				if !rt.scheduleLocked("task:"+id, now.Add(time.Hour-time.Duration(i)*gap), work) {
					t.Fatal("not scheduled")
				}
			}
			want := "0"
			if gap != 0 {
				want = "3"
			}
			if !rt.handleScheduledTriggerLocked(target, mode, now) {
				t.Fatal("trigger missing")
			}
			for _, e := range rt.delayed.byKey {
				if e.work.force != (e.work.taskID == want) {
					t.Fatalf("mode %d, gap %v: trigger missed first task %s", mode, gap, want)
				}
				if e.work.force && e.due.Equal(now) != (mode == chatGPTWebAccountInfoTriggerForce) {
					t.Fatal("automatic promotion must preserve the retry deadline")
				}
			}
		}
	}
}

func BenchmarkChatGPTWebAccountSchedule(b *testing.B) {
	now := time.Unix(1000, 0)
	work := chatGPTWebAccountInfoWork{target: chatgptwebauth.AccountInfoRefreshTarget{AuthID: "fixture", AuthInstanceID: "fixture-v1"}}
	for _, remove := range []bool{false, true} {
		name := "replace"
		if remove {
			name = "remove"
		}
		b.Run(name, func(b *testing.B) {
			rt := delayedFixture()
			b.ReportAllocs()
			for b.Loop() {
				if !rt.scheduleLocked("retry:fixture", now, work) {
					b.Fatal("not scheduled")
				}
				if remove {
					entry := rt.removeScheduleLocked("retry:fixture")
					rt.releaseWorkEpochLocked(entry.work)
				}
			}
		})
	}
}

func TestChatGPTWebDelayedOperationsStayConsistent(t *testing.T) {
	var q accountInfoScheduleQueue
	base := time.Unix(1234, 0)
	check := func(want int, head string) {
		t.Helper()
		n, tasks := 0, 0
		for target, bucket := range q.byTarget {
			if len(bucket) == 0 {
				t.Fatal("empty target bucket")
			}
			for key, e := range bucket {
				if e.key != key || e.targetKey != target || e != q.byKey[key] || chatGPTWebAccountInfoTargetKey(e.work.target) != target || e.index < 0 || q.heap[e.index] != e {
					t.Fatal("schedule indexes diverged")
				}
				n++
				if e.work.taskID != "" {
					tasks++
				}
			}
		}
		if n != len(q.byKey) || n != len(q.heap) || tasks != q.tasks || tasks != want {
			t.Fatalf("target/key/heap/task: %d/%d/%d/%d", n, len(q.byKey), len(q.heap), q.tasks)
		}
		first := q.peek()
		if head == "" && first != nil || head != "" && (first == nil || first.key != head) {
			t.Fatalf("expected head %q", head)
		}
	}
	put := func(key, account, task string, seconds int, want bool) {
		t.Helper()
		work := chatGPTWebAccountInfoWork{target: chatgptwebauth.AccountInfoRefreshTarget{AuthID: account}, taskID: task}
		if _, ok := q.put(key, account, base.Add(time.Duration(seconds)*time.Second), work, 1); ok != want {
			t.Fatalf("admit %s=%t", key, ok)
		}
	}
	put("a", "one", "task", 1, true)
	put("b", "two", "", 2, true)
	check(1, "a")
	put("b", "one", "full", 0, false)
	check(1, "a")
	put("a", "two", "replacement", 3, true)
	check(1, "b")
	if q.byTarget["one"] != nil || q.firstFor("two", true) != q.byKey["a"] {
		t.Fatal("old target retained or retry missed")
	}
	put("a", "two", "", 3, true)
	check(0, "b")
	put("b", "two", "late", 2, true)
	entry := q.remove("b")
	check(0, "a")
	q.insert(entry, base.Add(3*time.Second))
	check(1, "a")
	q.move(entry, base)
	check(1, "b")
	q.reset()
	check(0, "")
}
