package auth

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestRequestLimitIndexAvoidsRepeatedSaturatedScan(t *testing.T) {
	view, limiter, policy := benchmarkLimitedReadyView(10000, 0)
	if entry, block := view.pickWithRequestLimit(schedulerStrategyRandom, nil, policy, limiter); entry != nil || !block.limited() {
		t.Fatal("expected request limit")
	}
	before := SelectionMetricsSnapshot().CandidateChecks
	for range 100 {
		if entry, block := view.pickWithRequestLimit(schedulerStrategyRandom, nil, policy, limiter); entry != nil || !block.limited() {
			t.Fatal("lost limit diagnostics")
		}
	}
	if got := SelectionMetricsSnapshot().CandidateChecks - before; got != 0 {
		t.Fatalf("rescanned %d known limited candidates", got)
	}
	if len(view.limited.expiry) != 10000 || len(view.limited.available) != 0 {
		t.Fatal("index not bounded by credential membership")
	}
}

func TestSaturatedRequestLimitRecoveryLookupSkipsReadyPool(t *testing.T) {
	now := time.Now()
	shard := &modelScheduler{entries: make(map[string]*scheduledAuth)}
	for i := range 10000 {
		id := fmt.Sprint("ready-", i)
		shard.entries[id] = &scheduledAuth{auth: &Auth{ID: id}, meta: &scheduledAuthMeta{}, state: scheduledStateReady}
	}
	for i := range 3 {
		id := fmt.Sprint("blocked-", i)
		shard.entries[id] = &scheduledAuth{auth: &Auth{ID: id}, meta: &scheduledAuthMeta{}, state: scheduledStateCooldown, nextRetryAt: now.Add(time.Duration(i+1) * time.Minute)}
	}
	shard.rebuildIndexesLocked()
	checks := 0
	next, ok := shard.blockedEarliestAtPriorityLocked(false, 0, func(entry *scheduledAuth) bool {
		checks++
		return entry.auth.ID == "blocked-1"
	})
	if !ok || !next.Equal(now.Add(2*time.Minute)) || checks != 2 {
		t.Fatalf("recovery lookup: next %v, found %v, checks %d", next, ok, checks)
	}
}

func TestRequestLimitIndexMixedSchedulerAndHotUpdate(t *testing.T) {
	scheduler := newSchedulerForTest(&RandomSelector{},
		&Auth{ID: "a", Provider: "alpha"}, &Auth{ID: "b", Provider: "beta"},
	)
	fixed := time.Now().Truncate(time.Minute).Add(time.Second)
	scheduler.requestLimiter.now = func() time.Time { return fixed }
	routing := internalconfig.RoutingConfig{PerAuthRequestLimit: 1, PerAuthRequestWindowMinutes: 1}
	scheduler.setRoutingConfig(routing)
	var accepted atomic.Int32
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			if picked, _, err := scheduler.pickMixed(t.Context(), []string{"alpha", "beta"}, "", core.Options{}, nil); picked != nil && err == nil {
				accepted.Add(1)
			} else if !isAuthRequestLimitedError(err) {
				t.Errorf("unexpected selection error: %v", err)
			}
		})
	}
	wg.Wait()
	if accepted.Load() != 2 {
		t.Fatalf("accepted %d, want two total slots", accepted.Load())
	}
	before := SelectionMetricsSnapshot().CandidateChecks
	for range 10 {
		if _, _, err := scheduler.pickMixed(t.Context(), []string{"alpha", "beta"}, "", core.Options{}, nil); !isAuthRequestLimitedError(err) {
			t.Fatalf("lost request-limit result: %v", err)
		}
	}
	if SelectionMetricsSnapshot().CandidateChecks != before {
		t.Fatal("mixed scheduler rescanned exhausted candidates")
	}
	scheduler.setRoutingConfig(routing)
	if _, _, err := scheduler.pickMixed(t.Context(), []string{"alpha", "beta"}, "", core.Options{}, nil); !isAuthRequestLimitedError(err) {
		t.Fatal("same config reset consumed quota")
	}
	routing.PerAuthRequestLimit = 2
	scheduler.setRoutingConfig(routing)
	for range 2 {
		if _, _, err := scheduler.pickMixed(t.Context(), []string{"alpha", "beta"}, "", core.Options{}, nil); err != nil {
			t.Fatalf("new generation stayed excluded: %v", err)
		}
	}
}

func TestRequestLimitIndexMixedRandomWeightsCredentialsNotProviders(t *testing.T) {
	a := buildReadyView([]*scheduledAuth{{auth: &Auth{ID: "a"}}})
	b := buildReadyView([]*scheduledAuth{{auth: &Auth{ID: "b"}}, {auth: &Auth{ID: "c"}}, {auth: &Auth{ID: "d"}}})
	views := []mixedRandomReadyView{{provider: "alpha", view: &a}, {provider: "beta", view: &b}}
	limiter := newAuthRequestWindowLimiter()
	counts := map[string]int{}
	for range 8000 {
		picked, provider, _ := pickMixedRandomWithRequestLimits(views, nil, func(*Auth) authRequestLimitPolicy { return authRequestLimitPolicy{} }, limiter)
		if picked == nil || (provider == "alpha") != (picked.ID == "a") {
			t.Fatal("lost candidate ownership")
		}
		counts[picked.ID]++
	}
	for _, id := range []string{"a", "b", "c", "d"} {
		if counts[id] < 1500 || counts[id] > 2500 {
			t.Fatalf("biased mixed random selection: %v", counts)
		}
	}
}

func TestRequestLimitIndexRestoresReleasedReservationAcrossViews(t *testing.T) {
	now := time.Now()
	limiter := newAuthRequestWindowLimiter()
	limiter.now = func() time.Time { return now }
	auth := &Auth{ID: "chosen"}
	first := buildReadyView([]*scheduledAuth{{auth: auth}})
	second := buildReadyView([]*scheduledAuth{{auth: auth}})
	slot := &core.AuthRequestSlot{}
	policy := func(*Auth) authRequestLimitPolicy {
		return authRequestLimitPolicy{limit: 1, windowMinutes: 1, requestSlot: slot}
	}
	if picked, _ := first.pickWithRequestLimit(schedulerStrategyRandom, nil, policy, limiter); picked == nil {
		t.Fatal("first reservation failed")
	}
	if picked, block := second.pickWithRequestLimit(schedulerStrategyRandom, nil, policy, limiter); picked != nil || !block.limited() {
		t.Fatal("reservation oversubscribed")
	}
	slot.Release()
	if picked, _ := second.pickWithRequestLimit(schedulerStrategyRandom, nil, policy, limiter); picked == nil {
		t.Fatal("released reservation remained excluded")
	}
	slot.Release()
	if picked, _ := first.pickWithRequestLimit(schedulerStrategyRandom, nil, policy, limiter); picked == nil {
		t.Fatal("original view missed release")
	}
	slot.Release()
}

func TestRequestLimitIndexDoesNotPublishStaleBlockAfterReleaseNotification(t *testing.T) {
	for _, change := range []string{"release", "reset", "remove"} {
		t.Run(change, func(t *testing.T) {
			now := time.Now()
			limiter := newAuthRequestWindowLimiter()
			policy := authRequestLimitPolicy{limit: 1, windowMinutes: 1}
			reservation, ok, _ := limiter.reserveAt("chosen", policy, now)
			if !ok {
				t.Fatal("reservation failed")
			}
			_, acquired, oldBlock := limiter.reserveAt("chosen", policy, now)
			if acquired || !oldBlock.limited() {
				t.Fatal("expected exhausted result")
			}
			switch change {
			case "release":
				reservation.Release()
			case "reset":
				limiter.reset(1)
				reservation.Release()
			case "remove":
				limiter.remove("chosen")
			}
			view := buildReadyView([]*scheduledAuth{{auth: &Auth{ID: "chosen"}}})
			index := view.requestLimitIndex(limiter, now)
			// The availability notification is consumed before the old result
			// reaches the view. It must not strand a newly available credential.
			index.exclude(view.flat[0], oldBlock, now)
			if len(index.excluded) != 0 || len(index.available) != 1 {
				t.Fatal("published stale request-limit exclusion")
			}
			if picked, _ := view.pickWithRequestLimit(schedulerStrategyRandom, nil, func(*Auth) authRequestLimitPolicy { return policy }, limiter); picked == nil {
				t.Fatal("lost released capacity")
			}
		})
	}
}

func TestRequestLimitIndexExpiryResetAndMissedChanges(t *testing.T) {
	for _, transition := range []string{"expiry", "reset", "remove", "journal_overflow"} {
		t.Run(transition, func(t *testing.T) {
			now := time.Now().Truncate(time.Minute).Add(time.Second)
			limiter := newAuthRequestWindowLimiter()
			limiter.now = func() time.Time { return now }
			view := buildReadyView([]*scheduledAuth{{auth: &Auth{ID: "chosen"}}})
			policy := func(*Auth) authRequestLimitPolicy { return authRequestLimitPolicy{limit: 1, windowMinutes: 1} }
			view.pickWithRequestLimit(schedulerStrategyRandom, nil, policy, limiter)
			if picked, _ := view.pickWithRequestLimit(schedulerStrategyRandom, nil, policy, limiter); picked != nil {
				t.Fatal("limit not applied")
			}
			switch transition {
			case "expiry":
				now = now.Add(time.Minute)
			case "reset":
				limiter.reset(2)
				if picked, _ := view.pickWithRequestLimit(schedulerStrategyRandom, nil, policy, limiter); picked != nil {
					t.Fatal("reset erased active window")
				}
				now = now.Add(time.Minute)
			case "remove":
				limiter.remove("chosen")
			case "journal_overflow":
				limiter.remove("chosen")
				for i := 0; i < requestLimitChangeHistory+1; i++ {
					limiter.remove(fmt.Sprint("unrelated-", i))
				}
			}
			if picked, _ := view.pickWithRequestLimit(schedulerStrategyRandom, nil, policy, limiter); picked == nil {
				t.Fatal("eligible credential never restored")
			}
		})
	}
}

func TestRequestLimitIndexDoesNotCacheRequestPredicates(t *testing.T) {
	view, limiter, policy := benchmarkLimitedReadyView(100, 10)
	deny := func(*scheduledAuth) bool { return false }
	if entry, _ := view.pickWithRequestLimit(schedulerStrategyRandom, deny, policy, limiter); entry != nil {
		t.Fatal("predicate ignored")
	}
	selectedID := limitedCandidateID(3)
	allowed := func(e *scheduledAuth) bool { return e.auth.ID == selectedID }
	for range 5 {
		entry, _ := view.pickWithRequestLimit(schedulerStrategyRandom, allowed, policy, limiter)
		if entry == nil || entry.auth.ID != selectedID {
			t.Fatal("request-local exclusion leaked")
		}
	}
}

func TestRequestLimitIndexKeepsUniformRandomSelection(t *testing.T) {
	view, limiter, policy := benchmarkLimitedReadyView(60, 10)
	counts := map[string]int{}
	for range 6000 {
		entry, _ := view.pickWithRequestLimit(schedulerStrategyRandom, nil, policy, limiter)
		if entry == nil {
			t.Fatal("ready credential missing")
		}
		counts[entry.auth.ID]++
	}
	if len(counts) != 6 {
		t.Fatalf("selected %d credentials", len(counts))
	}
	for id, n := range counts {
		if n < 700 || n > 1300 {
			t.Fatalf("random distribution is biased for %s: %d", id, n)
		}
	}
}

func TestRequestLimitIndexUpdatesChangedCredentialPolicy(t *testing.T) {
	now := time.Now()
	limiter := newAuthRequestWindowLimiter()
	shard := &modelScheduler{entries: map[string]*scheduledAuth{}, readyByPriority: map[int]*readyBucket{}}
	auth := &Auth{ID: "chosen", Provider: "test"}
	meta := buildScheduledAuthMetaWithSupportedModels(auth, nil)
	shard.upsertEntryLocked(meta, now)
	view := &shard.readyByPriority[0].all
	policy := func(*Auth) authRequestLimitPolicy { return authRequestLimitPolicy{limit: 1, windowMinutes: 1} }
	view.pickWithRequestLimit(schedulerStrategyRandom, nil, policy, limiter)
	updated := auth.Clone()
	updated.Metadata = map[string]any{"plan_type": "new-plan"}
	shard.upsertEntryLocked(buildScheduledAuthMetaWithSupportedModels(updated, nil), now)
	unlimited := func(*Auth) authRequestLimitPolicy { return authRequestLimitPolicy{windowMinutes: 1} }
	if picked, _ := view.pickWithRequestLimit(schedulerStrategyRandom, nil, unlimited, limiter); picked == nil {
		t.Fatal("changed plan kept old limit exclusion")
	}
}

func TestOrderedRequestLimitIndexPreservesSuccessorAndSkipsSaturation(t *testing.T) {
	for _, strategy := range []schedulerStrategy{schedulerStrategyRoundRobin, schedulerStrategyFillFirst, schedulerStrategyWeightedRoundRobin} {
		t.Run(fmt.Sprint(strategy), func(t *testing.T) {
			view, limiter, policy := benchmarkLimitedReadyView(10000, 0)
			for _, entry := range view.flat {
				if ok, block := limiter.tryAcquireAt(entry.auth.ID, policy(entry.auth), limiter.nowTime()); !ok {
					view.requestLimitIndex(limiter, limiter.nowTime()).exclude(entry, block, limiter.nowTime())
				}
			}
			before := SelectionMetricsSnapshot().CandidateChecks
			for range 10 {
				if picked, block := view.pickWithRequestLimit(strategy, nil, policy, limiter); picked != nil || !block.limited() {
					t.Fatal("saturated selection did not preserve error")
				}
			}
			if SelectionMetricsSnapshot().CandidateChecks != before {
				t.Fatal("saturated ordered view rescanned credentials")
			}
			limiter.remove(limitedCandidateID(42))
			picked, _ := view.pickWithRequestLimit(strategy, nil, policy, limiter)
			if picked == nil || picked.auth.ID != limitedCandidateID(42) {
				t.Fatal("release did not restore indexed position")
			}
		})
	}
}

func TestOrderedAvailabilityRanksMatchStableCredentialOrder(t *testing.T) {
	for _, size := range []int{1, 63, 64, 65, 1024} {
		view, limiter, policy := benchmarkLimitedReadyView(size, 0)
		index := view.requestLimitIndex(limiter, limiter.nowTime())
		for i, entry := range view.flat {
			if i%2 == 0 {
				_, block := limiter.tryAcquireAt(entry.auth.ID, policy(entry.auth), limiter.nowTime())
				index.exclude(entry, block, limiter.nowTime())
			}
		}
		for phase := 0; phase < 2; phase++ {
			for position := 0; position <= size; position++ {
				for _, wrap := range []bool{false, true} {
					want := -1
					for i := position; i < size; i++ {
						if index.excluded[view.flat[i].auth.ID] == nil {
							want = i
							break
						}
					}
					if want < 0 && wrap {
						for i := 0; i < position && i < size; i++ {
							if index.excluded[view.flat[i].auth.ID] == nil {
								want = i
								break
							}
						}
					}
					if got := index.nextOrdered(position, wrap); got != want {
						t.Fatalf("size=%d position=%d wrap=%v: %d want %d", size, position, wrap, got, want)
					}
				}
			}
			for i := 0; i < size; i += 4 {
				index.restore(view.flat[i].auth.ID)
			}
		}
	}
}

func TestSuccessorHintTracksTheCredentialAcrossEdits(t *testing.T) {
	e := func(id string) *scheduledAuth { return &scheduledAuth{auth: &Auth{ID: id}} }
	a, b, c, d := e("a"), e("b"), e("c"), e("d")
	for _, limited := range []bool{false, true} {
		view := buildReadyView([]*scheduledAuth{a, b, d})
		limiter := newAuthRequestWindowLimiter()
		pick := func(want string) {
			t.Helper()
			var got *scheduledAuth
			if limited {
				view.requestLimitIndex(limiter, time.Now())
				got, _ = view.pickWithRequestLimit(schedulerStrategyRoundRobin, nil, nil, limiter)
			} else {
				got = view.pickRoundRobin(nil)
			}
			if got == nil || got.auth.ID != want {
				t.Fatalf("indexed=%t, expected next ID %q, got %v", limited, want, got)
			}
		}
		pick("a")
		pick("b")
		// Simulate a rebuilt view where B advanced, then a pinned choice, then
		// a removed cursor and a wrap. The ID remains authoritative throughout.
		view.flat = []*scheduledAuth{b, c, d}
		view.limited = nil
		pick("c")
		view.lastPicked = "b"
		pick("c")
		view.flat = []*scheduledAuth{a, b, d}
		view.limited = nil
		pick("d")
		pick("a")
	}
}

func TestRequestLimitChangeBufferBoundaries(t *testing.T) {
	l := newAuthRequestWindowLimiter()
	for _, n := range []int{0, 1, 4, 5, requestLimitChangeHistory, requestLimitChangeHistory + 1} {
		start := l.changeSequence.Load()
		for i := range n {
			l.changedLocked(fmt.Sprint(i))
		}
		var buf [4]requestLimitChange
		seq, changes, reset := l.changesAfter(start, buf[:])
		if seq != start+uint64(n) || reset != (n > requestLimitChangeHistory) {
			t.Fatalf("unexpected changes n=%d, seq=%d reset=%t", n, seq, reset)
		}
		if reset {
			continue
		}
		if len(changes) != n {
			t.Fatalf("got %d changes, want %d", len(changes), n)
		}
		for i, c := range changes {
			if c.authID != fmt.Sprint(i) {
				t.Fatalf("lost change %d", i)
			}
		}
	}
}

func TestIndexedRoundRobinCoversEveryAvailableCredential(t *testing.T) {
	view, limiter, policy := benchmarkLimitedReadyView(1000, 10)
	for pos := range 300 {
		picked, _ := view.pickWithRequestLimit(schedulerStrategyRoundRobin, nil, policy, limiter)
		if picked == nil || picked.auth.ID != limitedCandidateID(pos%100) {
			t.Fatalf("round-robin skipped a credential at pick %d", pos)
		}
	}
}

func TestRequestLimitChangesPublishAfterWrite(t *testing.T) {
	l := newAuthRequestWindowLimiter()
	const total = 2 * requestLimitChangeHistory
	const initial = 4
	// Require every reader to observe at least one non-empty batch before
	// allowing a fast writer to wrap the ring and force a full reset.
	for n := 1; n <= initial; n++ {
		l.changedLocked(fmt.Sprint(n))
	}
	var readers, observed sync.WaitGroup
	for range 4 {
		observed.Add(1)
		readers.Go(func() {
			var cursor uint64
			var small [4]requestLimitChange
			for cursor < total {
				seq, updates, reset := l.changesAfter(cursor, small[:])
				if cursor == 0 {
					observed.Done()
					if reset || seq != initial || len(updates) != initial {
						t.Errorf("missing initial changes: seq=%d, changes=%d, reset=%t", seq, len(updates), reset)
						return
					}
				}
				if seq < cursor || (!reset && len(updates) != int(seq-cursor)) || (reset && seq-cursor <= requestLimitChangeHistory) {
					t.Errorf("invalid cursor transition %d to %d (reset=%t)", cursor, seq, reset)
					return
				}
				for i, ch := range updates {
					if ch.authID != fmt.Sprint(cursor+uint64(i)+1) {
						t.Errorf("out-of-order update at %d", cursor+uint64(i)+1)
						return
					}
				}
				if cursor == seq {
					runtime.Gosched()
				}
				cursor = seq
			}
		})
	}
	observed.Wait()
	for n := initial + 1; n <= total; n++ {
		l.mu.Lock()
		l.changedLocked(fmt.Sprint(n))
		l.mu.Unlock()
	}
	readers.Wait()
}
