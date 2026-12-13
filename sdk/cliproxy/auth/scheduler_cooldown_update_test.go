package auth

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/fillorder"
)

func newCooldownTestShard(n int, now time.Time) *modelScheduler {
	m := &modelScheduler{entries: make(map[string]*scheduledAuth, n)}
	for i := range n {
		id := fmt.Sprintf("candidate-%d", i)
		a := &Auth{ID: id, Provider: "test", fillOrderRecord: &fillorder.Record{Rank: uint64(n - i)}}
		meta := buildScheduledAuthMetaWithSupportedModels(a, nil)
		meta.websocketEnabled = i%2 == 0
		if i%3 == 1 {
			meta.hasAccessTokenExpiry = true
			meta.accessTokenExpiresAt = now.Add(time.Hour + time.Duration(i)*time.Second)
		}
		m.entries[id] = buildScheduledAuth(meta, "", now)
	}
	m.rebuildIndexesLocked()
	return m
}

func cooldownTestMeta(e *scheduledAuth, until time.Time) *scheduledAuthMeta {
	meta := *e.meta
	a := e.auth.Clone()
	a.Unavailable = !until.IsZero()
	a.NextRetryAfter = until
	a.Quota.Exceeded = a.Unavailable
	meta.auth = a
	return &meta
}

func TestCooldownUpdatePreservesSaturatedIndex(t *testing.T) {
	_, limiter, limit := benchmarkLimitedReadyView(1500, 0)
	now := limiter.nowTime()
	m := newCooldownTestShard(1500, now)
	pick := func() {
		t.Helper()
		v := &m.readyByPriority[0].all
		a, b := v.pickWithRequestLimit(schedulerStrategyRoundRobin, nil, limit, limiter)
		if a != nil || !b.limited() {
			t.Fatalf("bad saturation decision: %v %+v", a, b)
		}
	}
	pick()
	before := SelectionMetricsSnapshot()
	e := m.entries["candidate-615"]
	m.upsertEntryLocked(cooldownTestMeta(e, now.Add(time.Second)), now)
	pick()
	if checks := SelectionMetricsSnapshot().CandidateChecks - before.CandidateChecks; checks != 0 {
		t.Fatalf("cold entry caused %d fresh reservation checks", checks)
	}
	m.promoteExpiredLocked(now.Add(2 * time.Second))
	pick()
	after := SelectionMetricsSnapshot()
	if after.CandidateChecks-before.CandidateChecks > 1 || after.IndexRebuilds != before.IndexRebuilds || len(m.blocked) != 0 || len(m.readyByPriority[0].all.limited.excluded) != 1500 {
		t.Fatal("recovery lost existing exclusions")
	}
}

func TestCooldownUpdatesMatchFullProjection(t *testing.T) {
	const count = 80
	_, limiter, limit := benchmarkLimitedReadyView(count, 25)
	now := limiter.nowTime()
	m := newCooldownTestShard(count, now)
	random := rand.New(rand.NewSource(211))
	views := func(b *readyBucket) []*readyView { return []*readyView{&b.all, &b.ws, &b.fill, &b.fillWS} }
	for _, view := range views(m.readyByPriority[0]) {
		i := view.requestLimitIndex(limiter, now)
		for _, e := range view.flat {
			if ok, b := limiter.availableAt(e.auth.ID, limit(e.auth), now); !ok {
				i.exclude(e, b, now)
			}
		}
	}
	list := func(entries []*scheduledAuth) []string {
		ids := make([]string, len(entries))
		for i, e := range entries {
			ids[i] = e.auth.ID
		}
		return ids
	}
	for step := range 650 {
		e := m.entries[fmt.Sprintf("candidate-%d", random.Intn(count))]
		var until time.Time
		if random.Intn(3) != 0 {
			until = now.Add((1 + time.Duration(random.Intn(6))) * time.Second)
		}
		m.upsertEntryLocked(cooldownTestMeta(e, until), now)
		reference := &modelScheduler{entries: map[string]*scheduledAuth{}}
		for id, entry := range m.entries {
			reference.entries[id] = buildScheduledAuth(entry.meta, "", now)
		}
		reference.rebuildIndexesLocked()
		if !slices.Equal(list(m.blocked), list(reference.blocked)) || !slices.Equal(m.priorityOrder, reference.priorityOrder) || len(m.expiring) != len(reference.expiring) {
			t.Fatalf("blocked, priority or expiry index mismatch at %d", step)
		}
		for i, e := range m.expiring {
			if e.expiryIndex != i || i > 0 && m.expiring.Less(i, (i-1)/2) {
				t.Fatal("broken expiry heap")
			}
		}
		for v, view := range views(m.readyByPriority[0]) {
			cmp := views(reference.readyByPriority[0])[v]
			if !slices.Equal(list(view.flat), list(cmp.flat)) {
				t.Fatalf("ordered view %d changed at step %d", v, step)
			}
			i := view.requestLimitIndex(limiter, now)
			if len(i.available)+len(i.excluded) != len(view.flat) {
				t.Fatal("lost membership")
			}
			next := -1
			for j := len(view.flat) - 1; j >= 0; j-- {
				entry := view.flat[j]
				id := entry.auth.ID
				if i.order[id] != j {
					t.Fatal("incorrect id order")
				}
				if ix, present := i.positions[id]; present {
					if i.available[ix] != entry {
						t.Fatal("incorrect random position")
					}
					next = j
					if ok, b := limiter.availableAt(id, limit(entry.auth), now); !ok {
						i.exclude(entry, b, now)
						next = i.nextOrdered(j+1, false)
					}
				}
				if got := i.nextOrdered(j, false); got != next {
					t.Fatalf("successor at %d is %d, want %d", j, got, next)
				}
			}
		}
	}
}

func BenchmarkCooldownAndRecovery(b *testing.B) {
	for _, n := range []int{10000, 100000} {
		for _, edge := range []string{"first", "middle", "last"} {
			b.Run(fmt.Sprintf("n=%d/%s", n, edge), func(b *testing.B) {
				_, limiter, limit := benchmarkLimitedReadyView(n, 0)
				now := limiter.nowTime()
				m := newCooldownTestShard(n, now)
				flat := m.readyByPriority[0].all.flat
				e := flat[map[string]int{"first": 0, "middle": n / 2, "last": n - 1}[edge]]
				off, on := cooldownTestMeta(e, now.Add(time.Second)), cooldownTestMeta(e, time.Time{})
				pick := func() {
					if winner, block := m.readyByPriority[0].all.pickWithRequestLimit(schedulerStrategyRoundRobin, nil, limit, limiter); winner != nil || !block.limited() {
						b.Fatal("invalid winner")
					}
				}
				pick()
				before := SelectionMetricsSnapshot()
				b.ReportAllocs()
				for b.Loop() {
					m.upsertEntryLocked(off, now)
					pick()
					m.upsertEntryLocked(on, now)
					pick()
				}
				b.ReportMetric(float64(SelectionMetricsSnapshot().CandidateChecks-before.CandidateChecks)/float64(b.N), "checks/op")
			})
		}
	}
}
