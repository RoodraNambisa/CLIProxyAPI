package auth

import (
	"slices"
	"testing"
	"time"
)

func TestCandidateTiersMatchFilteredAndBlockedReference(t *testing.T) {
	now := time.Now()
	for _, timed := range []bool{false, true} {
		shard := &modelScheduler{entries: map[string]*scheduledAuth{}}
		for priority := range 8 {
			id := string(rune('a' + priority))
			meta := &scheduledAuthMeta{auth: &Auth{ID: id, Provider: "codex"}, priority: priority, websocketEnabled: priority%2 == 1}
			entry := buildScheduledAuth(meta, "", now)
			if timed && priority%3 == 1 {
				entry.state = scheduledStateCooldown
				entry.nextRetryAt = now.Add(time.Minute)
			}
			if priority == 2 {
				entry.state = scheduledStateBlocked
			}
			shard.entries[id] = entry
		}
		shard.rebuildIndexesLocked()
		before := slices.Clone(shard.priorityOrder)
		for mask := range 256 {
			allowed := func(e *scheduledAuth) bool { return mask&(1<<e.meta.priority) != 0 }
			for _, prefer := range []bool{false, true} {
				useWS := false
				for _, entry := range shard.entries {
					if prefer && entry.state == scheduledStateReady && entry.meta.websocketEnabled && allowed(entry) {
						useWS = true
					}
				}
				var want []int
				for i := 7; i >= 0; i-- {
					entry := shard.entries[string(rune('a'+i))]
					if allowed(entry) && (!useWS || entry.meta.websocketEnabled) && (entry.state == scheduledStateReady || !entry.nextRetryAt.IsZero()) {
						want = append(want, i)
					}
				}
				got, restricted := shard.candidatePrioritiesAndWebsocketRestrictionLocked(prefer, allowed, allowed)
				if restricted != useWS || !slices.Equal(got, want) {
					t.Fatalf("timed=%v filter=%d websocket=%v got %v/%v want %v/%v", timed, mask, prefer, got, restricted, want, useWS)
				}
				if !slices.Equal(before, shard.priorityOrder) {
					t.Fatal("selection mutated shared priority index")
				}
			}
		}
	}
}
