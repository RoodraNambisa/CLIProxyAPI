package auth

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type indexedSessionExecutor struct{ schedulerTestExecutor }

func (indexedSessionExecutor) Identifier() string { return "codex" }

const indexedSessionModel = "index-affinity-test-model"

func indexedSessionFixture(t *testing.T, strategy string, across, failover bool, concurrency int) (*Manager, *SessionAffinitySelector) {
	t.Helper()
	var base Selector = &RoundRobinSelector{}
	switch strategy {
	case "fill-first":
		base = &FillFirstSelector{}
	case "weighted-round-robin":
		base = &WeightedRoundRobinSelector{}
	case "random":
		base = &RandomSelector{}
	}
	selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: base, AcrossPriorities: across, Failover: &failover})
	mgr := NewManager(nil, selector, nil)
	mgr.RegisterExecutor(indexedSessionExecutor{})
	mgr.SetConfig(&config.Config{Routing: config.RoutingConfig{Strategy: strategy, SessionAffinity: true, PerAuthConcurrency: concurrency}})
	t.Cleanup(selector.Stop)
	t.Cleanup(mgr.admission.Close)
	for i := range 4 {
		id := fmt.Sprintf("affinity-%d", i)
		reg := registry.GetGlobalRegistry()
		reg.RegisterClient(id, "codex", []*registry.ModelInfo{{ID: indexedSessionModel}})
		t.Cleanup(func() { reg.UnregisterClient(id) })
		a := &Auth{ID: id, Provider: "codex", Attributes: map[string]string{"priority": fmt.Sprint(3 - i/2), "websockets": fmt.Sprint(i%2 == 1), "weight": "1"}}
		if _, err := mgr.Register(WithSkipPersist(t.Context()), a); err != nil {
			t.Fatal(err)
		}
	}
	return mgr, selector
}

func indexedSessionOptions(session string) core.Options {
	return core.Options{Headers: http.Header{"Session-Id": {session}}, AuthRequestSlot: newAuthRequestSlot(nil, nil)}
}

func selectionOutcome(a *Auth, err error) string {
	if a != nil {
		return a.ID
	}
	var reason *Error
	if errors.As(err, &reason) {
		return reason.Code
	}
	if isAuthRequestLimitedError(err) {
		return "limited"
	}
	return fmt.Sprint(err)
}

func TestIndexedSessionMatchesLegacy(t *testing.T) {
	// Reuse each manager and cursor for the whole sequence. Include strict
	// binding, promotion on recovery, websocket-only and filtered candidates.
	for _, strategy := range []string{"round-robin", "fill-first"} {
		for _, across := range []bool{false, true} {
			for _, failover := range []bool{false, true} {
				name := fmt.Sprintf("%s/across=%v/failover=%v", strategy, across, failover)
				t.Run(name, func(t *testing.T) {
					m, s := indexedSessionFixture(t, strategy, across, failover, 1)
					run := func(indexed bool) []string {
						if rr, ok := s.fallback.(*RoundRobinSelector); ok {
							rr.cursors = nil
						}
						var results []string
						for _, websocket := range []bool{false, true} {
							ctx := m.WithRoutingPolicySnapshot(t.Context())
							if websocket {
								ctx = core.WithDownstreamWebsocket(ctx)
							}
							for _, mask := range []int{0, 1, 2, 3, 4, 7, 10, 15} {
								for _, id := range []string{"", "affinity-0", "affinity-1", "affinity-2", "affinity-3", "missing"} {
									opts := indexedSessionOptions(fmt.Sprintf("case-%t-%d-%s", websocket, mask, id))
									if id != "" {
										s.BindSession(ctx, "codex", indexedSessionModel, opts, id)
									}
									allowed := func(a *Auth) bool {
										return mask&(1<<int(a.ID[len(a.ID)-1]-'0')) == 0
									}
									var picked *Auth
									var err error
									if indexed {
										picked, _, _, err = m.pickNextMixedImmediate(ctx, []string{"codex"}, indexedSessionModel, opts, nil, allowed)
									} else {
										picked, _, _, err = m.pickNextMixedLegacy(ctx, []string{"codex"}, indexedSessionModel, opts, nil, allowed)
									}
									results = append(results, selectionOutcome(picked, err))
									opts.AuthRequestSlot.Release()
								}
							}
						}
						return results
					}
					want, got := run(false), run(true)
					for i, id := range want {
						if got[i] != id {
							t.Fatalf("case %d (ws=%t, mask index=%d, binding index=%d): got %s, want %s", i, i >= 48, (i%48)/6, i%6, got[i], id)
						}
					}
				})
			}
		}
	}
}

func TestIndexedSessionConcurrentCapacityAndRelease(t *testing.T) {
	for _, strategy := range []string{"round-robin", "fill-first", "random"} {
		t.Run(strategy, func(t *testing.T) {
			m, s := indexedSessionFixture(t, strategy, false, true, 1)
			ctx := m.WithRoutingPolicySnapshot(t.Context())
			const count = 80
			slots := make(chan *core.AuthRequestSlot, count)
			winners := make(chan string, count)
			before := SelectionMetricsSnapshot()
			var wg sync.WaitGroup
			for i := range count {
				wg.Go(func() {
					opts := indexedSessionOptions(fmt.Sprint(i))
					s.BindSession(ctx, "codex", indexedSessionModel, opts, "affinity-0")
					a, _, _, err := m.pickNextMixedImmediate(ctx, []string{"codex"}, indexedSessionModel, opts, nil)
					if err != nil {
						if !isAuthRequestLimitedError(err) {
							t.Errorf("expected limit error: %v", err)
						}
						return
					}
					slots <- opts.AuthRequestSlot
					winners <- a.ID
				})
			}
			wg.Wait()
			after := SelectionMetricsSnapshot()
			if after.FastPaths-before.FastPaths != count || after.CompatibilityPaths != before.CompatibilityPaths {
				t.Errorf("unexpected path counts fast=%d legacy=%d", after.FastPaths-before.FastPaths, after.CompatibilityPaths-before.CompatibilityPaths)
			}
			close(slots)
			close(winners)
			seen := map[string]int{}
			for id := range winners {
				seen[id]++
			}
			if len(seen) != 4 || len(slots) != 4 {
				t.Errorf("reserved: %v", seen)
			}
			for slot := range slots {
				slot.Release()
				slot.Release()
			}
			opts := indexedSessionOptions("resume")
			defer opts.AuthRequestSlot.Release()
			s.BindSession(ctx, "codex", indexedSessionModel, opts, "affinity-1")
			a, _, _, err := m.pickNextMixedImmediate(ctx, []string{"codex"}, indexedSessionModel, opts, nil)
			if err != nil || a == nil || a.ID != "affinity-1" {
				t.Errorf("failed to resume after release: %v, %v", a, err)
			}
		})
	}
}

func TestIndexedSessionCompatibilityGuards(t *testing.T) {
	m, s := indexedSessionFixture(t, "round-robin", true, true, 1)
	ctx := m.WithRoutingPolicySnapshot(t.Context())
	opts := indexedSessionOptions("pinned")
	s.BindSession(ctx, "codex", indexedSessionModel, opts, "affinity-1")
	for _, tc := range []struct {
		opts      core.Options
		providers []string
		tried     map[string]struct{}
	}{
		{setSelectionAttemptMetadata(opts, 1), []string{"codex"}, nil},
		{opts, []string{"codex", "other"}, nil},
		{opts, []string{"codex"}, map[string]struct{}{"affinity-0": {}}},
		{core.Options{Metadata: map[string]any{core.PinnedAuthMetadataKey: "affinity-0"}, AuthRequestSlot: opts.AuthRequestSlot}, []string{"codex"}, nil},
	} {
		if _, _, _, _, ok := m.tryIndexedSession(ctx, tc.providers, indexedSessionModel, tc.opts, tc.tried, nil); ok {
			t.Fatalf("used indexed path for %v", tc)
		}
	}
	if opts.AuthRequestSlot.Consumed() {
		t.Fatal("consumed capacity while deferring to full selector")
	}
}

func TestIndexedSessionModelChangeAndMappedProvider(t *testing.T) {
	for _, mode := range []string{"late", "case", "mapped-in", "mapped-out"} {
		t.Run(mode, func(t *testing.T) {
			m, s := indexedSessionFixture(t, "round-robin", false, true, 0)
			ctx := m.WithRoutingPolicySnapshot(t.Context())
			const id = "affinity-extra"
			provider := "codex"
			attrs := map[string]string{"priority": "9"}
			if mode == "mapped-in" {
				provider = "openai-compatibility"
				attrs["compat_name"] = "codex"
			} else if mode == "mapped-out" {
				attrs["compat_name"] = "another"
			}
			opts := indexedSessionOptions(mode)
			s.BindSession(ctx, "codex", indexedSessionModel, opts, "affinity-0")
			pick := func(want string) {
				t.Helper()
				opts.AuthRequestSlot = newAuthRequestSlot(nil, nil)
				defer opts.AuthRequestSlot.FinishReservation()()
				a, _, provider, err := m.pickNextMixedImmediate(ctx, []string{"codex"}, indexedSessionModel, opts, nil)
				if err != nil || a == nil || a.ID != want || a.ExecutionProvider() != provider {
					t.Fatalf("picked %s via %s, want %s", selectionOutcome(a, err), provider, want)
				}
			}
			pick("affinity-0")
			if _, err := m.Register(WithSkipPersist(ctx), &Auth{ID: id, Provider: provider, Attributes: attrs}); err != nil {
				t.Fatal(err)
			}
			pick("affinity-0")
			registered := indexedSessionModel
			if mode == "case" {
				registered = strings.ToUpper(registered)
			}
			registerSchedulerModels(t, provider, registered, id)
			want := id
			if mode == "mapped-out" {
				want = "affinity-0"
			}
			pick(want)
			m.RefreshSchedulerEntry(id)
			pick(want)
			registry.GetGlobalRegistry().UnregisterClient(id)
			pick("affinity-0")
		})
	}
}

func TestIndexedSessionDeniedKeyCannotExtendBinding(t *testing.T) {
	m, s := indexedSessionFixture(t, "round-robin", false, true, 0)
	m.SetConfig(clientPriorityConfig([]int{7}, nil))
	opts := indexedSessionOptions("denied")
	ctx := clientPriorityContext(t, "priority-fixture")
	s.BindSession(ctx, "codex", indexedSessionModel, opts, "affinity-0")
	primary, _ := s.sessionIDs(ctx, opts)
	key := "codex::" + primary + "::" + indexedSessionModel
	expiry := func() time.Time {
		s.cache.mu.RLock()
		defer s.cache.mu.RUnlock()
		return s.cache.entries[key].expiresAt
	}
	before := expiry()
	if before.IsZero() {
		t.Fatal("missing fixture binding")
	}
	a, _, _, err := m.pickNextMixedImmediate(ctx, []string{"codex"}, indexedSessionModel, opts, nil)
	if a != nil || err == nil || !expiry().Equal(before) || opts.AuthRequestSlot.Bound() {
		t.Fatal("denied request changed selection or binding")
	}
}

func TestIndexedSessionRejectsOldInstallation(t *testing.T) {
	m, _ := indexedSessionFixture(t, "round-robin", false, true, 1)
	m.SetConfig(clientPriorityConfig([]int{3}, nil))
	for i := range 2 {
		old, _ := m.GetByID(fmt.Sprintf("affinity-%d", i))
		replacement := old.Clone()
		replacement.Attributes["priority"] = "2"
		if _, err := m.Update(WithSkipPersist(t.Context()), replacement); err != nil {
			t.Fatal(err)
		}
		// Force the publication window of a delayed scheduler snapshot.
		m.scheduler.upsertAuth(old)
	}
	opts := indexedSessionOptions("old")
	a, _, _, err := m.pickNextMixedImmediate(clientPriorityContext(t, "priority-fixture"), []string{"codex"}, indexedSessionModel, opts, nil)
	if a != nil || err == nil || opts.AuthRequestSlot.Reserved() {
		t.Fatal("obsolete installation selected or left a lease")
	}
}

func TestIndexedSessionConcurrentAndMinuteLimit(t *testing.T) {
	m, _ := indexedSessionFixture(t, "round-robin", false, true, 1)
	m.SetConfig(&config.Config{Routing: config.RoutingConfig{SessionAffinity: true, PerAuthRequestLimit: 1, PerAuthConcurrency: 1, PerAuthRequestWindowMinutes: 60}})
	ctx := m.WithRoutingPolicySnapshot(t.Context())
	var active []func()
	for i := range 4 {
		opts := indexedSessionOptions(fmt.Sprint(i))
		a, _, _, err := m.pickNextMixedImmediate(ctx, []string{"codex"}, indexedSessionModel, opts, nil)
		if a == nil || err != nil || !opts.AuthRequestSlot.Commit() {
			t.Fatalf("reservation %d: %v", i, err)
		}
		active = append(active, opts.AuthRequestSlot.FinishReservation())
	}
	check := func(busy bool) {
		t.Helper()
		for range 2 {
			_, _, _, err := m.pickNextMixedImmediate(ctx, []string{"codex"}, indexedSessionModel, indexedSessionOptions("next"), nil)
			var limited *authRequestLimitedError
			if !errors.As(err, &limited) || (limited.concurrency > 0) != busy {
				t.Fatalf("busy=%v, got %v", busy, err)
			}
		}
	}
	check(true)
	for _, done := range active {
		done()
	}
	check(false)
}

func TestIndexedSessionMetadataPublication(t *testing.T) {
	m, s := indexedSessionFixture(t, "round-robin", false, true, 3)
	opts := indexedSessionOptions("change")
	s.BindSession(t.Context(), "codex", indexedSessionModel, opts, "affinity-0")
	before, _ := m.GetByID("affinity-0")
	after, updated, err := m.UpdateRuntimeMetadataIfCurrent(WithSkipPersist(t.Context()), before, map[string]any{"lifecycle_state": LifecycleStateReauthRequired})
	if err != nil || !updated || before.installationID != after.installationID {
		t.Fatalf("update failed: %v", err)
	}
	// Neither a late result nor an earlier scheduler callback may bring
	// the login-required record back into circulation.
	m.upsertCurrentResultAuthState(before)
	for i := range 2 {
		if i == 1 {
			m.scheduler.upsertAuth(before)
		}
		opts.AuthRequestSlot = newAuthRequestSlot(nil, nil)
		a, _, _, err := m.pickNextMixedImmediate(t.Context(), []string{"codex"}, indexedSessionModel, opts, nil)
		opts.AuthRequestSlot.FinishReservation()()
		if err != nil || a == nil || a.ID != "affinity-1" {
			t.Fatalf("pick %d: %s", i, selectionOutcome(a, err))
		}
	}
}
func TestIndexedSessionPriorityChangeIsImmediate(t *testing.T) {
	m, s := indexedSessionFixture(t, "round-robin", false, true, 1)
	opts := indexedSessionOptions("raise")
	defer opts.AuthRequestSlot.FinishReservation()()
	s.BindSession(t.Context(), "codex", indexedSessionModel, opts, "affinity-0")
	tier, _ := m.GetByID("affinity-2")
	tier.Attributes["priority"] = "17"
	m.mu.Lock()
	m.installAuthLocked(tier.ID, tier)
	m.mu.Unlock()
	a, _, _, err := m.pickNextMixedImmediate(t.Context(), []string{"codex"}, indexedSessionModel, opts, nil)
	if a == nil || a.ID != tier.ID || err != nil {
		t.Fatalf("promoted tier invisible: %s", selectionOutcome(a, err))
	}
}

func TestIndexedSessionSaturationWithCooldown(t *testing.T) {
	m, s := indexedSessionFixture(t, "round-robin", false, true, 1)
	ctx := m.WithRoutingPolicySnapshot(t.Context())
	// Leave one credential in cooldown and hold all remaining slots.
	a, _ := m.GetByID("affinity-0")
	a.Unavailable = true
	a.CooldownScope = cooldownScopeAuth
	a.NextRetryAfter = time.Now().Add(time.Minute)
	a.Quota.Exceeded = true
	if _, err := m.Update(WithSkipPersist(ctx), a); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		opts := indexedSessionOptions(fmt.Sprint(i))
		active, _, _, err := m.pickNextMixedImmediate(ctx, []string{"codex"}, indexedSessionModel, opts, nil)
		if active == nil || active.ID == a.ID || err != nil {
			t.Fatalf("bad active pick %v", err)
		}
		defer opts.AuthRequestSlot.FinishReservation()()
	}
	opts := indexedSessionOptions("hot")
	s.BindSession(ctx, "codex", indexedSessionModel, opts, a.ID)
	_, _, _, legacy := m.pickNextMixedLegacy(ctx, []string{"codex"}, indexedSessionModel, opts, nil, nil)
	if !isModelCooldownError(legacy) {
		t.Fatalf("expected cooldown, got %v", legacy)
	}
	for range 4 {
		_, _, _, err, ok := m.tryIndexedSession(ctx, []string{"codex"}, indexedSessionModel, opts, nil, nil)
		if !ok || !isModelCooldownError(err) || opts.AuthRequestSlot.Reserved() {
			t.Fatalf("lost cooldown or reserved capacity: %t %v", ok, err)
		}
	}
}
