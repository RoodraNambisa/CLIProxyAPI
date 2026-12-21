package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func previewCredential(id string, priority int) *Auth {
	name := "route-preview-" + id + ".json"
	return &Auth{ID: name, FileName: name, Provider: "codex", Status: StatusActive, Attributes: map[string]string{"priority": strconv.Itoa(priority)}, Metadata: map[string]any{"access_token": "redacted-secret-value"}}
}
func registerPreviewAuth(t *testing.T, m *Manager, a *Auth, model string) *Auth {
	t.Helper()
	if model != "" {
		registry.GetGlobalRegistry().RegisterClient(a.ID, a.Provider, []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(a.ID) })
	}
	out, err := m.Register(WithSkipPersist(context.Background()), a)
	if err != nil {
		t.Fatal(err)
	}
	return out
}
func previewTestView(t *testing.T, m *Manager, q RoutingPreviewQuery, now time.Time) *RoutingPreview {
	t.Helper()
	view, err := m.PreviewRouting(context.Background(), q, now)
	if err != nil {
		t.Fatal(err)
	}
	return view
}

func TestRoutingPreviewReflectsEligibilityWithoutPicking(t *testing.T) {
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	now := time.Now().UTC()
	cfg := &config.Config{Routing: config.RoutingConfig{PerAuthConcurrency: 1, PerAuthRequestLimit: 1, PerAuthRequestWindowMinutes: 2, ServiceTierPolicy: "default-fast", PriorityOverrides: []config.RoutingPriorityOverride{{Priority: 3, Strategy: "random", ServiceTierPolicy: "force-standard"}}}}
	m.SetConfig(cfg)
	const model = "route-preview-model"
	a := registerPreviewAuth(t, m, previewCredential("a", 5), model)
	b := registerPreviewAuth(t, m, previewCredential("b", 5), model)
	ws := previewCredential("ws", 3)
	ws.Attributes["websockets"] = "true"
	ws.Metadata[TierModelsField] = map[string]any{model: "force-fast"}
	registerPreviewAuth(t, m, ws, model)
	registerPreviewAuth(t, m, previewCredential("not-registered", 5), "route-preview-other")
	cool := previewCredential("cooling", 5)
	cool.ModelStates = map[string]*ModelState{model: {Status: StatusError, Unavailable: true, NextRetryAfter: now.Add(time.Hour), Quota: QuotaState{Exceeded: true, NextRecoverAt: now.Add(time.Hour)}}}
	registerPreviewAuth(t, m, cool, model)
	disabled := previewCredential("disabled", 5)
	disabled.Disabled = true
	registerPreviewAuth(t, m, disabled, model)
	q := RoutingPreviewQuery{Model: model, Provider: "codex"}
	provider := m.scheduler.providers["codex"]
	before := len(provider.modelShards)
	for i := 0; i < 3; i++ {
		view := previewTestView(t, m, q, now)
		if view.Total != 6 || view.Available != 3 || view.Candidates != 2 || view.First == nil || *view.First != 5 {
			t.Fatalf("initial: %+v %+v", view, view.Priorities[0])
		}
		if view.Priorities[0].Reasons["model"] != 1 || view.Priorities[0].Reasons["disabled"] != 1 || view.Priorities[0].Reasons["cooldown"] != 1 {
			t.Fatalf("reasons %+v", view.Priorities[0].Reasons)
		}
		low := view.Priorities[1]
		if low.Strategy != "random" || low.Tier != "force-standard" || low.Rows[0].Tier != "force-fast" || low.Rows[0].TierSource != "model" {
			t.Fatalf("tier: %+v", low)
		}
	}
	if len(provider.modelShards) != before {
		t.Fatal("preview created scheduler state")
	}
	q.Websocket = true
	view := previewTestView(t, m, q, now)
	if !view.WebsocketPreferred || view.First == nil || *view.First != 3 {
		t.Fatalf("WS: %+v", view)
	}
	picked, err := m.scheduler.pickSingle(core.WithDownstreamWebsocket(context.Background()), "codex", model, core.Options{}, nil)
	if err != nil || picked.ID != ws.ID {
		t.Fatalf("actual websocket pick %v: %v", picked, err)
	}
	m.scheduler.requestLimiter.remove(ws.ID)
	q.Websocket = false
	e, ok := m.admission.Traffic.Acquire("credential", a.ID, 1)
	if !ok {
		t.Fatal("preview consumed concurrency")
	}
	ok, _ = m.authRequestLimiter().tryAcquireAt(b.ID, m.routingAuthRequestLimitPolicyForAuth(b), now)
	if !ok {
		t.Fatal("preview consumed RPM")
	}
	view = previewTestView(t, m, q, now)
	if view.Priorities[0].Reasons["concurrency"] != 1 || view.Priorities[0].Reasons["rpm"] != 1 || view.First == nil || *view.First != 3 {
		t.Fatalf("capacity %+v", view.Priorities)
	}
	e.Release()
	if view = previewTestView(t, m, q, now.Add(3*time.Minute)); view.First == nil || *view.First != 5 || view.Candidates != 2 {
		t.Fatalf("restored %+v", view)
	}
}

func TestRoutingPreviewBindingAndClientScope(t *testing.T) {
	for _, failover := range []bool{true, false} {
		selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &RoundRobinSelector{}, TTL: time.Hour, Failover: &failover, AcrossPriorities: true})
		defer selector.cache.Stop()
		m := NewManager(nil, selector, nil)
		cfg := &config.Config{Routing: config.RoutingConfig{PerAuthConcurrency: 1, SessionAffinity: true, SessionAffinityFailover: &failover, SessionAffinityCapacitySpillover: true, Queue: config.AdmissionQueue{Enabled: true}}}
		cfg.APIKeys = []string{"client-secret"}
		cfg.APIKeyGroups = []config.APIKeyGroup{{APIKey: cfg.APIKeys[0], AllowedPriorities: []int{5}, Name: "team", ConcurrencyLimit: 1}}
		m.SetConfig(cfg)
		registerPreviewAuth(t, m, previewCredential("higher", 5), "")
		bound := registerPreviewAuth(t, m, previewCredential("pinned", 1), "")
		key := "codex::private-session::"
		selector.cache.Set(key, bound.ID)
		rows, _ := m.SessionBindings("")
		if len(rows) != 1 {
			t.Fatal(rows)
		}
		now := time.Now()
		q := RoutingPreviewQuery{Provider: "codex", Binding: rows[0].SessionID}
		view := previewTestView(t, m, q, now)
		if view.BoundIndex != bound.Index || view.BindingState != "bound" || view.First == nil || *view.First != 1 {
			t.Fatalf("binding %+v", view)
		}
		data, _ := json.Marshal(view)
		for _, secret := range []string{key, cfg.APIKeys[0], "redacted-secret-value"} {
			if strings.Contains(string(data), secret) {
				t.Fatal("secret in preview")
			}
		}
		slot, _ := m.admission.Traffic.Acquire("credential", bound.ID, 1)
		view = previewTestView(t, m, q, now)
		if failover && (view.BindingState != "wait_then_spillover" || view.First == nil || *view.First != 5) || !failover && (view.BindingState != "strict_blocked" || view.First != nil) {
			t.Fatalf("binding saturation %+v", view)
		}
		slot.Release()
		after, _ := m.SessionBindings("")
		if len(after) != 1 || rows[0] != after[0] {
			t.Fatal("preview changed binding")
		}
		selector.cache.Invalidate(key)
		if _, err := m.PreviewRouting(context.Background(), q, now); !errors.Is(err, ErrRoutingBinding) {
			t.Fatalf("stale binding: %v", err)
		}
		q = RoutingPreviewQuery{KeyID: admission.KeyID(cfg.APIKeys[0])}
		view = previewTestView(t, m, q, now)
		if view.Priorities[1].Reasons["priority_scope"] != 1 || len(view.Keys) != 1 || view.Keys[0].Name != "team" {
			t.Fatalf("scope %+v", view)
		}
		lease, err := m.admission.AcquireIdentity(context.Background(), q.KeyID, true, 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		view = previewTestView(t, m, q, now)
		if view.KeyBlock != "key_concurrency" || view.First != nil {
			t.Fatalf("key %+v", view)
		}
		lease.Close()
	}
}

func TestRoutingPreviewDraftAndGroupedMembership(t *testing.T) {
	m := NewManager(nil, &FillFirstSelector{Range: 2}, nil)
	cfg := &config.Config{Routing: config.RoutingConfig{Strategy: "fill-first", FillFirstRange: 2, FillFirstPerAuthRPM: 1, PriorityOverrides: []config.RoutingPriorityOverride{{Priority: 7, Strategy: "weighted-round-robin"}}}}
	m.SetConfig(cfg)
	now := time.Now()
	a := registerPreviewAuth(t, m, previewCredential("1", 2), "")
	b := registerPreviewAuth(t, m, previewCredential("2", 2), "")
	registerPreviewAuth(t, m, previewCredential("3", 2), "")
	if !m.fillFirstLimiter().tryAcquireAt(a.ID, 1, now) {
		t.Fatal("fixture")
	}
	view := previewTestView(t, m, RoutingPreviewQuery{}, now)
	tier := view.Priorities[1]
	if tier.Candidates != 1 || tier.Rows[0].Reason != "rpm" || !tier.Rows[1].Candidate {
		t.Fatalf("%+v", tier)
	}
	dest, zero := 7, 0
	q := RoutingPreviewQuery{Draft: []RoutingChange{{Index: b.Index, Revision: tier.Rows[1].Revision, Priority: &dest, Weight: &zero}}}
	view = previewTestView(t, m, q, now)
	if view.Priorities[0].Reasons["weight_zero"] != 1 || view.First == nil || *view.First != 2 {
		t.Fatalf("draft: %+v", view)
	}
	if current, ok := m.GetByID(b.ID); !ok || authPriority(current) != 2 || authWeight(current) != 1 {
		t.Fatal("draft mutated live credential")
	}
	q.Draft[0].Revision = "stale"
	if _, err := m.PreviewRouting(context.Background(), q, now); !errors.Is(err, ErrRoutingChanged) {
		t.Fatal(err)
	}
	q.Draft = append(q.Draft, q.Draft[0])
	if _, err := m.PreviewRouting(context.Background(), q, now); !errors.Is(err, ErrRoutingDraft) {
		t.Fatal(err)
	}
}

func TestRoutingPreviewConcurrentChanges(t *testing.T) {
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	a := registerPreviewAuth(t, m, previewCredential("concurrent", 1), "")
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 40 {
			m.SetConfig(&config.Config{Routing: config.RoutingConfig{PerAuthConcurrency: 1 + i%2}})
			clone := a.Clone()
			clone.Attributes["priority"] = strconv.Itoa(i % 3)
			if _, err := m.Update(WithSkipPersist(context.Background()), clone); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	for range 80 {
		if _, err := m.PreviewRouting(context.Background(), RoutingPreviewQuery{}, time.Now()); err != nil && !errors.Is(err, ErrRoutingChanged) {
			t.Fatal(err)
		}
	}
	wg.Wait()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := m.PreviewRouting(ctx, RoutingPreviewQuery{}, time.Now()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func BenchmarkRoutingPreview(b *testing.B) {
	for _, n := range []int{10000, 100000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			m := NewManager(nil, &RoundRobinSelector{}, nil)
			s := m.scheduler
			provider := s.ensureProviderLocked("codex")
			support := map[string]struct{}{"preview-bench": {}}
			for i := range n {
				a := previewCredential(fmt.Sprintf("%06d", i), i%5)
				a.EnsureIndex()
				m.credentials.indexes.management[a.ID] = a
				m.credentials.indexes.byIndex[a.Index] = map[string]struct{}{a.ID: {}}
				s.authProviders[a.ID] = "codex"
				provider.auths[a.ID] = buildScheduledAuthMetaWithSupportedModels(a, support)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				v, err := m.PreviewRouting(context.Background(), RoutingPreviewQuery{Model: "preview-bench"}, time.Now())
				if err != nil || v.Available != n {
					b.Fatal(v.Available, err)
				}
			}
		})
	}
}

func TestRoutingPreviewCompareUsesCurrentSlotsForBothSides(t *testing.T) {
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	defer m.TrafficController().Close()
	const model = "compare-round-robin"
	m.SetConfig(&config.Config{Routing: config.RoutingConfig{
		PerAuthConcurrency: 8, PerAuthRequestLimit: 60, PerAuthRequestWindowMinutes: 5,
		PriorityOverrides: []config.RoutingPriorityOverride{{
			Priority: 10, SubscriptionOverrides: []config.RoutingSubscriptionOverride{{Providers: []string{"codex"}, PerAuthConcurrency: new(1), PerAuthRequestLimit: new(2)}},
		}},
	}})
	high := registerPreviewAuth(t, m, previewCredential("busy", 10), model)
	registerPreviewAuth(t, m, previewCredential("standby", -1), model)
	now := time.Now()
	q := RoutingPreviewQuery{Model: model, Compare: true, Draft: []RoutingChange{{Index: high.Index, Revision: RoutingRevision(high), Weight: new(5)}}}
	prev := previewTestView(t, m, q, now)
	if prev.First == nil || *prev.First != 10 || prev.Before == nil || prev.Before.First == nil || *prev.Before.First != 10 {
		t.Fatal("expected primary before traffic")
	}
	lease, ok := m.admission.Traffic.Acquire("credential", high.ID, 1)
	if !ok {
		t.Fatal("preview reserved capacity")
	}
	defer lease.Release()
	view := previewTestView(t, m, q, now)
	if view.Before == nil || view.AsOf != view.Before.AsOf {
		t.Fatal("different observations")
	}
	for _, v := range []*RoutingPreview{view, view.Before} {
		if v.First == nil || *v.First != -1 || v.Available != 1 || v.Priorities[0].Active != 1 || v.Priorities[0].LimitOverrides != 1 || v.Priorities[1].LimitOverrides != 0 {
			t.Fatalf("routing changed when only weight changed: %+v", v)
		}
	}
	if view.Priorities[0].Rows[0].Candidate || !view.Priorities[1].Rows[0].Candidate || len(view.Before.Priorities[1].Rows) != 0 {
		t.Fatal("comparisons must not mark or retain baseline credential rows")
	}
	q.Draft[0].Priority = new(12)
	changed := previewTestView(t, m, q, now)
	if changed.Before.First == nil || *changed.Before.First != -1 || changed.First == nil || *changed.First != 12 || changed.Priorities[0].Active != 1 {
		t.Fatal("moving to an available priority must use the same observed active count")
	}
}

func TestRoutingPreviewCompareLeavesUneditedCandidateMarksIndependent(t *testing.T) {
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	defer m.TrafficController().Close()
	a := registerPreviewAuth(t, m, previewCredential("high", 7), "")
	b := registerPreviewAuth(t, m, previewCredential("low", 3), "")
	view := previewTestView(t, m, RoutingPreviewQuery{Compare: true, Draft: []RoutingChange{{Index: b.Index, Revision: RoutingRevision(b), Priority: new(9)}}}, time.Now())
	if *view.Before.First != 7 || *view.First != 9 || view.Priorities[1].Rows[0].Index != a.Index || view.Priorities[1].Rows[0].Candidate {
		t.Fatal("baseline candidate leaked into draft")
	}
}
