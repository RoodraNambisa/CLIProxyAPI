package auth

import (
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestSubscriptionIndexDiagnosticsPrimaryAndOverlap(t *testing.T) {
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	defer m.TrafficController().Close()
	const model = "subscription-diagnostics-test"
	now := time.Date(2026, 11, 12, 12, 0, 10, 0, time.UTC)
	add := func(id string) *Auth {
		return registerPreviewAuth(t, m, previewCredential("diagnostics-"+id, 4), model)
	}
	both, rpm, busy, unlimited := add("both"), add("rpm"), add("busy"), add("unlimited")
	add("eligible")
	m.SetConfig(&config.Config{Routing: config.RoutingConfig{
		PerAuthConcurrency: 1,
		PriorityOverrides: []config.RoutingPriorityOverride{{
			Priority: 4, SubscriptionOverrides: []config.RoutingSubscriptionOverride{
				{Providers: []string{"codex"}, PerAuthRequestLimit: new(1)},
				{Credentials: []string{unlimited.Index}, PerAuthRequestLimit: new(0)},
			},
		}},
	}})
	limiter := m.authRequestLimiter()
	for _, a := range []*Auth{both, rpm} {
		if ok, _ := limiter.tryAcquireAt(a.ID, m.routingAuthRequestLimitPolicyForAuth(a), now); !ok {
			t.Fatal("could not consume request window")
		}
	}
	for _, a := range []*Auth{both, busy, unlimited} {
		slot, ok := m.admission.Traffic.Acquire("credential", a.ID, 1)
		if !ok {
			t.Fatal("could not occupy concurrency slot")
		}
		defer slot.Release()
	}
	policy := m.routingAuthRequestLimitPolicyForAuth(both)
	policy.requestSlot = &core.AuthRequestSlot{}
	if _, ok, block := limiter.reserveAt(both.ID, policy, now); ok || block.limit != 1 || block.concurrency != 0 {
		t.Fatalf("unexpected admission decision: %+v", block)
	}
	check := func(at time.Time, wantRequests, wantBusy, wantBoth, wantEligible int) RoutingPriorityDiagnostics {
		t.Helper()
		post := previewTestView(t, m, RoutingPreviewQuery{Model: model}, at)
		get := m.RoutingDiagnostics("codex", model, at)
		if len(post.Priorities) != 1 || len(get.Priorities) != 1 {
			t.Fatal("expected one priority")
		}
		rows, d := post.Priorities[0], get.Priorities[0]
		if rows.Reasons["rpm"] != wantRequests || rows.Reasons["concurrency"] != wantBusy || rows.Available != wantEligible ||
			d.RequestLimited != wantRequests || d.ConcurrencyLimited != wantBusy || d.RequestAndConcurrencyLimited != wantBoth ||
			d.EligibleNow != wantEligible || d.ReadyBeforeRequestLimit != d.EligibleNow+d.RequestLimited+d.ConcurrencyLimited {
			t.Fatalf("POST reasons %v, GET %+v", rows.Reasons, d)
		}
		return d
	}
	d := check(now, 2, 2, 1, 1)
	c := d.RequestCapacity
	if c.Mode != "mixed" || c.UnlimitedCredentials != 1 || c.LimitedCredentials != 4 ||
		c.ConfiguredSlots == nil || *c.ConfiguredSlots != 4 || c.RemainingSlots == nil || *c.RemainingSlots != 2 ||
		c.ConfiguredRPM == nil || *c.ConfiguredRPM != 4 {
		t.Fatalf("busy credentials missing from window totals: %+v", c)
	}
	_, reset := authRequestWindowAt(now, 1)
	if d.EarliestRequestLimitResetAt == nil || !d.EarliestRequestLimitResetAt.Equal(reset) ||
		c.EarliestConsumedResetAt == nil || !c.EarliestConsumedResetAt.Equal(reset) {
		t.Fatal("consumed window reset time missing")
	}
	after := check(reset, 0, 3, 0, 2)
	if after.EarliestRequestLimitResetAt != nil || after.RequestCapacity.EarliestConsumedResetAt != nil {
		t.Fatal("expired window still counted")
	}
	check(now, 2, 2, 1, 1)
}

func TestSubscriptionIndexDiagnosticsFillFirstFallback(t *testing.T) {
	m := NewManager(nil, &FillFirstSelector{}, nil)
	defer m.TrafficController().Close()
	const model = "subscription-diagnostics-fill-test"
	now := time.Date(2026, 11, 12, 12, 0, 10, 0, time.UTC)
	a := registerPreviewAuth(t, m, previewCredential("diagnostics-fill", 1), model)
	routing := config.RoutingConfig{
		PerAuthRequestLimit: 10, PerAuthConcurrency: 1, FillFirstPerAuthRPM: 1,
		PriorityOverrides: []config.RoutingPriorityOverride{{
			Priority: 1, SubscriptionOverrides: []config.RoutingSubscriptionOverride{
				{Credentials: []string{a.ID}, PerAuthRequestLimit: new(0)},
			},
		}},
	}
	m.SetConfig(&config.Config{Routing: routing})
	slot, ok := m.admission.Traffic.Acquire("credential", a.ID, 1)
	if !ok {
		t.Fatal("could not occupy concurrency slot")
	}
	defer slot.Release()
	if !m.fillFirstLimiter().tryAcquireAt(a.ID, 1, now) {
		t.Fatal("could not consume fill-first minute")
	}
	summary, policy := m.authRequestLimits(a)
	if summary.Source != "fill_first" || summary.Limit != 1 || summary.Rule != 0 || policy.limit != 0 {
		t.Fatalf("legacy fallback changed the reservation policy: %+v, %+v", summary, policy)
	}
	check := func(at time.Time, rpm, concurrency, slots int) {
		t.Helper()
		view := previewTestView(t, m, RoutingPreviewQuery{Model: model}, at)
		get := m.RoutingDiagnostics("codex", model, at)
		if len(view.Priorities) != 1 || len(get.Priorities) != 1 {
			t.Fatal("expected one priority")
		}
		d := get.Priorities[0]
		if d.RequestLimited != rpm || d.RequestAndConcurrencyLimited != rpm || d.ConcurrencyLimited != concurrency ||
			d.RequestCapacity.ConfiguredSlots == nil || *d.RequestCapacity.ConfiguredSlots != int64(slots) ||
			view.Priorities[0].Reasons["rpm"] != rpm || view.Priorities[0].Reasons["concurrency"] != concurrency {
			t.Fatalf("unexpected fill-first diagnostics: %+v, POST %v", d, view.Priorities[0].Reasons)
		}
	}
	check(now, 1, 0, 1)
	check(now.Add(time.Minute), 0, 1, 1)
	check(now, 1, 0, 1)
	routing.PriorityOverrides = nil
	m.SetConfig(&config.Config{Routing: routing})
	check(now, 0, 1, 10)
}
