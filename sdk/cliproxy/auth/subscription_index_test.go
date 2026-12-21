package auth

import (
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestSubscriptionIndexOriginalOrderAndSources(t *testing.T) {
	a := &Auth{
		ID: "auth", Index: "short", FileName: "Name.json", Provider: " CoDeX ",
		Attributes: map[string]string{"priority": "4"}, Metadata: map[string]any{"accountType": "ChatGPTProPlan"},
	}
	// Different identifiers can all select the same auth even in validated
	// configurations. The first matching rule wins the whole layer.
	overrides, err := config.NormalizeRoutingPriorityOverrides([]config.RoutingPriorityOverride{{
		Priority: 4, PerAuthConcurrency: new(9), PerAuthRequestLimit: new(100),
		SubscriptionOverrides: []config.RoutingSubscriptionOverride{
			{Credentials: []string{a.FileName}, Providers: []string{"claude"}, PerAuthRequestLimit: new(1)},
			{Credentials: []string{a.FileName}, Providers: []string{"codex"}, PlanTypes: []string{"free"}, PerAuthRequestLimit: new(2)},
			{Credentials: []string{a.FileName}, Providers: []string{"codex"}, PlanTypes: []string{"pro"}, PerAuthConcurrency: new(0)},
			{Credentials: []string{a.Index}, PerAuthRequestWindowMinutes: new(5)},
			{Credentials: []string{a.ID}, PerAuthRequestLimit: new(4)},
			{Providers: []string{"codex"}, PlanTypes: []string{"pro"}, PerAuthRequestLimit: new(12), PerAuthRequestWindowMinutes: new(7), PerAuthConcurrency: new(3)},
			{PlanTypes: []string{"team"}, PerAuthConcurrency: new(8)},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	m := &Manager{scheduler: newAuthScheduler(defaultModelRegistry(), &RoundRobinSelector{})}
	m.scheduler.setRoutingConfig(config.RoutingConfig{PriorityOverrides: overrides})
	check := func(want RequestLimitSummary) {
		t.Helper()
		summary, p := m.authRequestLimits(a)
		if summary != want || p.limit != want.Limit || p.windowMinutes != want.WindowMinutes || p.concurrency != want.ConcurrencyLimit ||
			p.priority != want.Priority || p != m.routingAuthRequestLimitPolicyForAuth(a) {
			t.Fatalf("summary %+v, policy %+v, want %+v", summary, p, want)
		}
	}
	check(RequestLimitSummary{Priority: 4, Limit: 12, WindowMinutes: 7, Source: "subscription", Rule: 6, ConcurrencySource: "credential", ConcurrencyRule: 3})
	a.FileName = "name.json"
	check(RequestLimitSummary{Priority: 4, Limit: 12, WindowMinutes: 5, Source: "credential", Rule: 4, ConcurrencyLimit: 3, ConcurrencySource: "subscription", ConcurrencyRule: 6})
	a.Index = " short "
	check(RequestLimitSummary{Priority: 4, Limit: 4, WindowMinutes: 7, Source: "credential", Rule: 5, ConcurrencyLimit: 3, ConcurrencySource: "subscription", ConcurrencyRule: 6})
	a.Attributes["plan_type"] = "Self Serve Business"
	check(RequestLimitSummary{Priority: 4, Limit: 4, WindowMinutes: 1, Source: "credential", Rule: 5, ConcurrencyLimit: 8, ConcurrencySource: "subscription", ConcurrencyRule: 7})
	a.Attributes["priority"] = "0"
	check(RequestLimitSummary{Priority: 0, WindowMinutes: 1, Source: "global", ConcurrencySource: "global"})
}

func TestSubscriptionIndexMatchesRawRules(t *testing.T) {
	// Raw SDK configurations may contain duplicates, empty scopes and
	// overlapping provider-only and plan-specific rules in either order.
	rng := rand.New(rand.NewPCG(19, 73))
	ids := []string{"", " ", "a", " a ", "A", "x", "file", "file.json", "File.json", "shared"}
	providers := []string{"", "Codex", " codex ", "custom", "CLAUDE"}
	plans := []string{"", "pro", "free", "ChatGPTProPlan", "ChatGPT-Free Plan", "business", "team", "self_serve_business", "CUSTOM-Plan"}
	choose := func(values []string) string { return values[rng.IntN(len(values))] }
	scope := func(values []string) []string {
		var result []string
		for range max(0, rng.IntN(5)-1) {
			result = append(result, choose(values))
		}
		return result
	}
	for range 64 {
		rules := make([]config.RoutingSubscriptionOverride, 16)
		for i := range rules {
			rules[i] = config.RoutingSubscriptionOverride{
				Credentials: scope(ids), Providers: scope(providers), PlanTypes: scope(plans),
				PerAuthRequestLimit: new(i), PerAuthRequestWindowMinutes: new(i - 1), PerAuthConcurrency: new(i + 1),
			}
		}
		var previous *subscriptionIndex
		index := previous.withRules(rules)
		if got := index.match(nil); got != [2]int{-1, -1} {
			t.Fatal("nil credential matched")
		}
		for range 32 {
			a := &Auth{
				ID: choose(ids), Index: choose(ids), FileName: choose(ids), Provider: choose(providers),
				Attributes: map[string]string{"plan_type": choose(plans)},
				Metadata:   map[string]any{"planType": choose(plans)},
			}
			got, want := index.match(a), routingSubscriptionMatchIndexes(rules, a)
			if got != want {
				t.Fatalf("indexed positions %v, raw positions %v for ID %q, index %q, file %q, provider %q, plan %q", got, want, a.ID, a.Index, a.FileName, a.Provider, routingAuthPlanType(a))
			}
		}
	}
}

func TestSubscriptionIndexReusesRulesAndRestoresWindow(t *testing.T) {
	s := newAuthScheduler(defaultModelRegistry(), &RoundRobinSelector{})
	a := &Auth{ID: "sample", Provider: "codex", Attributes: map[string]string{"plan_type": "team"}}
	makeRouting := func() config.RoutingConfig {
		return config.RoutingConfig{PriorityOverrides: []config.RoutingPriorityOverride{
			{Priority: 0, SubscriptionOverrides: []config.RoutingSubscriptionOverride{{
				Credentials: []string{"sample"}, Providers: []string{"codex"}, PlanTypes: []string{"team"},
				PerAuthRequestLimit: new(1), PerAuthRequestWindowMinutes: new(2), PerAuthConcurrency: new(4),
			}}},
			{Priority: 1, SubscriptionOverrides: []config.RoutingSubscriptionOverride{{Providers: []string{"other"}, PerAuthConcurrency: new(8)}}},
		}}
	}
	initial := makeRouting()
	s.setRoutingConfig(initial)
	first, other := s.prioritySubscriptionRules[0], s.prioritySubscriptionRules[1]
	p := s.requestLimitPolicyForAuth(a)
	if p.limit != 1 || p.windowMinutes != 2 || p.concurrency != 4 {
		t.Fatalf("initial policy = %+v", p)
	}
	now := time.Unix(1800000001, 0)
	r, ok, _ := s.requestLimiter.reserveAt(a.ID, p, now)
	if !ok {
		t.Fatal("initial reservation rejected")
	}
	// Mutating the caller's slices and pointed-to limits after publication
	// must not affect either lookup or subsequent equality comparisons.
	rule := &initial.PriorityOverrides[0].SubscriptionOverrides[0]
	rule.Credentials[0], rule.Providers[0], rule.PlanTypes[0] = "new", "other", "free"
	*rule.PerAuthRequestLimit, *rule.PerAuthRequestWindowMinutes, *rule.PerAuthConcurrency = 9, 6, 0
	if got := s.requestLimitPolicyForAuth(a); got != p {
		t.Fatalf("published rule aliases input: %+v", got)
	}
	s.setRoutingConfig(makeRouting())
	if s.prioritySubscriptionRules[0] != first || s.requestLimitPolicyForAuth(a) != p {
		t.Fatal("equal publication replaced the index or changed generation")
	}
	s.setRoutingConfig(initial)
	updated := s.requestLimitPolicyForAuth(a)
	if updated.limit != 0 || updated.generation == p.generation || s.prioritySubscriptionRules[1] != other {
		t.Fatalf("changed rule leaked or another priority was recompiled: %+v", updated)
	}
	if _, ok, block := s.requestLimiter.reserveAt(a.ID, p, now); ok || !block.stalePolicy {
		t.Fatal("old generation accepted a reservation")
	}
	s.setRoutingConfig(makeRouting())
	restored := s.requestLimitPolicyForAuth(a)
	if restored.generation == updated.generation || restored.generation == p.generation || restored.limit != 1 {
		t.Fatalf("restore did not publish a fresh policy: %+v", restored)
	}
	if ok, _ := s.requestLimiter.tryAcquireAt(a.ID, restored, now); ok {
		t.Fatal("restore lost the outstanding reservation")
	}
	if !r.Release() {
		t.Fatal("old reservation could not be released")
	}
	if ok, _ := s.requestLimiter.tryAcquireAt(a.ID, restored, now); !ok {
		t.Fatal("released capacity did not recover")
	}
	s.setRoutingConfig(config.RoutingConfig{})
	if len(s.prioritySubscriptionRules) != 0 || s.requestLimitPolicyForAuth(a).limit != 0 {
		t.Fatal("removed priority retained a compiled rule")
	}
}

func TestSubscriptionIndexConcurrentPublishAndRead(t *testing.T) {
	s := newAuthScheduler(defaultModelRegistry(), &RoundRobinSelector{})
	m := &Manager{scheduler: s}
	a := &Auth{ID: "sample", Index: "other", Provider: "codex"}
	left := config.RoutingConfig{PerAuthRequestWindowMinutes: 2, PriorityOverrides: []config.RoutingPriorityOverride{{
		SubscriptionOverrides: []config.RoutingSubscriptionOverride{
			{Providers: []string{"codex"}, PerAuthRequestLimit: new(3)},
			{Credentials: []string{"sample"}, PerAuthConcurrency: new(4)},
		},
	}}}
	right := config.RoutingConfig{PerAuthRequestWindowMinutes: 5, PriorityOverrides: []config.RoutingPriorityOverride{{
		SubscriptionOverrides: []config.RoutingSubscriptionOverride{
			{Credentials: []string{"other"}, PerAuthRequestLimit: new(6)},
			{Providers: []string{"codex"}, PerAuthConcurrency: new(7)},
		},
	}}}
	s.setRoutingConfig(left)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 2 {
		wg.Go(func() {
			<-start
			for j := range 300 {
				if (i+j)%2 == 0 {
					s.setRoutingConfig(left)
				} else {
					s.setRoutingConfig(right)
				}
			}
		})
	}
	for range 4 {
		wg.Go(func() {
			<-start
			for range 1000 {
				summary, p := m.authRequestLimits(a)
				isLeft := p.limit == 3 && p.concurrency == 4 && p.windowMinutes == 2 && summary.Source == "subscription" && summary.ConcurrencySource == "credential"
				isRight := p.limit == 6 && p.concurrency == 7 && p.windowMinutes == 5 && summary.Source == "credential" && summary.ConcurrencySource == "subscription"
				if (!isLeft && !isRight) || p.generation == 0 || summary.Rule != 1 || summary.ConcurrencyRule != 2 ||
					summary.Limit != p.limit || summary.ConcurrencyLimit != p.concurrency || summary.WindowMinutes != p.windowMinutes {
					t.Errorf("mixed snapshot: %+v, %+v", summary, p)
					return
				}
			}
		})
	}
	close(start)
	wg.Wait()
}

func TestSubscriptionIndexAllocationAndScopeSharing(t *testing.T) {
	rules := []config.RoutingSubscriptionOverride{{
		Credentials: []string{"first", "second", "third"}, Providers: []string{"codex", "other"},
		PlanTypes: []string{"pro", "team", "custom-plan"}, PerAuthConcurrency: new(2),
	}}
	s := newAuthScheduler(defaultModelRegistry(), &RoundRobinSelector{})
	s.setRoutingPriorityOverrides([]config.RoutingPriorityOverride{{SubscriptionOverrides: rules}})
	keys := s.prioritySubscriptionRules[0].byCredential
	if len(keys) != 3 || keys["first"] != keys["second"] || keys["first"] != keys["third"] {
		t.Fatal("distinct targets in one scope should share a candidate")
	}
	a := &Auth{ID: "missing", Index: "short", Provider: "codex", Attributes: map[string]string{"plan_type": "ChatGPTProPlan"}}
	for _, plan := range []string{"ChatGPTProPlan", "custom-plan"} {
		a.Attributes["plan_type"] = plan
		for _, file := range []string{"third", "missing.json"} {
			a.FileName = file
			var policy authRequestLimitPolicy
			allocs := testing.AllocsPerRun(100, func() { policy = s.requestLimitPolicyForAuth(a) })
			if allocs != 0 || (policy.concurrency == 2) != (file == "third") {
				t.Fatalf("file %q: allocations %.1f, policy %+v", file, allocs, policy)
			}
		}
	}
	a.FileName = "third"
	a.Attributes["plan_type"] = "unconfigured"
	if p := s.requestLimitPolicyForAuth(a); p.concurrency != 0 || len(s.prioritySubscriptionRules[0].customPlans) != 1 {
		t.Fatal("an unknown runtime plan matched or grew the published index")
	}
}

func TestSubscriptionIndexLimitOnlyPublication(t *testing.T) {
	s := newAuthScheduler(defaultModelRegistry(), &RoundRobinSelector{})
	a := &Auth{ID: "a", Provider: "codex"}
	rules := []config.RoutingSubscriptionOverride{
		{Credentials: []string{"a", "b"}, PerAuthConcurrency: new(3)},
		{Providers: []string{"codex"}, PerAuthRequestLimit: new(9)},
	}
	routing := config.RoutingConfig{PerAuthConcurrency: 5, PriorityOverrides: []config.RoutingPriorityOverride{{
		SubscriptionOverrides: rules,
	}}}
	s.setRoutingConfig(routing)
	old := s.prioritySubscriptionRules[0]
	p := s.requestLimitPolicyForAuth(a)
	rules[0].PerAuthConcurrency = nil
	rules[0].PerAuthRequestLimit = new(0)
	rules[0].PerAuthRequestWindowMinutes = new(4)
	s.setRoutingConfig(routing)
	current := s.prioritySubscriptionRules[0]
	updated := s.requestLimitPolicyForAuth(a)
	if current == old || current.byCredential["a"] != old.byCredential["a"] || p.generation == updated.generation ||
		updated.concurrency != 5 || updated.windowMinutes != 4 || updated.limit != 0 {
		t.Fatalf("limit-only publication did not share targets or replace policy: %+v", updated)
	}
	if old.rules[0].PerAuthRequestLimit != nil || *old.rules[0].PerAuthConcurrency != 3 || old.rules[0].PerAuthRequestWindowMinutes != nil {
		t.Fatal("old policy mutated during limit-only publication")
	}
	*rules[0].PerAuthRequestLimit = 7
	*rules[0].PerAuthRequestWindowMinutes = 2
	rules[0].Credentials[0] = "other"
	if got := s.requestLimitPolicyForAuth(a); got != updated {
		t.Fatalf("limit-only publication aliases caller: %+v", got)
	}
	s.setRoutingConfig(routing)
	if got := s.requestLimitPolicyForAuth(a); got.limit != 9 || got.generation == updated.generation {
		t.Fatalf("retargeting did not restore inherited policy: %+v", got)
	}
}

func TestSubscriptionIndexGenericScopeIntersectionAndOrder(t *testing.T) {
	rules := []config.RoutingSubscriptionOverride{
		{Providers: []string{"codex", "other"}, PlanTypes: []string{"free", "team"}, PerAuthRequestLimit: new(1)},
		{Providers: []string{"third"}, PlanTypes: []string{"pro"}, PerAuthRequestLimit: new(2)},
		{Providers: []string{"fourth", "codex"}, PlanTypes: []string{"plus"}, PerAuthRequestLimit: new(3)},
	}
	s := newAuthScheduler(defaultModelRegistry(), &RoundRobinSelector{})
	m := &Manager{scheduler: s}
	publish := func() {
		s.setRoutingPriorityOverrides([]config.RoutingPriorityOverride{{SubscriptionOverrides: rules}})
	}
	check := func(provider, plan string, limit, position int) {
		t.Helper()
		got := m.AuthRequestLimitSummary(&Auth{Provider: provider, Metadata: map[string]any{"chatgpt_plan_type": plan}})
		if got.Limit != limit || got.Rule != position {
			t.Fatalf("provider %q plan %q: got %+v, want limit %d from rule %d", provider, plan, got, limit, position)
		}
	}
	publish()
	check("codex", "pro", 0, 0)
	check("third", "team", 0, 0)
	check("codex", "CHATGPTPLUSPLAN", 3, 3)
	check("other", "Self_serve_business_usage_based", 1, 1)
	check("third", "Pro", 2, 2)
	// Direct SDK callers may supply overlapping scopes. A wildcard is
	// ordered by its original position just like a paired rule.
	rules = append(rules,
		config.RoutingSubscriptionOverride{Providers: []string{"codex"}, PerAuthRequestLimit: new(4)},
		config.RoutingSubscriptionOverride{PlanTypes: []string{"plus", "pro"}, PerAuthRequestLimit: new(5)},
	)
	publish()
	check("codex", "plus", 3, 3)
	check("codex", "pro", 4, 4)
	check("other", "pro", 5, 5)
	rules[0], rules[4] = rules[4], rules[0]
	publish()
	check("codex", "plus", 5, 1)
	check("codex", "team", 4, 4)
	check("other", "team", 1, 5)
}
