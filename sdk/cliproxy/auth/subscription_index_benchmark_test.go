package auth

import (
	"fmt"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// Keep each rule within the configured credential-list limit.
func benchmarkSubscriptionRouting(b *testing.B, count, concurrency int, withPlan bool) config.RoutingConfig {
	b.Helper()
	if count == 0 {
		return config.RoutingConfig{}
	}
	var rules []config.RoutingSubscriptionOverride
	if withPlan {
		rules = append(rules, config.RoutingSubscriptionOverride{
			Providers: []string{"codex"}, PlanTypes: []string{"pro"}, PerAuthRequestLimit: new(10),
		})
	}
	for start := 0; start < count; start += 1000 {
		keys := make([]string, min(1000, count-start))
		for i := range keys {
			keys[i] = fmt.Sprintf("target-%05d", start+i)
		}
		rules = append(rules, config.RoutingSubscriptionOverride{Credentials: keys, PerAuthConcurrency: &concurrency})
	}
	priorities, err := config.NormalizeRoutingPriorityOverrides([]config.RoutingPriorityOverride{{Priority: 4, SubscriptionOverrides: rules}})
	if err != nil {
		b.Fatal(err)
	}
	return config.RoutingConfig{PriorityOverrides: priorities}
}

// Measure the policy resolver used by both pickSingle and pickMixed. Each
// iteration examines ten thousand credentials under one scheduler read lock.
func BenchmarkSubscriptionPolicy(b *testing.B) {
	for _, tc := range []struct {
		name       string
		targets    int
		hits, plan bool
	}{
		{"baseline", 0, false, false},
		{"miss_1k", 1000, false, false},
		{"miss_10k", 10000, false, false},
		{"hit_10k", 10000, true, false},
		{"hit_10k_plan", 10000, true, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			s := newAuthScheduler(defaultModelRegistry(), &RoundRobinSelector{})
			s.setRoutingConfig(benchmarkSubscriptionRouting(b, tc.targets, 3, tc.plan))
			auths := make([]Auth, 10000)
			for i := range auths {
				a := &auths[i]
				a.ID = fmt.Sprintf("row-%05d", i)
				a.Index = fmt.Sprintf("short-%05d", i)
				a.FileName = a.ID + ".json"
				a.Provider = "codex"
				a.Attributes = map[string]string{"priority": "4"}
				if tc.hits {
					a.FileName = fmt.Sprintf("target-%05d", i)
				}
				if tc.plan {
					a.Attributes["plan_type"] = "pro"
				}
			}
			want := 0
			if tc.hits {
				want += 3
			}
			if tc.plan {
				want += 10
			}
			b.ReportAllocs()
			for b.Loop() {
				total := 0
				s.mu.RLock()
				for i := range auths {
					p := s.requestLimitPolicyForAuthLocked(&auths[i])
					total += p.limit + p.concurrency
				}
				s.mu.RUnlock()
				if total != len(auths)*want {
					b.Fatalf("unexpected effective limits: %d", total)
				}
			}
		})
	}
}

func BenchmarkSubscriptionPublish(b *testing.B) {
	first := benchmarkSubscriptionRouting(b, 10000, 1, false)
	for _, change := range []string{"unchanged", "limits", "targets"} {
		b.Run(change, func(b *testing.B) {
			s := newAuthScheduler(defaultModelRegistry(), &RoundRobinSelector{})
			s.setRoutingConfig(first)
			current, next := first, benchmarkSubscriptionRouting(b, 10000, 1, false)
			rules := next.PriorityOverrides[0].SubscriptionOverrides
			switch change {
			case "limits":
				rules[0].PerAuthConcurrency = new(2)
			case "targets":
				rules[0].Credentials[0] = "other"
			}
			b.ReportAllocs()
			for b.Loop() {
				s.setRoutingConfig(next)
				current, next = next, current
			}
		})
	}
}
