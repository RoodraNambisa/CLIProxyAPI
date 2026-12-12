package auth

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestWeightedAffinityCompensation(t *testing.T) {
	for _, across := range []bool{false, true} {
		for _, pin := range []bool{false, true} {
			t.Run(fmt.Sprint(across, pin), func(t *testing.T) {
				weighted := &WeightedRoundRobinSelector{}
				s := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: weighted, AcrossPriorities: across})
				t.Cleanup(s.Stop)
				m := NewManager(nil, s, nil)
				m.RegisterExecutor(schedulerTestExecutor{})
				m.SetConfig(&config.Config{Routing: config.RoutingConfig{Strategy: "weighted-round-robin", SessionAffinity: true}})
				for _, a := range []*Auth{weightedTestAuth("a", 1), weightedTestAuth("b", 3), weightedTestAuth("zero", 0)} {
					a.Provider = "test"
					if _, err := m.Register(t.Context(), a); err != nil {
						t.Fatal(err)
					}
				}
				hot := core.Options{Headers: http.Header{"Session-Id": {"hot"}}}
				s.BindSession(t.Context(), "test", "", hot, "a")
				if pin {
					hot.Metadata = map[string]any{core.PinnedAuthMetadataKey: "a"}
				}
				pick := func(opts core.Options, commit bool) string {
					opts.AuthRequestSlot = &core.AuthRequestSlot{}
					a, _, _, err := m.pickNextMixed(t.Context(), []string{"test"}, "", opts, nil)
					if err != nil {
						t.Fatal(err)
					}
					if commit {
						opts.AuthRequestSlot.Commit()
					}
					opts.AuthRequestSlot.AbandonReservation()
					return a.ID
				}
				if pick(hot, false) != "a" {
					t.Fatal("pending sticky failed")
				}
				counts := map[string]int{}
				for i := range 40 {
					opts := core.Options{}
					if i < 7 {
						opts = hot
					}
					id := pick(opts, true)
					if i < 7 && id != "a" {
						t.Fatal("sticky moved")
					}
					counts[id]++
				}
				if counts["a"] != 10 || counts["b"] != 30 {
					t.Fatalf("counts %v", counts)
				}
				if s.cachedAuthID("test", "", hot) != "a" {
					t.Fatal("compensation changed the binding")
				}
			})
		}
	}
}

func TestWeightedAffinityPoolIsolationAndRollback(t *testing.T) {
	s := &WeightedRoundRobinSelector{}
	pool := []*Auth{weightedTestAuth("a", 1), weightedTestAuth("b", 1), weightedTestAuth("c", 1)}
	pick := func(n int, bound *Auth) (string, *weightedDebit) {
		selected, d, err := s.chooseAffinity(t.Context(), "test", "model(high)", core.Options{}, pool[:n], bound)
		if err != nil {
			t.Fatal(err)
		}
		return selected.ID, d
	}
	_, pending := pick(3, pool[0])
	_, other := pick(3, pool[1])
	pending.refund()
	if id, _ := pick(2, nil); id != "a" {
		t.Fatal("subset shared other credits")
	}
	if id, _ := pick(3, nil); id != "a" {
		t.Fatal("out-of-order refund lost")
	}
	other.refund()
	for range 1000 {
		pick(3, pool[0])
	}
	p := s.affinityPool("test", "model", core.Options{}, pool)
	for _, v := range p.credits {
		if v > 32*p.total || v < -32*p.total {
			t.Fatal("unbounded debt")
		}
	}
	for range 150 {
		if id, _ := pick(3, nil); id == "a" {
			return
		}
	}
	t.Fatal("starvation")
}

func TestWeightedAffinityDirectSelector(t *testing.T) {
	s := NewSessionAffinitySelector(&WeightedRoundRobinSelector{})
	t.Cleanup(s.Stop)
	pool := []*Auth{weightedTestAuth("a", 1), weightedTestAuth("b", 1)}
	opts := core.Options{Headers: http.Header{"Session-Id": {"hot"}}}
	s.BindSession(t.Context(), "test", "model", opts, "a")
	for range 4 {
		if a, err := s.Pick(t.Context(), "test", "model", opts, pool); err != nil || a.ID != "a" {
			t.Fatal(a, err)
		}
	}
	for range 4 {
		if a, err := s.Pick(t.Context(), "test", "model", core.Options{}, pool); err != nil || a.ID != "b" {
			t.Fatal(a, err)
		}
	}
	pool[0].Unavailable = true
	pool[0].NextRetryAfter = time.Now().Add(time.Hour)
	pool[0].CooldownScope = cooldownScopeAuth
	if a, err := s.Pick(t.Context(), "test", "model", opts, pool); err != nil || a.ID != "b" {
		t.Fatal(a, err)
	}
}
