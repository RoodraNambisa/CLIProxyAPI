package config

import "testing"

func TestRebindConfig(t *testing.T) {
	for _, mode := range []string{"", "any", " QuOtA ", "never"} {
		if _, err := NormalizeRoutingConfig(RoutingConfig{SessionAffinityRebindOn: mode}); err != nil {
			t.Fatal(err)
		}
	}
	for _, r := range []RoutingConfig{{SessionAffinityRebindOn: "sometimes"}, {SessionAffinityRebindOnModels: []string{" "}}} {
		if _, err := NormalizeRoutingConfig(r); err == nil {
			t.Fatal("accepted invalid policy")
		}
	}
}
