package helps

import (
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/tidwall/gjson"
)

func TestServiceTierPolicyOriginalSelection(t *testing.T) {
	cfg := &config.Config{}
	body := []byte(`{"input":[{"service_tier":"nested"}],"service_tier":"priority","service\u005ftier":"priority","other":42}`)
	rule := &config.CodexServiceTierRule{Tiers: []string{"flex"}}
	for _, tt := range []struct {
		policy, raw, want string
		allowlist         bool
	}{
		{"inherit", "{}", "priority", false}, {"force-standard", "{}", "default", false}, {"force-fast", `{"service_tier":"flex"}`, "priority", true},
		{"allow-client", "{}", "", false}, {"allow-client", `{"service_tier":"fast"}`, "priority", false}, {"allow-client", `{"service_tier":"priority"}`, "", true},
		{"default-fast", "{}", "priority", true}, {"default-fast", `{"service_tier":null}`, "", false},
		{"default-fast", `{"service_tier":"auto"}`, "auto", false}, {"default-fast", `{"service_tier":"ultrafast"}`, "ultrafast", false},
		{"default-fast", `{"service_tier":"default"}`, "default", true}, {"default-fast", `{"service_tier":"flex"}`, "flex", true},
		{"default-fast", `{"service_tier":"unknown"}`, "", false}, {"default-fast", `{"service_tier":false}`, "", false},
		{"default-fast", `{"service_tier":"priority"}`, "", true}, {"default-fast", `{"service_tier":"default","service\u005ftier":"priority"}`, "", false},
	} {
		cfg.Routing.ServiceTierPolicy = tt.policy
		var allow *config.CodexServiceTierRule
		if tt.allowlist {
			allow = rule
		}
		r := &UsageReporter{}
		out := ApplyServiceTierPolicy(t.Context(), cfg, nil, "m", []byte(tt.raw), nil, body, allow, r)
		if tt.policy == "inherit" {
			if &out[0] != &body[0] || r.serviceTierSource != "" {
				t.Error("inherited policy changed payload")
			}
			continue
		}
		if gjson.GetBytes(out, "service_tier").String() != tt.want || gjson.GetBytes(out, "input.0.service_tier").String() != "nested" || strings.Contains(string(out), `\u005f`) || gjson.GetBytes(out, "other").Int() != 42 || r.serviceTierSource != "global" {
			t.Errorf("%+v: %s", tt, out)
		}
	}
}
