package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestUsageBillingPolicyPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("# fixture\nport: 8317\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if long, fast := cfg.UsageBilling.Resolve("c", 5, true); !long || fast {
		t.Fatalf("unexpected defaults %t %t", long, fast)
	}
	save := func() {
		t.Helper()
		if err := SaveConfigPreserveComments(path, cfg); err != nil {
			t.Fatal(err)
		}
		after, err := LoadConfig(path)
		if err != nil {
			t.Fatal(err)
		}
		cfg = after
	}
	off, on := false, true
	cfg.UsageBilling.LongContext = &off
	save()
	if long, _ := cfg.UsageBilling.Resolve("c", 5, true); long {
		t.Fatal("first all-false override disappeared")
	}
	cfg.UsageBilling.Priorities = map[string]UsageBillingRule{"-5": {LongContext: &on, Accelerated: &on}, "0": {Accelerated: &on}}
	cfg.UsageBilling.Credentials = map[string]UsageBillingRule{"abc": {LongContext: &off}, "other": {Accelerated: &off}}
	save()
	check := func(id string, p int, known, wantL, wantA bool) {
		t.Helper()
		if long, fast := cfg.UsageBilling.Resolve(id, p, known); long != wantL || fast != wantA {
			t.Errorf("%s p%d got %v %v, want %v %v", id, p, long, fast, wantL, wantA)
		}
	}
	check("abc", -5, true, false, true)
	check("other", -5, true, true, false)
	check("missing", 0, false, false, false)
	check("missing", 0, true, false, true)
	cfg.UsageBilling.Priorities["-5"] = UsageBillingRule{Accelerated: &on}
	delete(cfg.UsageBilling.Priorities, "0")
	delete(cfg.UsageBilling.Credentials, "abc")
	save()
	check("abc", -5, true, false, true)
	check("other", 0, true, false, false)
	if len(cfg.UsageBilling.Priorities) != 1 || len(cfg.UsageBilling.Credentials) != 1 {
		t.Fatalf("stale rules %#v", cfg.UsageBilling)
	}
	cfg.UsageBilling = UsageBillingConfig{}
	save()
	check("other", -5, true, true, false)
	raw, _ := os.ReadFile(path)
	if strings.Contains(string(raw), "credentials:") || strings.Contains(string(raw), "priorities:") || !strings.Contains(string(raw), "# fixture") {
		t.Fatalf("stale YAML %s", raw)
	}
}

func TestUsageBillingCatalog(t *testing.T) {
	fast, ultra := DefaultUsageAcceleratedPrices()
	if len(fast) != 20 || len(ultra) != 4 {
		t.Fatalf("catalog got %d/%d", len(fast), len(ultra))
	}
	if p := fast["gpt-6.3-astra"]; p.InputPerMillion != 16 || p.OutputPerMillion != 80 || p.CachedInputPerMillion != .8 || p.LongContext == nil || p.LongContext.InputPerMillion != 32 || p.LongContext.OutputPerMillion != 120 || p.LongContext.CachedInputPerMillion != 1.6 {
		t.Fatalf("Fast %+v", p)
	}
	if p := ultra["gpt-6.2-astra"]; p.InputPerMillion != 48 || p.OutputPerMillion != 240 || p.LongContext == nil || p.LongContext.InputPerMillion != 96 || p.LongContext.OutputPerMillion != 360 || p.CachedInputPerMillion != 2.4 || p.LongContext.CachedInputPerMillion != 4.8 {
		t.Fatalf("Ultrafast %+v", p)
	}
	if _, ok := ultra["gpt-6.3-astra"]; ok {
		t.Fatal("inferred an unpublished tier")
	}
	if fast["gpt-5.5"].InputPerMillion != 12.5 || fast["gpt-5.5"].LongContext != nil {
		t.Fatal("gpt-5.5 uses a distinct short-only Fast rate")
	}
	for _, catalog := range []map[string]UsageAcceleratedPrice{fast, ultra} {
		for id, price := range catalog {
			if price.InputPerMillion <= 0 || price.OutputPerMillion <= 0 || price.CachedInputPerMillion <= 0 {
				t.Errorf("%s missing base price", id)
			}
			if p := price.LongContext; p != nil && (p.MinInputTokens != UsageLongContextMinInput(id) || p.InputPerMillion <= price.InputPerMillion) {
				t.Errorf("%s invalid long tier", id)
			}
		}
	}
}
