package management

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

func TestUsageBillingEditsIndependentAndConflict(t *testing.T) {
	h := &Handler{settings: configurationStore{draft: &config.Config{UsagePricing: config.UsagePricingConfig{Models: map[string]config.UsageModelPrice{"free": {}}}}, path: writeTestConfigFile(t)}}
	c, w := newUsagePricingRequest("GET", "")
	h.Settings().GetUsagePrices(c)
	get := gjson.ParseBytes(w.Body.Bytes())
	rev := get.Get("billing_revision").String()
	if rev == "" || !get.Get("billing.long-context").Bool() || get.Get("billing.accelerated").Bool() || !get.Get("billing.accelerated").Exists() {
		t.Fatalf("billing defaults %v", get.Get("billing"))
	}
	save := func(revision, body string, status int) gjson.Result {
		t.Helper()
		c, w := newUsagePricingRequest(http.MethodPut, fmt.Sprintf(`{"billing_revision":%q,"billing":%s}`, revision, body))
		c.Request.URL.Path = "/v0/management/usage/billing"
		h.Settings().PutUsageBilling(c)
		if w.Code != status {
			t.Fatalf("got %d want %d %s", w.Code, status, w.Body.String())
		}
		return gjson.ParseBytes(w.Body.Bytes())
	}
	for _, bad := range []string{`{}`, `{"long-context":false,"accelerated":null}`, `{"long-context":false,"accelerated":true,"extra":false}`, `{"long-context":false,"accelerated":true,"priorities":{"-01":{"accelerated":true}}}`, `{"long-context":false,"accelerated":true,"credentials":{"sk-private":{"accelerated":true}}}`} {
		save(rev, bad, 400)
	}
	data := save(rev, `{"long-context":false,"accelerated":true,"priorities":{"5":{"accelerated":false}}}`, 200)
	if data.Get("billing_revision").String() == rev || !data.Get("models.free").Exists() || !data.Get("billing.accelerated").Bool() || !data.Get("fast_defaults").Exists() || !data.Get("ultrafast_defaults").Exists() {
		t.Fatalf("wrong updated result %v", data.Get("billing"))
	}
	save(rev, `{"long-context":true,"accelerated":false}`, 409)
	c, w = newUsagePricingRequest("DELETE", "")
	h.Settings().DeleteUsagePrices(c)
	if w.Code != 200 {
		t.Fatal(w.Body.String())
	}
	reloaded, err := config.LoadConfig(h.settings.path)
	if err != nil {
		t.Fatal(err)
	}
	if long, fast := reloaded.UsageBilling.Resolve("any", 5, true); long || fast || len(reloaded.UsagePricing.Models) != 0 {
		t.Fatal("clearing prices changed overrides")
	}
	if long, fast := reloaded.UsageBilling.Resolve("any", 6, true); long || !fast {
		t.Fatal("billing toggle did not survive restart")
	}
}

func TestUsageBillingOutboundOnlyRepricesHistory(t *testing.T) {
	h, stats, m := newUsageHandlerForTest(t)
	t.Cleanup(func() { _ = h.Shutdown(t.Context()) })
	register := func(name, p string) string {
		t.Helper()
		a, err := m.Register(coreauth.WithSkipPersist(t.Context()), &coreauth.Auth{ID: name, FileName: name, Provider: "codex", Attributes: map[string]string{"priority": p}})
		if err != nil {
			t.Fatal(err)
		}
		return a.Index
	}
	a, b, c := register("team-a.json", "5"), register("team-b.json", "5"), register("team-c.json", "3")
	now := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	send := func(id, request, outbound, response string, input int64) {
		stats.Record(t.Context(), coreusage.Record{APIKey: "api", AuthIndex: id, RequestedAt: now, Model: "gpt-6.2-astra", RequestServiceTier: request, EffectiveServiceTier: outbound, ResponseServiceTier: response, Detail: coreusage.Detail{InputTokens: input, CachedTokens: 1000, OutputTokens: 100}})
	}
	send(a, "default", "priority", "default", 300000)
	send(b, "priority", "default", "priority", 2000)
	send(c, "default", "ultrafast", "default", 2000)
	check := func(rules string, ca, cb, cc int64) {
		t.Helper()
		cfg, err := config.Clone(h.currentConfig())
		if err != nil {
			t.Fatal(err)
		}
		cfg.UsageBilling = config.UsageBillingConfig{}
		if err = json.Unmarshal([]byte(rules), &cfg.UsageBilling); err != nil {
			t.Fatal(err)
		}
		if err = h.SetConfig(cfg); err != nil {
			t.Fatal(err)
		}
		prices, flags := h.usageReport().usageBilling()
		_, amounts := stats.AuthSummariesWithBilling([]string{a, b, c}, prices, flags)
		for id, want := range map[string]int64{a: ca, b: cb, c: cc} {
			if got := amounts[id]; got.AmountMicros != want || got.Status != "complete" {
				t.Fatalf("credential %s got %+v, want %d, policy %s", id, got, want, rules)
			}
		}
		ctx, w := newUsageRequestContext("/v0/management/usage/costs?bucket=hour")
		h.UsageReports().GetUsageCosts(ctx)
		var report usage.CostResult
		decodeUsageResponse(t, w, &report)
		want := ca + cb + cc
		if report.Total.AmountMicros != want || len(report.ByModel) != 1 || report.ByModel[0].Cost.AmountMicros != want || len(report.ByAPI) != 1 || report.ByAPI[0].Cost.AmountMicros != want || report.Coverage.TotalRequests != 3 {
			t.Fatalf("report %d != %d", report.Total.AmountMicros, want)
		}
	}
	for pass := 0; pass < 2; pass++ {
		check(`{}`, 4790800, 12400, 12400)
		check(`{"accelerated":true}`, 9581600, 12400, 74400)
		check(`{"long-context":false,"accelerated":true}`, 4792800, 12400, 74400)
		check(fmt.Sprintf(`{"priorities":{"5":{"accelerated":true}},"credentials":{%q:{"long-context":false},%q:{"accelerated":true}}}`, a, c), 4792800, 12400, 74400)
		check(fmt.Sprintf(`{"priorities":{"5":{"accelerated":true}},"credentials":{%q:{"accelerated":false}}}`, a), 4790800, 12400, 12400)
		stats.SetMemoryRetention(1, 0)
	}
}
