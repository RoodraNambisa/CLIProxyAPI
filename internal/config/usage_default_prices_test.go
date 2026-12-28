package config

import (
	"maps"
	"strings"
	"testing"
)

func TestDefaultUsageModelPrices(t *testing.T) {
	if UsageModelPricesAsOf != "2026-12-28" {
		t.Errorf("UsageModelPricesAsOf = %q, want 2026-12-28", UsageModelPricesAsOf)
	}

	prices := DefaultUsageModelPrices()
	if len(prices) != 80 {
		t.Errorf("got %d model prices for %s, want 80", len(prices), UsageModelPricesAsOf)
	}
	for id, p := range prices {
		if id == "" || id != strings.ToLower(strings.TrimSpace(id)) {
			t.Errorf("invalid model ID %q", id)
		}
		if err := validateUsageModelPrice(p); err != nil {
			t.Errorf("%s: %v", id, err)
		}
		if p.InputPerMillion <= 0 || p.OutputPerMillion <= 0 ||
			p.CachedInputPerMillion <= 0 || p.CachedInputPerMillion > p.InputPerMillion {
			t.Errorf("%s: invalid standard prices %+v", id, p)
		}
	}

	for _, tt := range []struct {
		id                    string
		input, output, cached float64
	}{
		{"gpt-6.3-astra", 8, 40, 0.40},
		{"gpt-6.2-sol", 2, 10, 0.10},
		{"gpt-6-sol", 2, 10, 0.20},
		{"gpt-5.4-mini", 0.75, 4.50, 0.075},
		{"gpt-5.3-codex", 1.75, 14, 0.175},
		{"gpt-5-nano", 0.05, 0.40, 0.005},
		{"claude-fable-5-2", 8, 40, 0.20},
		{"claude-opus-5-6", 4, 20, 0.2},
		{"claude-sonnet-5-6", 2, 10, 0.1},
		{"claude-opus-5-5", 4, 20, 0.20},
		{"claude-sonnet-5-5", 2, 10, 0.10},
		{"claude-haiku-5-5", 0.10, 0.50, 0.01},
		{"claude-opus-4-7", 5, 25, 0.50},
		{"claude-opus-4-1-20250805", 15, 75, 1.50},
		{"claude-sonnet-4-5-20250929", 3, 15, 0.30},
		{"claude-haiku-4-5-20251001", 1, 5, 0.10},
		{"gemini-4-carbon", 4, 20, 0.20},
		{"gemini-4-neon", 3, 15, 0.15},
		{"gemini-4-hydrogen", 1.5, 7.5, 0.075},
		{"gemini-3.1-pro-preview", 2, 12, 0.20},
		{"gemini-3.1-flash-lite", 0.25, 1.50, 0.025},
		{"gemini-2.5-pro", 1.25, 10, 0.125},
		{"grok-4.7", 2, 6, 0.50},
		{"grok-4.5", 2, 6, 0.30},
		{"grok-4.20-0309-non-reasoning", 1.25, 2.50, 0.20},
		{"grok-4.6", 2, 6, 0.50},
		{"glm-5.4", 1.4, 4.4, 0.26},
		{"glm-5.3-flash", 0.15, 0.5, 0.03},
		{"kimi-k3.1-pro", 2, 10, 0.20},
		{"kimi-k3", 3, 15, 0.30},
		{"kimi-k2.6", 0.95, 4, 0.16},
	} {
		want := UsageModelPrice{
			InputPerMillion:       tt.input,
			OutputPerMillion:      tt.output,
			CachedInputPerMillion: tt.cached,
		}
		if got, ok := prices[tt.id]; !ok || got != want {
			t.Errorf("%s: got %+v (present=%t), want %+v", tt.id, got, ok, want)
		}
	}

	for _, id := range []string{
		"gpt-6-chat-thinking", "codex-auto-review", "gpt-5.3-codex-spark", "gpt-5.5-pro",
		"claude-opus-4-6-thinking", "gemini-pro-latest", "gemini-3-pro-image-preview",
		"grok-4.7-build-fast", "kimi-k2", "deepseek-v4-pro", "glm-5-3", "gpt-6-3-astra",
	} {
		if _, ok := prices[id]; ok {
			t.Errorf("unexpected default price for %q", id)
		}
	}
}

func TestDefaultUsageModelPricesIndependentMaps(t *testing.T) {
	first := DefaultUsageModelPrices()
	second := DefaultUsageModelPrices()
	want := maps.Clone(first)

	first["gpt-6.3-astra"] = UsageModelPrice{InputPerMillion: 99}
	delete(first, "gemini-2.5-pro")
	first["custom-model"] = UsageModelPrice{OutputPerMillion: 42}

	if !maps.Equal(second, want) || !maps.Equal(DefaultUsageModelPrices(), want) {
		t.Fatal("modifying one price map changed another result")
	}
}

func TestUsageLongContextPriceCatalog(t *testing.T) {
	prices := DefaultUsageModelPrices()
	tiers := DefaultUsageLongContextPrices()
	if len(tiers) != 23 {
		t.Fatalf("expected 23 exact tiers, got %d", len(tiers))
	}
	for name, tier := range tiers {
		standard, known := prices[name]
		if !known || validateUsageModelPrice(tier.UsageModelPrice) != nil || tier.InputPerMillion <= standard.InputPerMillion || tier.CachedInputPerMillion <= standard.CachedInputPerMillion || tier.OutputPerMillion <= standard.OutputPerMillion {
			t.Errorf("unexpected price %s: %+v", name, tier)
		}
		if got := UsageLongContextMinInput(" " + strings.ToUpper(name) + " "); got != tier.MinInputTokens {
			t.Errorf("threshold for %s: %d", name, got)
		}
	}
	for _, tc := range []struct {
		model                 string
		threshold             int64
		input, output, cached float64
	}{
		{"gpt-6.3-astra", 272001, 16, 60, 0.8},
		{"gpt-6-astra", 272001, 20, 75, 2},
		{"gpt-5.4", 272001, 5, 22.5, .50},
		{"claude-haiku-5-5", 100001, .5, 2.5, .05},
		{"gemini-3.1-pro-preview", 200001, 4, 18, .4},
		{"gemini-2.5-pro", 200001, 2.5, 15, .25},
		{"grok-4.7", 200000, 4, 12, 1},
		{"grok-4.20-multi-agent-0309", 200000, 2.5, 5, .4},
	} {
		tier := tiers[tc.model]
		if tier.MinInputTokens != tc.threshold || tier.InputPerMillion != tc.input || tier.OutputPerMillion != tc.output || tier.CachedInputPerMillion != tc.cached {
			t.Errorf("%s: %+v", tc.model, tier)
		}
	}
	clear(tiers)
	if UsageLongContextMinInput("gpt-6.3-astra") != 272001 || UsageLongContextMinInput("gpt-5.4-mini") != 0 || UsageLongContextMinInput("custom-gpt-6.3-astra") != 0 || UsageLongContextMinInput("claude-sonnet-5-5") != 0 {
		t.Fatal("long-context rates leaked across IDs or were mutable")
	}
}
