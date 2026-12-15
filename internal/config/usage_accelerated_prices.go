package config

import "math"

// UsageAcceleratedPrice holds the normal, non-promotional text rates for
// one outbound tier. LongContext is absent when no such price is published.
type UsageAcceleratedPrice struct {
	UsageModelPrice
	LongContext *UsageLongContextPrice `json:"long-context,omitempty"`
}

// DefaultUsageAcceleratedPrices returns independent Fast and Ultrafast maps.
// Each multiplier applies only to the listed exact IDs. Future catalog entries
// must opt in explicitly. Source: docs/usage-model-prices_CN.md.
func DefaultUsageAcceleratedPrices() (fast, ultrafast map[string]UsageAcceleratedPrice) {
	base := DefaultUsageModelPrices()
	scale := func(p UsageModelPrice, multiplier float64) UsageModelPrice {
		// Keep the published decimal precision when scaling built-in rates
		// (for example 0.4 x 6). Never round a user-entered price here.
		rate := func(v float64) float64 { return math.Round(v*multiplier*1e6) / 1e6 }
		return UsageModelPrice{
			InputPerMillion:       rate(p.InputPerMillion),
			OutputPerMillion:      rate(p.OutputPerMillion),
			CachedInputPerMillion: rate(p.CachedInputPerMillion),
		}
	}
	fast = make(map[string]UsageAcceleratedPrice)
	ultrafast = make(map[string]UsageAcceleratedPrice)
	both := func(rates map[string]UsageAcceleratedPrice, model string, factor float64) {
		long := longContextRates[model]
		long.UsageModelPrice = scale(long.UsageModelPrice, factor)
		rates[model] = UsageAcceleratedPrice{UsageModelPrice: scale(base[model], factor), LongContext: &long}
	}
	for _, model := range []string{"gpt-6.3-astra", "gpt-6.2-astra", "gpt-6.2-sol", "gpt-6.1-terra", "gpt-6.1-sol", "gpt-6-luna", "gpt-6-astra", "gpt-6-sol", "gpt-5.6-sol", "gpt-5.6-terra", "gpt-5.6-luna"} {
		both(fast, model, 2)
	}
	for model, factor := range map[string]float64{"gpt-5.5": 2.5, "gpt-5.4": 2, "gpt-5.4-mini": 2, "gpt-5.2": 2, "gpt-5.1": 2, "gpt-4.1": 1.75, "gpt-4.1-mini": 1.75, "gpt-4o": 1.7} {
		fast[model] = UsageAcceleratedPrice{UsageModelPrice: scale(base[model], factor)}
	}
	fast["gpt-4o-mini"] = UsageAcceleratedPrice{UsageModelPrice: UsageModelPrice{InputPerMillion: .25, OutputPerMillion: 1, CachedInputPerMillion: .125}}
	// The regular rate for 6.2 excludes the 3x launch offer.
	for _, model := range []string{"gpt-6.2-astra", "gpt-6.2-sol", "gpt-6-astra", "gpt-6.1-sol"} {
		both(ultrafast, model, 6)
	}
	return fast, ultrafast
}
