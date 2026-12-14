package config

// UsageModelPricesAsOf is the date of the built-in API price snapshot.
const UsageModelPricesAsOf = "2026-12-14"

// DefaultUsageModelPrices returns a fresh map of standard short-context text
// prices by exact lowercase model ID, without user overrides.
// See docs/usage-model-prices_CN.md for sources and exclusions.
func DefaultUsageModelPrices() map[string]UsageModelPrice {
	price := func(input, output, cachedInput float64) UsageModelPrice {
		return UsageModelPrice{
			InputPerMillion:       input,
			OutputPerMillion:      output,
			CachedInputPerMillion: cachedInput,
		}
	}

	return map[string]UsageModelPrice{
		// OpenAI
		"gpt-6.3-astra":      price(8, 40, 0.40),
		"gpt-6.2-astra":      price(8, 40, 0.40),
		"gpt-6.2-sol":        price(2, 10, 0.10),
		"gpt-6.1-sol":        price(2, 10, 0.10),
		"gpt-6.1-terra":      price(1, 5, 0.05),
		"gpt-6-astra":        price(10, 50, 1),
		"gpt-6-sol":          price(2, 10, 0.20),
		"gpt-6-luna":         price(0.10, 0.50, 0.01),
		"gpt-5.6-sol":        price(5, 30, 0.50),
		"gpt-5.6-terra":      price(2, 12, 0.20),
		"gpt-5.6-luna":       price(0.20, 1.20, 0.02),
		"gpt-5.5":            price(5, 30, 0.50),
		"gpt-5.4":            price(2.50, 15, 0.25),
		"gpt-5.4-mini":       price(0.75, 4.50, 0.075),
		"gpt-5.4-nano":       price(0.20, 1.25, 0.02),
		"gpt-5.3-codex":      price(1.75, 14, 0.175),
		"gpt-5.2-codex":      price(1.75, 14, 0.175),
		"gpt-5.2":            price(1.75, 14, 0.175),
		"gpt-5.1-codex-max":  price(1.25, 10, 0.125),
		"gpt-5.1-codex":      price(1.25, 10, 0.125),
		"gpt-5.1-codex-mini": price(0.25, 2, 0.025),
		"gpt-5.1":            price(1.25, 10, 0.125),
		"gpt-5-codex":        price(1.25, 10, 0.125),
		"gpt-5":              price(1.25, 10, 0.125),
		"gpt-5-mini":         price(0.25, 2, 0.025),
		"gpt-5-nano":         price(0.05, 0.40, 0.005),
		"gpt-4.1":            price(2, 8, 0.50),
		"gpt-4.1-mini":       price(0.40, 1.60, 0.10),
		"gpt-4.1-nano":       price(0.10, 0.40, 0.025),
		"gpt-4o":             price(2.50, 10, 1.25),
		"gpt-4o-mini":        price(0.15, 0.60, 0.075),

		// Anthropic
		"claude-opus-4-7":            price(5, 25, 0.50),
		"claude-opus-4-6":            price(5, 25, 0.50),
		"claude-opus-4-5-20251101":   price(5, 25, 0.50),
		"claude-opus-4-1-20250805":   price(15, 75, 1.50),
		"claude-opus-4-20250514":     price(15, 75, 1.50),
		"claude-sonnet-4-6":          price(3, 15, 0.30),
		"claude-sonnet-4-5-20250929": price(3, 15, 0.30),
		"claude-sonnet-4-20250514":   price(3, 15, 0.30),
		"claude-haiku-4-5-20251001":  price(1, 5, 0.10),

		// Google
		"gemini-3.1-pro-preview": price(2, 12, 0.20),
		"gemini-3.1-flash-lite":  price(0.25, 1.50, 0.025),
		"gemini-3-flash-preview": price(0.50, 3, 0.05),
		"gemini-2.5-pro":         price(1.25, 10, 0.125),
		"gemini-2.5-flash":       price(0.30, 2.50, 0.03),
		"gemini-2.5-flash-lite":  price(0.10, 0.40, 0.01),

		// xAI
		"grok-4.7":                     price(2, 6, 0.50),
		"grok-4.5":                     price(2, 6, 0.30),
		"grok-4.3":                     price(1.25, 2.50, 0.20),
		"grok-4.20-0309-reasoning":     price(1.25, 2.50, 0.20),
		"grok-4.20-0309-non-reasoning": price(1.25, 2.50, 0.20),
		"grok-4.20-multi-agent-0309":   price(1.25, 2.50, 0.20),

		// Moonshot AI
		"kimi-k2.6": price(0.95, 4, 0.16),
	}
}
