package config

import (
	"maps"
	"strings"
)

// UsageModelPricesAsOf is the date of the built-in API price snapshot.
const UsageModelPricesAsOf = "2026-12-28"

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
		"claude-fable-5-2":           price(8, 40, 0.2),
		"claude-fable-5-1":           price(10, 50, 0.25),
		"claude-fable-5":             price(10, 50, 1),
		"claude-opus-5-6":            price(4, 20, 0.20),
		"claude-sonnet-5-6":          price(2, 10, 0.10),
		"claude-opus-5-5":            price(4, 20, 0.2),
		"claude-opus-5":              price(5, 25, 0.5),
		"claude-opus-4-8":            price(5, 25, 0.5),
		"claude-sonnet-5-5":          price(2, 10, 0.1),
		"claude-sonnet-5":            price(2, 10, 0.2),
		"claude-haiku-5-5":           price(0.1, 0.5, 0.01),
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
		"gemini-4-carbon":        price(4, 20, 0.2),
		"gemini-4-neon":          price(3, 15, 0.15),
		"gemini-4-hydrogen":      price(1.5, 7.5, 0.075),
		"gemini-4-argon":         price(4, 20, 0.2),
		"gemini-3.1-pro-preview": price(2, 12, 0.20),
		"gemini-3.1-flash-lite":  price(0.25, 1.50, 0.025),
		"gemini-3-flash-preview": price(0.50, 3, 0.05),
		"gemini-2.5-pro":         price(1.25, 10, 0.125),
		"gemini-2.5-flash":       price(0.30, 2.50, 0.03),
		"gemini-2.5-flash-lite":  price(0.10, 0.40, 0.01),

		// xAI
		"grok-4.6":                     price(2, 6, 0.5),
		"grok-4.7":                     price(2, 6, 0.50),
		"grok-4.5":                     price(2, 6, 0.30),
		"grok-4.3":                     price(1.25, 2.50, 0.20),
		"grok-4.20-0309-reasoning":     price(1.25, 2.50, 0.20),
		"grok-4.20-0309-non-reasoning": price(1.25, 2.50, 0.20),
		"grok-4.20-multi-agent-0309":   price(1.25, 2.50, 0.20),

		// Moonshot AI
		"kimi-k3.1-pro": price(2, 10, 0.2),
		"kimi-k3":       price(3, 15, 0.3),
		"kimi-k2.6":     price(0.95, 4, 0.16),

		// Z.AI
		"glm-5.4":        price(1.4, 4.4, 0.26),
		"glm-5.3":        price(1.4, 4.4, 0.26),
		"glm-5.3-flash":  price(0.15, 0.5, 0.03),
		"glm-5.3-flashx": price(0.37, 1.25, 0.075),
		"glm-5.2":        price(1.4, 4.4, 0.26),
		"glm-5.1":        price(1.4, 4.4, 0.26),
		"glm-5":          price(1, 3.2, 0.2),
		"glm-4.7":        price(0.6, 2.2, 0.11),
		"glm-4.6":        price(0.6, 2.2, 0.11),
	}
}

// UsageLongContextPrice is the full-request Standard rate starting at
// MinInputTokens, inclusive. A read-only catalog keeps existing flat overrides
// (including a free price) and older management clients unambiguous.
type UsageLongContextPrice struct {
	MinInputTokens int64 `json:"min-input-tokens"`
	UsageModelPrice
}

var longContextRates = func() map[string]UsageLongContextPrice {
	rate := func(first int64, input, output, cached float64) UsageLongContextPrice {
		return UsageLongContextPrice{MinInputTokens: first, UsageModelPrice: UsageModelPrice{
			InputPerMillion: input, OutputPerMillion: output, CachedInputPerMillion: cached,
		}}
	}
	return map[string]UsageLongContextPrice{
		"gpt-6.3-astra":          rate(272001, 16, 60, 0.8),
		"gpt-6.2-astra":          rate(272001, 16, 60, 0.8),
		"gpt-6.2-sol":            rate(272001, 4, 15, 0.2),
		"gpt-6.1-sol":            rate(272001, 4, 15, 0.2),
		"gpt-6.1-terra":          rate(272001, 2, 7.5, 0.1),
		"gpt-6-astra":            rate(272001, 20, 75, 2),
		"gpt-6-sol":              rate(272001, 4, 15, 0.4),
		"gpt-6-luna":             rate(272001, 0.2, 0.75, 0.02),
		"gpt-5.6-sol":            rate(272001, 10, 45, 1),
		"gpt-5.6-terra":          rate(272001, 4, 18, 0.4),
		"gpt-5.6-luna":           rate(272001, 0.4, 1.8, 0.04),
		"gpt-5.5":                rate(272001, 10, 45, 1),
		"gpt-5.4":                rate(272001, 5, 22.5, 0.5),
		"claude-haiku-5-5":       rate(100001, 0.5, 2.5, 0.05),
		"gemini-3.1-pro-preview": rate(200001, 4, 18, 0.4),
		"gemini-2.5-pro":         rate(200001, 2.5, 15, 0.25),
		// Unlike the other catalogs, xAI starts this tier AT 200k.
		"grok-4.7":                     rate(200000, 4, 12, 1),
		"grok-4.6":                     rate(200000, 4, 12, 1),
		"grok-4.5":                     rate(200000, 4, 12, 0.6),
		"grok-4.3":                     rate(200000, 2.5, 5, 0.4),
		"grok-4.20-0309-reasoning":     rate(200000, 2.5, 5, 0.4),
		"grok-4.20-0309-non-reasoning": rate(200000, 2.5, 5, 0.4),
		"grok-4.20-multi-agent-0309":   rate(200000, 2.5, 5, 0.4),
	}
}()

// DefaultUsageLongContextPrices returns a detached catalog for management APIs.
func DefaultUsageLongContextPrices() map[string]UsageLongContextPrice {
	return maps.Clone(longContextRates)
}

// UsageLongContextMinInput returns the first input size billed at the long
// rate, or zero for a model without a verified tier.
func UsageLongContextMinInput(model string) int64 {
	return longContextRates[strings.ToLower(strings.TrimSpace(model))].MinInputTokens
}
