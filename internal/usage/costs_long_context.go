package usage

import (
	"slices"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// A short Standard request is implicit in the existing totals. All other
// classes are disjoint. These numbers are persisted, so keep them stable.
type billingTier uint8

const (
	standardTier  billingTier = 0
	longTier      billingTier = 1
	fastTier      billingTier = 2
	ultrafastTier billingTier = 4
	unknownTier   billingTier = 6 // No evidence of the outbound service tier.
	legacyTier    billingTier = 8 // Neither context nor outbound tier was recorded.
)

type billingBases struct {
	Input  int64 `json:"non_cached_input,omitempty"`
	Cached int64 `json:"cached_input,omitempty"`
	Output int64 `json:"output,omitempty"`
}

type billingPart struct {
	Tier billingTier `json:"tier"`
	billingBases
}

// A policy can deliberately omit the outbound field. An unfamiliar value
// is still an unpriced tier, even when the policy source is known.
func (d *RequestDetail) omittedServiceTier() bool {
	return strings.TrimSpace(d.EffectiveServiceTier) == "" && strings.TrimSpace(d.ServiceTierSource) != ""
}

func requestBilling(model string, d *RequestDetail) billingPart {
	t := d.Tokens
	var tier billingTier
	switch comparableTier(d.EffectiveServiceTier) {
	case "priority":
		tier = fastTier
	case "ultrafast":
		tier = ultrafastTier
	case "":
		if !d.omittedServiceTier() {
			tier = unknownTier
		}
	}
	// The outgoing input count already includes the cache hit. The
	// selected rate applies to the entire request, including its output.
	if threshold := config.UsageLongContextMinInput(model); threshold > 0 && t.InputTokens >= threshold {
		tier |= longTier
	}
	if tier == standardTier {
		return billingPart{}
	}
	bases := billingBases{nonCachedInputTokens(t), nonNegativeInt64(t.CachedTokens), nonNegativeInt64(t.OutputTokens)}
	if bases == (billingBases{}) {
		return billingPart{}
	}
	// A missing short tier affects only the estimate flag. Its full cost
	// remains in the ordinary totals, so no token bases need to be copied.
	if tier == unknownTier {
		return billingPart{Tier: unknownTier}
	}
	return billingPart{tier, bases}
}

func (b billingBases) plus(c billingBases) billingBases {
	return billingBases{saturatingAddInt64(b.Input, c.Input), saturatingAddInt64(b.Cached, c.Cached), saturatingAddInt64(b.Output, c.Output)}
}

func (b billingBases) minus(c billingBases) billingBases {
	return billingBases{subtractNonNegativeInt64(b.Input, c.Input), subtractNonNegativeInt64(b.Cached, c.Cached), subtractNonNegativeInt64(b.Output, c.Output)}
}

// One bounded, ordered slice per affected credential/model or archive cell.
// Canonical order keeps duplicate imports and floating-point sums stable.
type billingParts []billingPart

func (parts *billingParts) add(p billingPart) {
	if p.Tier == standardTier {
		return
	}
	for i, existing := range *parts {
		if existing.Tier == p.Tier {
			(*parts)[i].billingBases = existing.plus(p.billingBases)
			return
		}
		if existing.Tier > p.Tier {
			*parts = slices.Insert(*parts, i, p)
			return
		}
	}
	*parts = append(*parts, p)
}

func (parts *billingParts) merge(other billingParts) {
	for _, p := range other {
		parts.add(p)
	}
}

func (parts *billingParts) remove(p billingPart) {
	for i, existing := range *parts {
		if existing.Tier != p.Tier {
			continue
		}
		remaining := existing.minus(p.billingBases)
		if remaining == (billingBases{}) {
			*parts = slices.Delete(*parts, i, i+1)
			if len(*parts) == 0 {
				*parts = nil
			}
		} else {
			(*parts)[i].billingBases = remaining
		}
		return
	}
}

// Each bucket stores only series whose cost can vary. No additional
// request ID, source, client tier or response tier is retained.
type billingKey struct {
	archiveSeries
	Tier billingTier
}

type billingBuckets map[billingKey]billingBases

func (b *billingBuckets) add(key billingKey, bases billingBases) {
	if *b == nil {
		*b = make(billingBuckets)
	}
	(*b)[key] = (*b)[key].plus(bases)
}

func (b *usageAggregateBucket) removeBilling(api, model string, d *RequestDetail) {
	part := requestBilling(model, d)
	if part.Tier == standardTier {
		return
	}
	series := archiveSeries{api, model, strings.TrimSpace(d.AuthIndex)}
	if part.Tier == unknownTier {
		if b.missingTier[series] <= 1 {
			delete(b.missingTier, series)
			if len(b.missingTier) == 0 {
				b.missingTier = nil
			}
		} else {
			b.missingTier[series]--
		}
		return
	}
	key := billingKey{series, part.Tier}
	remaining := b.billing[key].minus(part.billingBases)
	if remaining == (billingBases{}) {
		delete(b.billing, key)
		if len(b.billing) == 0 {
			b.billing = nil
		}
	} else {
		b.billing[key] = remaining
	}
}

func (r *archiveRow) validBilling() bool {
	remaining := billingBases{r.NonCachedInput, r.Tokens.CachedTokens, r.Tokens.OutputTokens}
	var previous billingTier
	for _, p := range r.Billing {
		marker := p.Tier == unknownTier || p.Tier == legacyTier
		if p.Tier <= previous || p.Tier > legacyTier || marker != (p.billingBases == (billingBases{})) ||
			p.Input < 0 || p.Cached < 0 || p.Output < 0 ||
			p.Input > remaining.Input || p.Cached > remaining.Cached || p.Output > remaining.Output {
			return false
		}
		if p.Tier&longTier != 0 {
			minimum := config.UsageLongContextMinInput(r.Model)
			if minimum > 0 && (r.Tokens.InputTokens < minimum || saturatingAddInt64(p.Input, p.Cached) < minimum) {
				return false
			}
		}
		remaining = remaining.minus(p.billingBases)
		previous = p.Tier
	}
	return true
}

// Decide whether a legacy cell could contain a long request before merging it
// with new evidence. Its old estimate uses Standard rates in either case.
func (r *archiveRow) currentValue() archiveValue {
	v := r.archiveValue
	if v.Billing != nil {
		return v
	}
	v.Billing = billingParts{}
	bases := billingBases{v.NonCachedInput, v.Tokens.CachedTokens, v.Tokens.OutputTokens}
	if bases != (billingBases{}) {
		tier := unknownTier
		if minimum := config.UsageLongContextMinInput(r.Model); minimum > 0 && v.Tokens.InputTokens >= minimum {
			tier = legacyTier
		}
		v.Billing.add(billingPart{Tier: tier})
	}
	return v
}
