package usage

import "github.com/router-for-me/CLIProxyAPI/v6/internal/config"

// BillingOptions resolves current policy for the actual credential or API channel.
// A nil resolver enables long-context billing and disables accelerated rates.
type BillingOptions struct {
	Resolve func(authIndex string) (longContext, accelerated bool)
}

type billingFlags struct {
	shortOnly   bool
	accelerated bool
}

func (o BillingOptions) flags(id string) billingFlags {
	if o.Resolve == nil {
		return billingFlags{}
	}
	long, accelerated := o.Resolve(id)
	return billingFlags{!long, accelerated}
}

func (p billingPart) apply(flags billingFlags) billingPart {
	if p.Tier == legacyTier {
		if !flags.shortOnly {
			return p
		}
		p.Tier = unknownTier
	}
	if flags.shortOnly {
		p.Tier &^= longTier
	}
	if !flags.accelerated {
		p.Tier &= longTier
	}
	return p
}

// Only copy the affected cells under the statistics lock. The default
// policy needs no credential lookup and can collapse them immediately.
func (a *costRangeAggregate) collectBilling(key billingKey, bases billingBases) {
	if key.Tier == standardTier {
		return
	}
	if a.resolveBilling {
		if a.APIModels == nil {
			key.API = ""
		}
		a.pending.add(key, bases)
		return
	}
	a.applyBilling(key, bases, billingFlags{})
}

func (a *costRangeAggregate) applyBilling(key billingKey, bases billingBases, flags billingFlags) {
	p := billingPart{key.Tier, bases}.apply(flags)
	if p.Tier == standardTier {
		return
	}
	a.Models[key.Model].billing.add(p)
	if a.APIModels != nil {
		a.APIModels[key.API][key.Model].billing.add(p)
	}
}

func (a *costRangeAggregate) resolve(options BillingOptions, seen map[string]billingFlags) {
	for key, bases := range a.pending {
		flags, ok := seen[key.Auth]
		if !ok {
			flags = options.flags(key.Auth)
			seen[key.Auth] = flags
		}
		a.applyBilling(key, bases, flags)
	}
	a.pending = nil
}

// A plain three-component override (including zero) is a complete flat rate.
// An unavailable accelerated price falls back to the same context's Standard.
func (price ModelPrice) rate(tier billingTier, minimum int64) (ModelPrice, bool) {
	if tier == legacyTier {
		return price, true
	}
	// The recorded context is independent of which rates are available now.
	long := tier&longTier != 0
	standard := price
	missingLong := long && (price.LongContext == nil || price.LongContext.MinInputTokens != minimum)
	if long && !missingLong {
		standard = longContextRate(price.LongContext)
	}
	accelerated := price.Fast
	switch tier &^ longTier {
	case standardTier:
		return standard, missingLong
	case unknownTier:
		return standard, true
	case ultrafastTier:
		accelerated = price.Ultrafast
	}
	if accelerated == nil {
		return standard, true
	}
	if long {
		if minimum <= 0 || accelerated.LongContext == nil || accelerated.LongContext.MinInputTokens != minimum {
			return standard, true
		}
		candidate := longContextRate(accelerated.LongContext)
		if !validModelPrice(candidate) {
			return standard, true
		}
		return candidate, false
	}
	candidate := ModelPrice{InputPerMillion: accelerated.InputPerMillion, OutputPerMillion: accelerated.OutputPerMillion, CachedInputPerMillion: accelerated.CachedInputPerMillion}
	if !validModelPrice(candidate) {
		return standard, true
	}
	return candidate, false
}

func (a *costAggregateStats) estimate(model string, price ModelPrice) (int64, bool) {
	remaining := billingBases{a.NonCachedInput, a.Tokens.CachedTokens, a.Tokens.OutputTokens}
	if len(a.billing) == 0 || (!price.Standard && price.LongContext == nil && price.Fast == nil && price.Ultrafast == nil) {
		return roundMicros(remaining.cost(price)), false
	}
	minimum := config.UsageLongContextMinInput(model)
	var cost float64
	var estimated bool
	for _, part := range a.billing {
		rate, partial := price.rate(part.Tier, minimum)
		estimated = estimated || partial
		if rate == price {
			continue
		}
		remaining = remaining.minus(part.billingBases)
		cost += part.cost(rate)
	}
	return roundMicros(cost + remaining.cost(price)), estimated
}
