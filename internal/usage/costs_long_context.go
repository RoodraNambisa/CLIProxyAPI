package usage

import "github.com/router-for-me/CLIProxyAPI/v6/internal/config"

// Keep only the long tier's share of the existing billing bases. The remainder
// is charged at the ordinary rate. Prices themselves never enter the ledger.
type longContextUsage struct {
	MinInputTokens int64 `json:"min_input_tokens"`
	NonCachedInput int64 `json:"non_cached_input,omitempty"`
	CachedInput    int64 `json:"cached_input,omitempty"`
	Output         int64 `json:"output,omitempty"`
	Estimated      bool  `json:"estimated,omitempty"`
}

func longContextDetail(model string, tokens TokenStats) longContextUsage {
	u := longContextUsage{MinInputTokens: config.UsageLongContextMinInput(model)}
	// InputTokens already includes the cache hit. Only this request's input
	// selects the price of all three components, including its entire output.
	if u.MinInputTokens > 0 && tokens.InputTokens >= u.MinInputTokens {
		u.NonCachedInput = nonCachedInputTokens(tokens)
		u.CachedInput = nonNegativeInt64(tokens.CachedTokens)
		u.Output = nonNegativeInt64(tokens.OutputTokens)
	}
	return u
}

func (u longContextUsage) hasLongInput() bool {
	return u.NonCachedInput > 0 || u.CachedInput > 0
}

func (u *longContextUsage) value() longContextUsage {
	if u == nil {
		return longContextUsage{}
	}
	return *u
}

func (u *longContextUsage) clone() *longContextUsage {
	if u == nil {
		return nil
	}
	copy := *u
	return &copy
}

func (u *longContextUsage) add(other longContextUsage) {
	u.MinInputTokens = other.MinInputTokens
	u.NonCachedInput = saturatingAddInt64(u.NonCachedInput, other.NonCachedInput)
	u.CachedInput = saturatingAddInt64(u.CachedInput, other.CachedInput)
	u.Output = saturatingAddInt64(u.Output, other.Output)
	u.Estimated = u.Estimated || other.Estimated
}

func (u *longContextUsage) remove(tokens TokenStats) {
	if tokens.InputTokens < u.MinInputTokens {
		return
	}
	u.NonCachedInput = subtractNonNegativeInt64(u.NonCachedInput, nonCachedInputTokens(tokens))
	u.CachedInput = subtractNonNegativeInt64(u.CachedInput, tokens.CachedTokens)
	u.Output = subtractNonNegativeInt64(u.Output, tokens.OutputTokens)
}

// One sparse entry per API/model pair serves both breakdowns. No extra
// counters are stored on totals, sources, or unrelated models.
func (b *usageAggregateBucket) addLongContext(key usageSeriesKey, usage longContextUsage) {
	if b.longContext == nil {
		b.longContext = make(map[usageSeriesKey]longContextUsage)
	}
	current := b.longContext[key]
	current.add(usage)
	b.longContext[key] = current
}

func (b *usageAggregateBucket) removeLongContext(key usageSeriesKey, tokens TokenStats) {
	current, ok := b.longContext[key]
	if !ok || tokens.InputTokens < current.MinInputTokens {
		return
	}
	current.remove(tokens)
	if current.hasLongInput() {
		b.longContext[key] = current
	} else {
		delete(b.longContext, key)
		if len(b.longContext) == 0 {
			b.longContext = nil
		}
	}
}

func (a *costAggregateStats) addLongContext(u longContextUsage) {
	if a.longContext == nil {
		a.longContext = &longContextUsage{}
	}
	a.longContext.add(u)
}

func (a *costRangeAggregate) addLongContext(key usageSeriesKey, u longContextUsage) {
	a.Models[key.Model].addLongContext(u)
	if a.APIModels != nil {
		a.APIModels[key.API][key.Model].addLongContext(u)
	}
}

func (a *costAggregateStats) estimated(price ModelPrice) bool {
	return price.LongContext != nil && a.longContext != nil &&
		(a.longContext.Estimated || a.longContext.MinInputTokens != price.LongContext.MinInputTokens)
}

func (u *longContextUsage) validFor(stats *aggregateStats) bool {
	if u == nil {
		return true
	}
	if u.MinInputTokens <= 0 || u.NonCachedInput < 0 || u.NonCachedInput > stats.NonCachedInput ||
		u.CachedInput < 0 || u.CachedInput > stats.Tokens.CachedTokens ||
		u.Output < 0 || u.Output > stats.Tokens.OutputTokens {
		return false
	}
	if !u.hasLongInput() {
		return u.Output == 0
	}
	return stats.Tokens.InputTokens >= u.MinInputTokens && saturatingAddInt64(u.NonCachedInput, u.CachedInput) >= u.MinInputTokens
}

// Normalize each source row before combining it with any other evidence.
// A legacy sum below the threshold proves all requests were short. A larger
// sum cannot tell us the split, so retain the original flat estimate.
func (r *archiveRow) currentValue() archiveValue {
	v := r.archiveValue
	minimum := config.UsageLongContextMinInput(r.Model)
	if minimum == 0 {
		v.LongContext = nil
	} else if v.LongContext == nil || v.LongContext.MinInputTokens != minimum {
		v.LongContext = &longContextUsage{
			MinInputTokens: minimum,
			Estimated:      v.Tokens.InputTokens >= minimum,
		}
	}
	return v
}
