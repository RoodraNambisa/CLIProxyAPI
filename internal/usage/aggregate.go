package usage

import (
	"math"
	"strings"
	"time"
)

const (
	usageMinuteRetention = 8 * 24 * time.Hour
	usageHourRetention   = 400 * 24 * time.Hour
	usageFutureTolerance = 5 * time.Minute
)

type aggregateStats struct {
	Media              *mediaTotals      `json:"media,omitempty"`
	Timing             performanceTotals `json:"timing,omitzero"`
	DetailCount        int64             `json:"detail_count"`
	TotalRequests      int64             `json:"total_requests"`
	SuccessCount       int64             `json:"success_count"`
	FailureCount       int64             `json:"failure_count"`
	TotalTokens        int64             `json:"total_tokens"`
	CalculableRequests int64             `json:"calculable_requests"`
	CalculableTokens   int64             `json:"calculable_tokens"`
	NonCachedInput     int64             `json:"non_cached_input"`
	Tokens             TokenStats        `json:"tokens"`
	SuccessTokens      TokenStats        `json:"success_tokens"`
	FailureTokens      TokenStats        `json:"failure_tokens"`
	LastUsedAt         time.Time         `json:"last_used_at"`

	// Live API buckets exclude keyless requests from caller counts.
	// Archives also need evidence for auxiliary and image attempt rows.
	APIFallbackRows     int64 `json:"api_fallback_rows,omitempty"`
	APIFallbackRequests int64 `json:"api_fallback_requests,omitempty"`
}

type usageAggregateBucket struct {
	Total        aggregateStats
	APIs         map[string]*aggregateStats
	Models       map[string]*aggregateStats
	APIModels    map[string]map[string]*aggregateStats
	Auths        map[string]*aggregateStats
	AuthModels   map[string]map[string]*aggregateStats
	AuthSources  map[string]map[string]*aggregateStats
	Sources      map[string]*aggregateStats
	billing      billingBuckets
	missingTier  map[archiveSeries]uint32
	detailIDs    []uint64
	failures     usageFailureCounts
	partial      bool
	partialAuths map[string]bool
}

type usageAggregateProjection struct {
	trackAuthEdges bool
	authIndex      string
	archive        func(*usageAggregateBucket, archiveSeries, *archiveValue)
	add            func(*usageAggregateBucket, string, string, RequestDetail)
	merge          func(*usageAggregateBucket, *usageAggregateBucket)
}

func newUsageAggregateBucket() *usageAggregateBucket {
	return &usageAggregateBucket{
		APIs:        make(map[string]*aggregateStats),
		Models:      make(map[string]*aggregateStats),
		APIModels:   make(map[string]map[string]*aggregateStats),
		Auths:       make(map[string]*aggregateStats),
		AuthModels:  make(map[string]map[string]*aggregateStats),
		AuthSources: make(map[string]map[string]*aggregateStats),
		Sources:     make(map[string]*aggregateStats),
	}
}

func (a *aggregateStats) addDetail(detail RequestDetail) {
	a.addMeasured(&detail, detail.performance())
}

func (a *aggregateStats) addMeasured(detail *RequestDetail, timing performanceTotals) {
	if a == nil {
		return
	}
	if detail.Media != nil || detail.ImageAggregation.Metered {
		applyMedia(&a.Media, detail, false)
	}
	a.Timing.merge(timing)
	a.DetailCount = saturatingAddInt64(a.DetailCount, 1)
	if detail.APIFallback {
		a.APIFallbackRows++
		if detail.countsAsRequest() {
			a.APIFallbackRequests++
		}
	}
	normalizedTokens := updateUsageAggregate(
		&a.TotalRequests,
		&a.SuccessCount,
		&a.FailureCount,
		&a.TotalTokens,
		&a.Tokens,
		detail,
	)
	if detail.Failed {
		addNormalizedTokens(&a.FailureTokens, normalizedTokens)
	} else {
		addNormalizedTokens(&a.SuccessTokens, normalizedTokens)
	}
	if hasCostBreakdown(normalizedTokens) {
		if detail.countsAsRequest() {
			a.CalculableRequests = saturatingAddInt64(a.CalculableRequests, 1)
		}
		a.CalculableTokens = saturatingAddInt64(a.CalculableTokens, nonNegativeInt64(normalizedTokens.TotalTokens))
		a.NonCachedInput = saturatingAddInt64(a.NonCachedInput, nonCachedInputTokens(normalizedTokens))
	}
	if a.LastUsedAt.IsZero() || detail.Timestamp.After(a.LastUsedAt) {
		a.LastUsedAt = detail.Timestamp
	}
}

func (a *aggregateStats) merge(other aggregateStats) {
	if a == nil {
		return
	}
	mergeMedia(&a.Media, other.Media, false)
	a.Timing.merge(other.Timing)
	a.DetailCount = saturatingAddInt64(a.DetailCount, other.DetailCount)
	a.TotalRequests = saturatingAddInt64(a.TotalRequests, other.TotalRequests)
	a.APIFallbackRows = saturatingAddInt64(a.APIFallbackRows, other.APIFallbackRows)
	a.APIFallbackRequests = saturatingAddInt64(a.APIFallbackRequests, other.APIFallbackRequests)
	a.SuccessCount = saturatingAddInt64(a.SuccessCount, other.SuccessCount)
	a.FailureCount = saturatingAddInt64(a.FailureCount, other.FailureCount)
	a.TotalTokens = saturatingAddInt64(a.TotalTokens, other.TotalTokens)
	a.CalculableRequests = saturatingAddInt64(a.CalculableRequests, other.CalculableRequests)
	a.CalculableTokens = saturatingAddInt64(a.CalculableTokens, other.CalculableTokens)
	a.NonCachedInput = saturatingAddInt64(a.NonCachedInput, other.NonCachedInput)
	addTokenStats(&a.Tokens, other.Tokens)
	addTokenStats(&a.SuccessTokens, other.SuccessTokens)
	addTokenStats(&a.FailureTokens, other.FailureTokens)
	if a.LastUsedAt.IsZero() || other.LastUsedAt.After(a.LastUsedAt) {
		a.LastUsedAt = other.LastUsedAt
	}
}

func (a *aggregateStats) removeMeasured(detail *RequestDetail, timing performanceTotals) {
	if a == nil {
		return
	}
	if detail.Media != nil || detail.ImageAggregation.Metered {
		applyMedia(&a.Media, detail, true)
	}
	a.Timing.remove(timing)
	a.DetailCount = subtractNonNegativeInt64(a.DetailCount, 1)
	if detail.APIFallback {
		a.APIFallbackRows--
		if detail.countsAsRequest() {
			a.APIFallbackRequests--
		}
	}
	normalizedTokens := subtractUsageAggregate(
		&a.TotalRequests,
		&a.SuccessCount,
		&a.FailureCount,
		&a.TotalTokens,
		&a.Tokens,
		detail,
	)
	if detail.Failed {
		subtractNormalizedTokens(&a.FailureTokens, normalizedTokens)
	} else {
		subtractNormalizedTokens(&a.SuccessTokens, normalizedTokens)
	}
	if hasCostBreakdown(normalizedTokens) {
		if detail.countsAsRequest() {
			a.CalculableRequests = subtractNonNegativeInt64(a.CalculableRequests, 1)
		}
		a.CalculableTokens = subtractNonNegativeInt64(a.CalculableTokens, normalizedTokens.TotalTokens)
		a.NonCachedInput = subtractNonNegativeInt64(a.NonCachedInput, nonCachedInputTokens(normalizedTokens))
	}
	// Evictions remove the oldest row, so a surviving value keeps its
	// latest timestamp even on ties. Explicit deletions restore affected
	// bucket times in a single pass after removing all selected credentials.
}

func addTokenStats(target *TokenStats, value TokenStats) {
	if target != nil {
		addNormalizedTokens(target, normaliseTokenStats(value))
	}
}

func addNormalizedTokens(target *TokenStats, value TokenStats) {
	target.InputTokens = saturatingAddInt64(target.InputTokens, value.InputTokens)
	target.OutputTokens = saturatingAddInt64(target.OutputTokens, value.OutputTokens)
	target.ReasoningTokens = saturatingAddInt64(target.ReasoningTokens, value.ReasoningTokens)
	target.CachedTokens = saturatingAddInt64(target.CachedTokens, value.CachedTokens)
	target.CacheCreationTokens = saturatingAddInt64(target.CacheCreationTokens, value.CacheCreationTokens)
	target.TotalTokens = saturatingAddInt64(target.TotalTokens, value.TotalTokens)
}

func subtractTokenStats(target *TokenStats, value TokenStats) {
	if target != nil {
		subtractNormalizedTokens(target, normaliseTokenStats(value))
	}
}

func subtractNormalizedTokens(target *TokenStats, value TokenStats) {
	target.InputTokens = subtractNonNegativeInt64(target.InputTokens, value.InputTokens)
	target.OutputTokens = subtractNonNegativeInt64(target.OutputTokens, value.OutputTokens)
	target.ReasoningTokens = subtractNonNegativeInt64(target.ReasoningTokens, value.ReasoningTokens)
	target.CachedTokens = subtractNonNegativeInt64(target.CachedTokens, value.CachedTokens)
	target.CacheCreationTokens = subtractNonNegativeInt64(target.CacheCreationTokens, value.CacheCreationTokens)
	target.TotalTokens = subtractNonNegativeInt64(target.TotalTokens, value.TotalTokens)
}

func hasCostBreakdown(tokens TokenStats) bool {
	if tokens.TotalTokens <= 0 {
		return true
	}
	return tokens.InputTokens > 0 || tokens.OutputTokens > 0 || tokens.CachedTokens > 0
}

func nonCachedInputTokens(tokens TokenStats) int64 {
	input := nonNegativeInt64(tokens.InputTokens)
	cached := nonNegativeInt64(tokens.CachedTokens)
	if cached >= input {
		return 0
	}
	return input - cached
}

func (b *usageAggregateBucket) add(apiName, modelName string, detail RequestDetail) {
	b.addMeasured(apiName, modelName, &detail, detail.performance())
}

func (b *usageAggregateBucket) addMeasured(apiName, modelName string, detail *RequestDetail, timing performanceTotals) {
	if b == nil {
		return
	}
	apiName = strings.TrimSpace(apiName)
	if apiName == "" {
		apiName = "unknown"
	}
	modelName = strings.TrimSpace(modelName)
	if modelName == "" {
		modelName = "unknown"
	}
	b.Total.addMeasured(detail, timing)
	b.failures.add(modelName, detail, 1)
	ensureAggregate(b.APIs, apiName).addMeasured(detail, timing)
	ensureAggregate(b.Models, modelName).addMeasured(detail, timing)
	ensureNestedAggregate(b.APIModels, apiName, modelName).addMeasured(detail, timing)

	authIndex := strings.TrimSpace(detail.AuthIndex)
	if authIndex == "" {
		authIndex = "unknown"
	}
	ensureAggregate(b.Auths, authIndex).addMeasured(detail, timing)
	ensureNestedAggregate(b.AuthModels, authIndex, modelName).addMeasured(detail, timing)
	source := strings.TrimSpace(detail.Source)
	if source == "" {
		source = "unknown"
	}
	ensureAggregate(b.Sources, source).addMeasured(detail, timing)
	ensureNestedAggregate(b.AuthSources, authIndex, source).addMeasured(detail, timing)
	if detail.internalID != 0 {
		b.detailIDs = append(b.detailIDs, detail.internalID)
	}
}

func (b *usageAggregateBucket) merge(other *usageAggregateBucket) {
	if b == nil || other == nil {
		return
	}
	b.Total.merge(other.Total)
	mergeAggregateMap(b.APIs, other.APIs)
	mergeAggregateMap(b.Models, other.Models)
	mergeNestedAggregateMap(b.APIModels, other.APIModels)
	mergeAggregateMap(b.Auths, other.Auths)
	mergeNestedAggregateMap(b.AuthModels, other.AuthModels)
	mergeNestedAggregateMap(b.AuthSources, other.AuthSources)
	mergeAggregateMap(b.Sources, other.Sources)
}

func (b *usageAggregateBucket) remove(apiName, modelName string, detail RequestDetail) {
	if b == nil {
		return
	}
	apiName = strings.TrimSpace(apiName)
	if apiName == "" {
		apiName = "unknown"
	}
	modelName = strings.TrimSpace(modelName)
	if modelName == "" {
		modelName = "unknown"
	}
	if b.billing != nil || b.missingTier != nil {
		b.removeBilling(apiName, modelName, &detail)
	}
	timing := detail.performance()
	b.Total.removeMeasured(&detail, timing)
	b.failures.add(modelName, &detail, -1)
	removeAggregateDetail(b.APIs, apiName, &detail, timing)
	removeAggregateDetail(b.Models, modelName, &detail, timing)
	removeNestedAggregateDetail(b.APIModels, apiName, modelName, &detail, timing)
	authIndex := strings.TrimSpace(detail.AuthIndex)
	if authIndex == "" {
		authIndex = "unknown"
	}
	removeAggregateDetail(b.Auths, authIndex, &detail, timing)
	removeNestedAggregateDetail(b.AuthModels, authIndex, modelName, &detail, timing)
	source := strings.TrimSpace(detail.Source)
	if source == "" {
		source = "unknown"
	}
	removeAggregateDetail(b.Sources, source, &detail, timing)
	removeNestedAggregateDetail(b.AuthSources, authIndex, source, &detail, timing)
}

func removeAggregateDetail(values map[string]*aggregateStats, key string, detail *RequestDetail, timing performanceTotals) {
	value := values[key]
	if value == nil {
		return
	}
	value.removeMeasured(detail, timing)
	if value.empty() {
		delete(values, key)
	}
}

func removeNestedAggregateDetail(values map[string]map[string]*aggregateStats, first, second string, detail *RequestDetail, timing performanceTotals) {
	nested := values[first]
	if nested == nil {
		return
	}
	removeAggregateDetail(nested, second, detail, timing)
	if len(nested) == 0 {
		delete(values, first)
	}
}

func (a *aggregateStats) empty() bool {
	return a == nil || a.DetailCount == 0
}

func ensureAggregate(values map[string]*aggregateStats, key string) *aggregateStats {
	value := values[key]
	if value == nil {
		value = &aggregateStats{}
		values[key] = value
	}
	return value
}

func ensureNestedAggregate(values map[string]map[string]*aggregateStats, first, second string) *aggregateStats {
	nested := values[first]
	if nested == nil {
		nested = make(map[string]*aggregateStats)
		values[first] = nested
	}
	return ensureAggregate(nested, second)
}

func mergeAggregateMap(target, source map[string]*aggregateStats) {
	for key, value := range source {
		if value != nil {
			ensureAggregate(target, key).merge(*value)
		}
	}
}

func mergeNestedAggregateMap(target, source map[string]map[string]*aggregateStats) {
	for first, values := range source {
		for second, value := range values {
			if value != nil {
				ensureNestedAggregate(target, first, second).merge(*value)
			}
		}
	}
}

func (s *retainedWindow) updateRealtimeAggregatesLocked(apiName, modelName string, detail *RequestDetail, timing performanceTotals, now time.Time) {
	addTokenStats(&s.tokens, detail.Tokens)
	ensureAggregate(s.models, modelName).addMeasured(detail, timing)
	source := strings.TrimSpace(detail.Source)
	if source == "" {
		source = "unknown"
	}
	ensureAggregate(s.sources, source).addMeasured(detail, timing)
	// Classify once for the credential's lifetime aggregate and every time
	// resolution. updateAuthStats has already installed this model's totals.
	tier := requestBilling(modelName, detail)
	if tier.Tier != standardTier {
		if auth := s.auths[strings.TrimSpace(detail.AuthIndex)]; auth != nil {
			model := auth.Models[modelName]
			if tier.Tier == unknownTier {
				model.missingTier++
			} else {
				model.billing.add(tier)
			}
		}
	}
	s.timeline.addLocked(apiName, modelName, detail, timing, tier, now)
}

func (s *usageTimeline) addLocked(apiName, modelName string, detail *RequestDetail, timing performanceTotals, tier billingPart, now time.Time) {
	if s.oldestAt.IsZero() || detail.Timestamp.Before(s.oldestAt) {
		s.oldestAt = detail.Timestamp
	}
	if s.newestAt.IsZero() || detail.Timestamp.After(s.newestAt) {
		s.newestAt = detail.Timestamp
	}

	recordTimeBucketLocked(s.days, 24*time.Hour, apiName, modelName, detail, timing, tier)
	minuteCutoff := now.Add(-usageMinuteRetention).UTC().Truncate(time.Minute)
	withinFutureTolerance := !detail.Timestamp.After(now.Add(usageFutureTolerance))
	if !withinFutureTolerance {
		if s.dayOnlyFutureOldest.IsZero() || detail.Timestamp.Before(s.dayOnlyFutureOldest) {
			s.dayOnlyFutureOldest = detail.Timestamp
		}
		if s.dayOnlyFutureNewest.IsZero() || detail.Timestamp.After(s.dayOnlyFutureNewest) {
			s.dayOnlyFutureNewest = detail.Timestamp
		}
	}
	if withinFutureTolerance && !detail.Timestamp.UTC().Truncate(time.Minute).Before(minuteCutoff) {
		recordTimeBucketLocked(s.minutes, time.Minute, apiName, modelName, detail, timing, tier)
	}
	hourCutoff := now.Add(-usageHourRetention).UTC().Truncate(time.Hour)
	if withinFutureTolerance && !detail.Timestamp.UTC().Truncate(time.Hour).Before(hourCutoff) {
		recordTimeBucketLocked(s.hours, time.Hour, apiName, modelName, detail, timing, tier)
	}
}

func recordTimeBucketLocked(values map[int64]*usageAggregateBucket, step time.Duration, apiName, modelName string, detail *RequestDetail, timing performanceTotals, tier billingPart) {
	key := truncateAggregateTime(detail.Timestamp, step).Unix()
	bucket := values[key]
	if bucket == nil {
		bucket = newUsageAggregateBucket()
		values[key] = bucket
	}
	bucket.addMeasured(apiName, modelName, detail, timing)
	if tier.Tier != standardTier {
		key := archiveSeries{apiName, modelName, strings.TrimSpace(detail.AuthIndex)}
		if tier.Tier == unknownTier {
			if bucket.missingTier == nil {
				bucket.missingTier = make(map[archiveSeries]uint32)
			}
			bucket.missingTier[key]++
		} else {
			bucket.billing.add(billingKey{key, tier.Tier}, tier.billingBases)
		}
	}
}

func (s *usageTimeline) pruneLocked(now time.Time) {
	minuteKey := now.UTC().Truncate(time.Minute).Unix()
	if s.lastPrunedMinute == minuteKey {
		return
	}
	s.lastPrunedMinute = minuteKey
	minuteCutoff := now.Add(-usageMinuteRetention).UTC().Truncate(time.Minute).Unix()
	for key := range s.minutes {
		if key < minuteCutoff {
			delete(s.minutes, key)
		}
	}
	hourCutoff := now.Add(-usageHourRetention).UTC().Truncate(time.Hour).Unix()
	for key := range s.hours {
		if key < hourCutoff {
			delete(s.hours, key)
		}
	}
}

// lockAggregatesForRead leaves the read lock held with a sorted index. An
// out-of-order completion may arrive between sorting and reacquiring the lock.
// The common case (clean, already pruned this minute) needs no writer lock.
func (s *RequestStatistics) lockAggregatesForRead(now time.Time) {
	minute := now.UTC().Truncate(time.Minute).Unix()
	s.mu.RLock()
	if s.window.timeline.lastPrunedMinute == minute && !s.window.index.dirty {
		return
	}
	for {
		s.mu.RUnlock()
		s.mu.Lock()
		s.window.timeline.pruneLocked(now)
		s.window.index.sortLocked()
		s.mu.Unlock()
		s.mu.RLock()
		if !s.window.index.dirty {
			return
		}
	}
}

func localHourKey(t time.Time) legacyHourKey {
	start := t.Unix() - int64(t.Minute()*60+t.Second())
	return legacyHourKey{StartUnix: start, Day: t.Format("2006-01-02"), Hour: t.Hour()}
}

// Keep only counters. Partial local hours reuse the ordered detail index.
func (s *usageTimeline) updateLegacyHourBucketLocked(detail *RequestDetail) {
	key := localHourKey(detail.Timestamp)
	stats := s.legacyHours[key]
	if stats == nil {
		stats = &legacyHourStats{}
		s.legacyHours[key] = stats
	}
	stats.Rows++
	if detail.countsAsRequest() {
		stats.Requests = saturatingAddInt64(stats.Requests, 1)
	}
	stats.Tokens = saturatingAddInt64(stats.Tokens, nonNegativeInt64(detail.Tokens.TotalTokens))
}

func truncateAggregateTime(timestamp time.Time, step time.Duration) time.Time {
	timestamp = timestamp.UTC()
	if step == 24*time.Hour {
		return time.Date(timestamp.Year(), timestamp.Month(), timestamp.Day(), 0, 0, 0, 0, time.UTC)
	}
	return timestamp.Truncate(step)
}

func ceilAggregateTime(timestamp time.Time, step time.Duration) time.Time {
	truncated := truncateAggregateTime(timestamp, step)
	if timestamp.Equal(truncated) {
		return truncated
	}
	return truncated.Add(step)
}

func saturatingAddInt64(left, right int64) int64 {
	if right > 0 && left > math.MaxInt64-right {
		return math.MaxInt64
	}
	if right < 0 && left < math.MinInt64-right {
		return math.MinInt64
	}
	return left + right
}

func nonNegativeInt64(value int64) int64 {
	if value < 0 {
		return 0
	}
	return value
}

func subtractNonNegativeInt64(value, decrement int64) int64 {
	decrement = nonNegativeInt64(decrement)
	if decrement >= value {
		return 0
	}
	return value - decrement
}
