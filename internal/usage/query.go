package usage

import (
	"context"
	"sort"
	"strings"
	"time"
)

const (
	DefaultDetailsLimit = 200
	MaxDetailsLimit     = 1000

	SortByCreatedAt = "created_at"
	SortByTokens    = "tokens"
	SortByModel     = "model"
	SortByAPI       = "api"
	SortByAuthIndex = "auth_index"

	SortOrderDesc = "desc"
	SortOrderAsc  = "asc"

	BucketMinute = "minute"
	Bucket15Min  = "15m"
	BucketHour   = "hour"
	BucketDay    = "day"

	GroupByAPI       = "api"
	GroupByNone      = "none"
	GroupByModel     = "model"
	GroupByAuthIndex = "auth_index"
	GroupBySource    = "source"
	GroupByFailed    = "failed"
)

// TimeRange limits usage queries by request timestamp.
type TimeRange struct {
	From time.Time
	To   time.Time
}

// IsZero reports whether the range has no lower or upper bound.
func (r TimeRange) IsZero() bool {
	return r.From.IsZero() && r.To.IsZero()
}

func (r TimeRange) contains(timestamp time.Time) bool {
	if !r.From.IsZero() && timestamp.Before(r.From) {
		return false
	}
	if !r.To.IsZero() && !timestamp.Before(r.To) {
		return false
	}
	return true
}

// MetaSnapshot is the smallest usage statistics view for change detection.
type MetaSnapshot struct {
	Version       uint64     `json:"version"`
	Enabled       bool       `json:"enabled"`
	Available     bool       `json:"available"`
	AsOf          time.Time  `json:"as_of"`
	OldestAt      *time.Time `json:"oldest_at"`
	NewestAt      *time.Time `json:"newest_at"`
	TotalRequests int64      `json:"total_requests"`
	SuccessCount  int64      `json:"success_count"`
	FailureCount  int64      `json:"failure_count"`
	TotalTokens   int64      `json:"total_tokens"`
}

// SummarySnapshot mirrors StatisticsSnapshot without per-request details.
type SummarySnapshot struct {
	Truncated     bool               `json:"truncated,omitempty"`
	Performance   PerformanceSummary `json:"performance,omitzero"`
	Version       uint64             `json:"version"`
	TotalRequests int64              `json:"total_requests"`
	SuccessCount  int64              `json:"success_count"`
	FailureCount  int64              `json:"failure_count"`
	TotalTokens   int64              `json:"total_tokens"`
	Tokens        TokenStats         `json:"tokens"`

	APIs    map[string]APISummarySnapshot   `json:"apis"`
	Models  map[string]ModelSummarySnapshot `json:"models"`
	Sources map[string]ModelSummarySnapshot `json:"sources"`

	RequestsByDay  map[string]int64 `json:"requests_by_day"`
	RequestsByHour map[string]int64 `json:"requests_by_hour"`
	TokensByDay    map[string]int64 `json:"tokens_by_day"`
	TokensByHour   map[string]int64 `json:"tokens_by_hour"`
}

// APISummarySnapshot summarises metrics for a single API without details.
type APISummarySnapshot struct {
	Performance   PerformanceSummary              `json:"performance,omitzero"`
	TotalRequests int64                           `json:"total_requests"`
	SuccessCount  int64                           `json:"success_count"`
	FailureCount  int64                           `json:"failure_count"`
	TotalTokens   int64                           `json:"total_tokens"`
	Tokens        TokenStats                      `json:"tokens"`
	LastUsedAt    *time.Time                      `json:"last_used_at"`
	Models        map[string]ModelSummarySnapshot `json:"models"`
}

// ModelSummarySnapshot summarises metrics for a model without details.
type ModelSummarySnapshot struct {
	Performance   PerformanceSummary `json:"performance,omitzero"`
	TotalRequests int64              `json:"total_requests"`
	SuccessCount  int64              `json:"success_count"`
	FailureCount  int64              `json:"failure_count"`
	TotalTokens   int64              `json:"total_tokens"`
	Tokens        TokenStats         `json:"tokens"`
	LastUsedAt    *time.Time         `json:"last_used_at"`
}

// AuthUsageSnapshot summarises metrics for a single auth credential.
type AuthUsageSnapshot struct {
	Truncated     bool               `json:"truncated,omitempty"`
	Performance   PerformanceSummary `json:"performance,omitzero"`
	AuthIndex     string             `json:"auth_index"`
	TotalRequests int64              `json:"total_requests"`
	SuccessCount  int64              `json:"success_count"`
	FailureCount  int64              `json:"failure_count"`
	TotalTokens   int64              `json:"total_tokens"`
	Tokens        TokenStats         `json:"tokens"`
	LastUsedAt    *time.Time         `json:"last_used_at"`
	ModelCount    int                `json:"model_count"`
}

// AuthModelUsageSnapshot summarises one model under a single auth credential.
type AuthModelUsageSnapshot struct {
	Performance   PerformanceSummary `json:"performance,omitzero"`
	Model         string             `json:"model"`
	TotalRequests int64              `json:"total_requests"`
	SuccessCount  int64              `json:"success_count"`
	FailureCount  int64              `json:"failure_count"`
	TotalTokens   int64              `json:"total_tokens"`
	Tokens        TokenStats         `json:"tokens"`
	LastUsedAt    *time.Time         `json:"last_used_at"`
}

// AuthUsageQuery filters auth usage summaries.
type AuthUsageQuery struct {
	TimeRange   TimeRange
	AuthIndexes []string
}

// SourceFacet summarises one usage source for remote filter suggestions.
type SourceFacet struct {
	Value         string     `json:"value"`
	TotalRequests int64      `json:"total_requests"`
	TotalTokens   int64      `json:"total_tokens"`
	LastUsedAt    *time.Time `json:"last_used_at"`
}

// DetailQuery filters usage request details.
type DetailQuery struct {
	// Snapshot requests a new paging boundary or resumes one from an earlier page.
	Snapshot              string
	ImageAggregationRole  string
	ImageAggregationBatch string
	ImageAggregationIndex *int
	ExecutionFilter       string
	// SessionID matches only the value stored under the collection policy.
	SessionID string `json:"-"`
	// RequestID matches the complete local CPA ID, independent of client and upstream IDs.
	RequestID string

	API       string
	Model     string
	AuthIndex string
	Source    string
	ClientIP  string
	// RequestPath matches a literal substring of the recorded downstream path.
	RequestPath string
	Failed      *bool
	TimeRange   TimeRange
	SortBy      string
	SortOrder   string
	Offset      int
	Limit       int
}

// FailureSummaryQuery filters the safe failure aggregation view.
type FailureSummaryQuery struct {
	API       string
	Model     string
	Source    string
	TimeRange TimeRange
}

// FailureDimensionCount is one value in a failure distribution.
type FailureDimensionCount struct {
	Value   string  `json:"value"`
	Count   int64   `json:"count"`
	Percent float64 `json:"percent"`
}

// FailureBoundarySummary counts where failed requests crossed execution boundaries.
type FailureBoundarySummary struct {
	CredentialSelected      int64 `json:"credential_selected"`
	UpstreamCommitted       int64 `json:"upstream_committed"`
	AuthRequestSlotConsumed int64 `json:"auth_request_slot_consumed"`
}

// FailureSummary is a safe aggregate view that never returns request bodies or credentials.
type FailureSummary struct {
	AsOf           time.Time               `json:"as_of"`
	Total          int64                   `json:"total"`
	Main           int64                   `json:"main"`
	Auxiliary      int64                   `json:"auxiliary"`
	Boundaries     FailureBoundarySummary  `json:"boundaries"`
	ByErrorCode    []FailureDimensionCount `json:"by_error_code"`
	ByFailureStage []FailureDimensionCount `json:"by_failure_stage"`
	ByModel        []FailureDimensionCount `json:"by_model"`
	BySource       []FailureDimensionCount `json:"by_source"`
	ByHour         []FailureDimensionCount `json:"by_hour"`
}

// DetailEntry is a request detail with its API and model keys.
type DetailEntry struct {
	MediaCost *MediaCost `json:"media_cost,omitempty"`
	TPS       *float64   `json:"tps"`
	API       string     `json:"api"`
	Model     string     `json:"model"`
	RequestDetail
}

// DetailPage is a filtered and paginated detail response.
type DetailPage struct {
	Snapshot                  string `json:"snapshot,omitempty"`
	RequestIDSupported        bool   `json:"request_id_supported"`
	RequestPathSupported      bool   `json:"request_path_supported"`
	ExecutionFiltersSupported bool   `json:"execution_filters_supported"`
	WebsocketFiltersSupported bool   `json:"websocket_filters_supported"`
	// Resolved by management after releasing the statistics lock. Runtime
	// names never enter the retained request history or its snapshots.
	AttemptAuthLabels map[string]string `json:"attempt_auth_labels,omitempty"`
	// The management writer can omit both aliases to encode metadata alone.
	// newDetailPage always uses non-nil slices, including for an empty page.
	Items        []DetailEntry `json:"items,omitzero"`
	Details      []DetailEntry `json:"details,omitzero"`
	Total        int           `json:"total"`
	Offset       int           `json:"offset"`
	Limit        int           `json:"limit"`
	NextOffset   int           `json:"next_offset,omitempty"`
	HasMore      bool          `json:"has_more"`
	TotalMatched int           `json:"total_matched"`
}

// SeriesQuery filters and groups time-series usage data.
type SeriesQuery struct {
	TimeRange TimeRange
	Bucket    string
	GroupBy   string
}

// SeriesResult is a flat list of time bucket aggregates.
type SeriesResult struct {
	Bucket    string        `json:"bucket"`
	GroupBy   string        `json:"group_by"`
	Truncated bool          `json:"truncated"`
	Items     []SeriesEntry `json:"items"`
}

// SeriesEntry is one grouped aggregate inside one time bucket.
type SeriesEntry struct {
	Bucket        time.Time  `json:"bucket"`
	Group         string     `json:"group"`
	TotalRequests int64      `json:"requests"`
	SuccessCount  int64      `json:"success_count"`
	FailureCount  int64      `json:"failure_count"`
	TotalTokens   int64      `json:"total_tokens"`
	Tokens        TokenStats `json:"tokens"`
}

// Meta returns a lightweight statistics metadata snapshot.
func (s *RequestStatistics) Meta() MetaSnapshot {
	now := time.Now().UTC()
	if s == nil {
		return MetaSnapshot{Enabled: StatisticsEnabled(), AsOf: now}
	}
	s.flushPending()
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.metaLocked(now)
}

// Summary returns aggregated usage statistics without request details.
func (s *RequestStatistics) Summary() SummarySnapshot {
	return s.summary(true)
}

// SummaryWithoutSources returns a compact summary for clients that load source
// facets independently.
func (s *RequestStatistics) SummaryWithoutSources() SummarySnapshot {
	return s.summary(false)
}

func (s *RequestStatistics) summary(includeSources bool) SummarySnapshot {
	result := newSummarySnapshot(0)
	if s == nil {
		return result
	}
	s.flushPending()
	s.lockAggregatesForRead(time.Now().UTC())
	defer s.mu.RUnlock()

	if s.archive == nil {
		result = s.summaryAllTimeLocked(includeSources)
	} else {
		result = summarySnapshotFromAggregate(s.changeCount, s.aggregateProjectedRangeLocked(TimeRange{}, summaryAggregateProjection(includeSources)), includeSources)
	}
	result.RequestsByDay = cloneStringIntMap(s.requestsByDay)
	result.RequestsByHour = cloneHourIntMap(s.requestsByHour)
	result.TokensByDay = cloneStringIntMap(s.tokensByDay)
	result.TokensByHour = cloneHourIntMap(s.tokensByHour)
	s.addArchiveCalendarLocked(&result, TimeRange{})
	return result
}

// SummaryForRange returns aggregated usage statistics within a time range.
func (s *RequestStatistics) SummaryForRange(timeRange TimeRange) SummarySnapshot {
	return s.summaryForRange(timeRange, true)
}

// SummaryForRangeWithoutSources returns a compact ranged summary for clients
// that load source facets independently.
func (s *RequestStatistics) SummaryForRangeWithoutSources(timeRange TimeRange) SummarySnapshot {
	return s.summaryForRange(timeRange, false)
}

func (s *RequestStatistics) summaryForRange(timeRange TimeRange, includeSources bool) SummarySnapshot {
	if timeRange.IsZero() {
		return s.summary(includeSources)
	}
	result := newSummarySnapshot(0)
	if s == nil {
		return result
	}
	s.flushPending()

	s.lockAggregatesForRead(time.Now().UTC())
	result = summarySnapshotFromAggregate(s.changeCount, s.aggregateProjectedRangeLocked(timeRange, summaryAggregateProjection(includeSources)), includeSources)
	s.fillLegacyRangeMapsLocked(&result, timeRange)
	s.addArchiveCalendarLocked(&result, timeRange)
	s.mu.RUnlock()
	return result
}

// SourceFacets returns filtered source suggestions without serialising the
// complete source map into the main usage summary.
func (s *RequestStatistics) SourceFacets(timeRange TimeRange, query string, limit int) ([]SourceFacet, int) {
	if s == nil {
		return []SourceFacet{}, 0
	}
	s.flushPending()
	query = strings.ToLower(strings.TrimSpace(query))
	if limit <= 0 {
		limit = 100
	}
	s.lockAggregatesForRead(time.Now().UTC())
	sources := s.sources
	if !timeRange.IsZero() {
		sources = s.aggregateProjectedRangeLocked(timeRange, sourceAggregateProjection()).Sources
	}
	items := make([]SourceFacet, 0, min(len(sources), limit))
	total := 0
	for source, stats := range sources {
		if stats == nil || (query != "" && !strings.Contains(strings.ToLower(source), query)) {
			continue
		}
		total++
		items = append(items, SourceFacet{
			Value:         source,
			TotalRequests: stats.TotalRequests,
			TotalTokens:   stats.TotalTokens,
			LastUsedAt:    usageTimePointer(stats.LastUsedAt),
		})
	}
	s.mu.RUnlock()
	sort.Slice(items, func(i, j int) bool {
		if items[i].TotalRequests != items[j].TotalRequests {
			return items[i].TotalRequests > items[j].TotalRequests
		}
		return items[i].Value < items[j].Value
	})
	if len(items) > limit {
		items = items[:limit]
	}
	return items, total
}

func (s *RequestStatistics) fillLegacyRangeMapsLocked(result *SummarySnapshot, timeRange TimeRange) {
	if result == nil || s.oldestAt.IsZero() || s.newestAt.IsZero() {
		return
	}
	if (timeRange.From.IsZero() || !timeRange.From.After(s.oldestAt)) &&
		(timeRange.To.IsZero() || timeRange.To.After(s.newestAt)) {
		result.RequestsByDay = cloneStringIntMap(s.requestsByDay)
		result.RequestsByHour = cloneHourIntMap(s.requestsByHour)
		result.TokensByDay = cloneStringIntMap(s.tokensByDay)
		result.TokensByHour = cloneHourIntMap(s.tokensByHour)
		return
	}
	effective := clampUsageRangeToBounds(timeRange, s.oldestAt, s.newestAt)
	if effective.From.IsZero() || effective.To.IsZero() || !effective.From.Before(effective.To) {
		return
	}
	var partial bool
	for key, stats := range s.legacyHourBuckets {
		if stats == nil {
			continue
		}
		bucketStart := time.Unix(key.StartUnix, 0)
		bucketEnd := bucketStart.Add(time.Hour)
		if !bucketStart.Before(effective.From) && !bucketEnd.After(effective.To) {
			addLegacyRangeStats(result, key.Day, key.Hour, stats.Requests, stats.Tokens)
			continue
		}
		if !bucketStart.Before(effective.To) || !bucketEnd.After(effective.From) {
			continue
		}
		partial = true
	}
	if !partial {
		return
	}
	// The first and last partial hours can overlap for a short range.
	edge := func(r TimeRange) {
		s.forEachIndexedDetailLocked(r, func(_, _ string, d RequestDetail) {
			start := time.Unix(d.Timestamp.Unix()-int64(d.Timestamp.Minute()*60+d.Timestamp.Second()), 0)
			if !start.Before(effective.From) && !start.Add(time.Hour).After(effective.To) {
				return
			}
			requests := int64(0)
			if d.countsAsRequest() {
				requests = 1
			}
			addLegacyRangeStats(result, d.Timestamp.Format("2006-01-02"), d.Timestamp.Hour(), requests, d.Tokens.TotalTokens)
		})
	}
	end := effective.From.Add(time.Hour)
	start := effective.To.Add(-time.Hour)
	if !end.Before(start) {
		edge(effective)
		return
	}
	edge(TimeRange{From: effective.From, To: end})
	edge(TimeRange{From: start, To: effective.To})
}

func addLegacyRangeStats(result *SummarySnapshot, day string, hour int, requests, tokens int64) {
	result.RequestsByDay[day] += requests
	result.RequestsByHour[formatHour(hour)] += requests
	result.TokensByDay[day] += tokens
	result.TokensByHour[formatHour(hour)] += tokens
}

func clampUsageRangeToBounds(timeRange TimeRange, oldest, newest time.Time) TimeRange {
	if oldest.IsZero() || newest.IsZero() || newest.Before(oldest) {
		return TimeRange{}
	}
	result := timeRange
	if result.From.IsZero() || result.From.Before(oldest) {
		result.From = oldest
	}
	newestExclusive := newest.Add(time.Nanosecond)
	if result.To.IsZero() || result.To.After(newestExclusive) {
		result.To = newestExclusive
	}
	if !result.From.Before(result.To) {
		return TimeRange{}
	}
	return result
}

// AuthSummaries returns usage summaries for auth indexes with recorded usage.
func (s *RequestStatistics) AuthSummaries() []AuthUsageSnapshot {
	if s == nil {
		return nil
	}
	s.flushPending()
	s.mu.RLock()
	out := s.authSummariesLocked(nil)
	s.mu.RUnlock()
	sortAuthSummaries(out)
	return out
}

// AuthSummariesForQuery returns usage summaries for auth indexes matching the query.
func (s *RequestStatistics) AuthSummariesForQuery(query AuthUsageQuery) []AuthUsageSnapshot {
	if s == nil {
		return nil
	}
	authSet := stringSet(query.AuthIndexes)
	if query.TimeRange.IsZero() && len(authSet) == 0 {
		return s.AuthSummaries()
	}
	s.flushPending()
	s.mu.RLock()
	if s.coversHistoryLocked(query.TimeRange) {
		out := s.authSummariesLocked(authSet)
		s.mu.RUnlock()
		sortAuthSummaries(out)
		return out
	}
	s.mu.RUnlock()
	s.lockAggregatesForRead(time.Now().UTC())
	aggregates := s.aggregateProjectedRangeLocked(query.TimeRange, authAggregateProjection(""))
	out := make([]AuthUsageSnapshot, 0, len(aggregates.Auths))
	for authIndex, stats := range aggregates.Auths {
		if stats == nil || authIndex == "unknown" {
			continue
		}
		if len(authSet) > 0 {
			if _, ok := authSet[authIndex]; !ok {
				continue
			}
		}
		item := authUsageSnapshotFromAggregate(authIndex, stats, aggregates.AuthModels[authIndex])
		item.Truncated = aggregates.partialAuths[authIndex]
		out = append(out, item)
	}
	s.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		return out[i].AuthIndex < out[j].AuthIndex
	})
	return out
}

// AuthSummary returns the usage summary for one auth index.
func (s *RequestStatistics) AuthSummary(authIndex string) (AuthUsageSnapshot, bool) {
	authIndex = strings.TrimSpace(authIndex)
	if s == nil || authIndex == "" {
		return AuthUsageSnapshot{}, false
	}
	s.flushPending()
	s.mu.RLock()
	defer s.mu.RUnlock()
	stats := s.combineAuthLocked(authIndex)
	if stats == nil {
		return AuthUsageSnapshot{}, false
	}
	return authUsageSnapshot(authIndex, stats), true
}

// AuthModelSummaries returns per-model usage summaries for one auth index.
func (s *RequestStatistics) AuthModelSummaries(authIndex string) ([]AuthModelUsageSnapshot, bool) {
	_, models, ok := s.AuthModelSummariesForRange(authIndex, TimeRange{})
	return models, ok
}

// AuthModelSummariesForRange reads the credential and its model breakdown at
// one revision. A ranged lookup projects just that credential out of buckets.
func (s *RequestStatistics) AuthModelSummariesForRange(authIndex string, r TimeRange) (AuthUsageSnapshot, []AuthModelUsageSnapshot, bool) {
	authIndex = strings.TrimSpace(authIndex)
	summary := AuthUsageSnapshot{AuthIndex: authIndex}
	if s == nil || authIndex == "" {
		return summary, nil, false
	}
	s.flushPending()
	if r.IsZero() {
		s.mu.RLock()
	} else {
		s.lockAggregatesForRead(time.Now().UTC())
	}
	defer s.mu.RUnlock()
	if !s.coversHistoryLocked(r) {
		bucket := s.aggregateProjectedRangeLocked(r, authAggregateProjection(authIndex))
		models := bucket.AuthModels[authIndex]
		summary = authUsageSnapshotFromAggregate(authIndex, bucket.Auths[authIndex], models)
		summary.Truncated = bucket.partial
		out := make([]AuthModelUsageSnapshot, 0, len(models))
		for name, m := range models {
			out = append(out, AuthModelUsageSnapshot{
				Model: name, Performance: m.Timing.summary(),
				TotalRequests: m.TotalRequests, SuccessCount: m.SuccessCount, FailureCount: m.FailureCount,
				TotalTokens: m.TotalTokens, Tokens: m.Tokens, LastUsedAt: usageTimePointer(m.LastUsedAt),
			})
		}
		sort.Slice(out, func(i, j int) bool { return out[i].Model < out[j].Model })
		return summary, out, len(out) > 0 || s.auths[authIndex] != nil || s.archive != nil && len(s.archive.byAuth[authIndex]) > 0
	}
	stats := s.combineAuthLocked(authIndex)
	if stats == nil {
		return summary, nil, false
	}
	out := make([]AuthModelUsageSnapshot, 0, len(stats.Models))
	for model, modelStatsValue := range stats.Models {
		if modelStatsValue == nil {
			continue
		}
		out = append(out, AuthModelUsageSnapshot{
			Performance:   modelStatsValue.Timing.summary(),
			Model:         model,
			TotalRequests: modelStatsValue.TotalRequests,
			SuccessCount:  modelStatsValue.SuccessCount,
			FailureCount:  modelStatsValue.FailureCount,
			TotalTokens:   modelStatsValue.TotalTokens,
			Tokens:        modelStatsValue.Tokens,
			LastUsedAt:    usageTimePointer(modelStatsValue.LastUsedAt),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Model < out[j].Model
	})
	return authUsageSnapshot(authIndex, stats), out, true
}

// Details returns filtered request details in reverse chronological order.
func (s *RequestStatistics) Details(query DetailQuery) DetailPage {
	page, _ := s.DetailsContext(context.Background(), query)
	return page
}

// FailureSummary returns failure-only aggregates for management diagnostics.
func (s *RequestStatistics) FailureSummary(query FailureSummaryQuery) FailureSummary {
	result, _ := s.FailureSummaryContext(context.Background(), query)
	return result
}

func incrementFailureDimension(target map[string]int64, value, fallback string) {
	value = strings.TrimSpace(value)
	if value == "" {
		value = fallback
	}
	target[value]++
}

func sortedFailureDimensionCounts(values map[string]int64, total int64) []FailureDimensionCount {
	out := make([]FailureDimensionCount, 0, len(values))
	for value, count := range values {
		percent := float64(0)
		if total > 0 {
			percent = float64(count) * 100 / float64(total)
		}
		out = append(out, FailureDimensionCount{Value: value, Count: count, Percent: percent})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count == out[j].Count {
			return out[i].Value < out[j].Value
		}
		return out[i].Count > out[j].Count
	})
	return out
}

// Series returns grouped time-series usage aggregates.
func (s *RequestStatistics) Series(query SeriesQuery) SeriesResult {
	query.Bucket = normalizeSeriesBucket(query.Bucket)
	query.GroupBy = normalizeSeriesGroupBy(query.GroupBy)
	result := SeriesResult{
		Bucket:  query.Bucket,
		GroupBy: query.GroupBy,
		Items:   []SeriesEntry{},
	}
	if s == nil {
		return result
	}
	s.flushPending()

	s.lockAggregatesForRead(time.Now().UTC())
	timeRange := query.TimeRange
	if timeRange.From.IsZero() {
		timeRange.From = s.oldestAt
	}
	if timeRange.To.IsZero() && !s.newestAt.IsZero() {
		timeRange.To = s.newestAt.Add(time.Nanosecond)
	}
	timeRange = clampUsageRangeToBounds(timeRange, s.oldestAt, s.newestAt)
	if timeRange.From.IsZero() || timeRange.To.IsZero() || !timeRange.From.Before(timeRange.To) {
		s.mu.RUnlock()
		return result
	}
	step := usageBucketDuration(query.Bucket)
	timeRange, result.Truncated = limitUsageRangeBuckets(timeRange, step, MaxUsageAnalyticsBuckets)
	for bucketStart := truncateAggregateTime(timeRange.From, step); bucketStart.Before(timeRange.To); bucketStart = bucketStart.Add(step) {
		bucketEnd := bucketStart.Add(step)
		interval := TimeRange{From: bucketStart, To: bucketEnd}
		if timeRange.From.After(interval.From) {
			interval.From = timeRange.From
		}
		if timeRange.To.Before(interval.To) {
			interval.To = timeRange.To
		}
		aggregate := s.aggregateRangeLocked(interval)
		if appendSeriesAggregate(&result.Items, bucketStart, query.GroupBy, aggregate, MaxUsageAnalyticsItems) {
			result.Truncated = true
			break
		}
	}
	s.mu.RUnlock()
	return result
}

func appendSeriesAggregate(items *[]SeriesEntry, bucket time.Time, groupBy string, aggregate *usageAggregateBucket, maxItems int) bool {
	if items == nil || aggregate == nil ||
		(aggregate.Total.TotalRequests == 0 && aggregate.Total.TotalTokens == 0) {
		return false
	}
	if groupBy == GroupByFailed {
		if aggregate.Total.FailureCount > 0 {
			if len(*items) >= maxItems {
				return true
			}
			*items = append(*items, SeriesEntry{
				Bucket:        bucket,
				Group:         "failed",
				TotalRequests: aggregate.Total.FailureCount,
				FailureCount:  aggregate.Total.FailureCount,
				TotalTokens:   aggregate.Total.FailureTokens.TotalTokens,
				Tokens:        aggregate.Total.FailureTokens,
			})
		}
		if aggregate.Total.SuccessCount > 0 {
			if len(*items) >= maxItems {
				return true
			}
			*items = append(*items, SeriesEntry{
				Bucket:        bucket,
				Group:         "success",
				TotalRequests: aggregate.Total.SuccessCount,
				SuccessCount:  aggregate.Total.SuccessCount,
				TotalTokens:   aggregate.Total.SuccessTokens.TotalTokens,
				Tokens:        aggregate.Total.SuccessTokens,
			})
		}
		return false
	}
	groups := aggregate.Models
	switch groupBy {
	case GroupByAPI:
		groups = aggregate.APIs
	case GroupByAuthIndex:
		groups = aggregate.Auths
	case GroupBySource:
		groups = aggregate.Sources
	}
	keys := make([]string, 0, len(groups))
	for group := range groups {
		keys = append(keys, group)
	}
	sort.Strings(keys)
	for _, group := range keys {
		stats := groups[group]
		if stats == nil || (stats.TotalRequests == 0 && stats.TotalTokens == 0) {
			continue
		}
		if len(*items) >= maxItems {
			return true
		}
		*items = append(*items, SeriesEntry{
			Bucket:        bucket,
			Group:         group,
			TotalRequests: stats.TotalRequests,
			SuccessCount:  stats.SuccessCount,
			FailureCount:  stats.FailureCount,
			TotalTokens:   stats.TotalTokens,
			Tokens:        stats.Tokens,
		})
	}
	return false
}

func usageBucketDuration(bucket string) time.Duration {
	switch bucket {
	case BucketMinute:
		return time.Minute
	case BucketDay:
		return 24 * time.Hour
	default:
		return time.Hour
	}
}

func authUsageSnapshot(authIndex string, stats *authStats) AuthUsageSnapshot {
	return AuthUsageSnapshot{
		Performance:   stats.Timing.summary(),
		AuthIndex:     authIndex,
		TotalRequests: stats.TotalRequests,
		SuccessCount:  stats.SuccessCount,
		FailureCount:  stats.FailureCount,
		TotalTokens:   stats.TotalTokens,
		Tokens:        stats.Tokens,
		LastUsedAt:    usageTimePointer(stats.LastUsedAt),
		ModelCount:    len(stats.Models),
	}
}

func detailMatchesQuery(detail *RequestDetail, query *DetailQuery) bool {
	if query.RequestID != "" && detail.RequestID != query.RequestID {
		return false
	}
	if query.SessionID != "" && detail.SessionID != query.SessionID {
		return false
	}
	if query.ExecutionFilter != "" && !detail.matchesExecutionFilter(query.ExecutionFilter) {
		return false
	}
	if query.ImageAggregationRole == "attempt" {
		if detail.ImageAggregation.Role != "attempt" {
			return false
		}
	} else if query.ImageAggregationRole == "delivery" && detail.ImageAggregation.Role == "attempt" {
		return false
	}
	if query.ImageAggregationBatch != "" && detail.ImageAggregation.BatchID != query.ImageAggregationBatch {
		return false
	}
	if query.ImageAggregationIndex != nil && detail.ImageAggregation.ImageIndex != *query.ImageAggregationIndex {
		return false
	}

	if query.RequestPath != "" && !strings.Contains(detail.RequestPath, query.RequestPath) {
		return false
	}
	if !query.TimeRange.contains(detail.Timestamp) {
		return false
	}
	if query.AuthIndex != "" && strings.TrimSpace(detail.AuthIndex) != query.AuthIndex {
		return false
	}
	if query.Source != "" && strings.TrimSpace(detail.Source) != query.Source {
		return false
	}
	if query.ClientIP != "" && strings.TrimSpace(detail.ClientIP) != query.ClientIP {
		return false
	}
	if query.Failed != nil && detail.Failed != *query.Failed {
		return false
	}
	return true
}

func newSummarySnapshot(version uint64) SummarySnapshot {
	return SummarySnapshot{
		Version:        version,
		APIs:           map[string]APISummarySnapshot{},
		Models:         map[string]ModelSummarySnapshot{},
		Sources:        map[string]ModelSummarySnapshot{},
		RequestsByDay:  map[string]int64{},
		RequestsByHour: map[string]int64{},
		TokensByDay:    map[string]int64{},
		TokensByHour:   map[string]int64{},
	}
}

func summarySnapshotFromAggregate(version uint64, aggregate *usageAggregateBucket, includeSources bool) SummarySnapshot {
	result := newSummarySnapshot(version)
	if aggregate == nil {
		return result
	}
	result.TotalRequests = aggregate.Total.TotalRequests
	result.SuccessCount = aggregate.Total.SuccessCount
	result.FailureCount = aggregate.Total.FailureCount
	result.TotalTokens = aggregate.Total.TotalTokens
	result.Tokens = aggregate.Total.Tokens
	result.Performance = aggregate.Total.Timing.summary()
	result.Truncated = aggregate.partial
	for apiName, stats := range aggregate.APIs {
		if stats == nil {
			continue
		}
		apiSnapshot := APISummarySnapshot{
			Performance:   stats.Timing.summary(),
			TotalRequests: stats.TotalRequests,
			SuccessCount:  stats.SuccessCount,
			FailureCount:  stats.FailureCount,
			TotalTokens:   stats.TotalTokens,
			Tokens:        stats.Tokens,
			LastUsedAt:    usageTimePointer(stats.LastUsedAt),
			Models:        map[string]ModelSummarySnapshot{},
		}
		for modelName, modelStatsValue := range aggregate.APIModels[apiName] {
			if modelStatsValue != nil {
				apiSnapshot.Models[modelName] = modelSummarySnapshotFromAggregate(modelStatsValue)
			}
		}
		result.APIs[apiName] = apiSnapshot
	}
	for modelName, stats := range aggregate.Models {
		if stats != nil {
			result.Models[modelName] = modelSummarySnapshotFromAggregate(stats)
		}
	}
	if includeSources {
		for source, stats := range aggregate.Sources {
			if stats != nil {
				result.Sources[source] = modelSummarySnapshotFromAggregate(stats)
			}
		}
	}
	return result
}

func (s *RequestStatistics) summaryAllTimeLocked(includeSources bool) SummarySnapshot {
	result := newSummarySnapshot(s.changeCount)
	result.TotalRequests = s.totalRequests
	result.SuccessCount = s.successCount
	result.FailureCount = s.failureCount
	result.TotalTokens = s.totalTokens
	result.Tokens = s.tokens
	var totals performanceTotals
	for apiName, stats := range s.apis {
		if stats == nil {
			continue
		}
		apiSnapshot := APISummarySnapshot{
			Performance:   stats.Timing.summary(),
			TotalRequests: stats.TotalRequests,
			SuccessCount:  stats.SuccessCount,
			FailureCount:  stats.FailureCount,
			TotalTokens:   stats.TotalTokens,
			Tokens:        stats.Tokens,
			LastUsedAt:    usageTimePointer(stats.LastUsedAt),
			Models:        make(map[string]ModelSummarySnapshot, len(stats.Models)),
		}
		totals.merge(stats.Timing)
		for modelName, modelStatsValue := range stats.Models {
			if modelStatsValue == nil {
				continue
			}
			apiSnapshot.Models[modelName] = ModelSummarySnapshot{
				Performance:   modelStatsValue.Timing.summary(),
				TotalRequests: modelStatsValue.TotalRequests,
				SuccessCount:  modelStatsValue.SuccessCount,
				FailureCount:  modelStatsValue.FailureCount,
				TotalTokens:   modelStatsValue.TotalTokens,
				Tokens:        modelStatsValue.Tokens,
				LastUsedAt:    usageTimePointer(modelStatsValue.LastUsedAt),
			}
		}
		result.APIs[apiName] = apiSnapshot
	}
	result.Performance = totals.summary()
	for modelName, stats := range s.models {
		if stats != nil {
			result.Models[modelName] = modelSummarySnapshotFromAggregate(stats)
		}
	}
	if includeSources {
		for source, stats := range s.sources {
			if stats != nil {
				result.Sources[source] = modelSummarySnapshotFromAggregate(stats)
			}
		}
	}
	return result
}

func modelSummarySnapshotFromAggregate(stats *aggregateStats) ModelSummarySnapshot {
	if stats == nil {
		return ModelSummarySnapshot{}
	}
	return ModelSummarySnapshot{
		Performance:   stats.Timing.summary(),
		TotalRequests: stats.TotalRequests,
		SuccessCount:  stats.SuccessCount,
		FailureCount:  stats.FailureCount,
		TotalTokens:   stats.TotalTokens,
		Tokens:        stats.Tokens,
		LastUsedAt:    usageTimePointer(stats.LastUsedAt),
	}
}

func authUsageSnapshotFromAggregate(authIndex string, stats *aggregateStats, models map[string]*aggregateStats) AuthUsageSnapshot {
	if stats == nil {
		return AuthUsageSnapshot{AuthIndex: authIndex}
	}
	return AuthUsageSnapshot{
		Performance:   stats.Timing.summary(),
		AuthIndex:     authIndex,
		TotalRequests: stats.TotalRequests,
		SuccessCount:  stats.SuccessCount,
		FailureCount:  stats.FailureCount,
		TotalTokens:   stats.TotalTokens,
		Tokens:        stats.Tokens,
		LastUsedAt:    usageTimePointer(stats.LastUsedAt),
		ModelCount:    len(models),
	}
}

func usageTimePointer(value time.Time) *time.Time {
	if value.IsZero() {
		return nil
	}
	result := value.UTC()
	return &result
}

func updateAuthStatsMap(auths map[string]*authStats, model string, detail RequestDetail) {
	if auths == nil {
		return
	}
	authIndex := strings.TrimSpace(detail.AuthIndex)
	if authIndex == "" {
		return
	}
	authStatsValue, ok := auths[authIndex]
	if !ok {
		authStatsValue = &authStats{Models: make(map[string]*authModelStats)}
		auths[authIndex] = authStatsValue
	}
	authStatsValue.Rows++
	timing := detail.performance()
	authStatsValue.Timing.merge(timing)
	updateUsageAggregate(
		&authStatsValue.TotalRequests,
		&authStatsValue.SuccessCount,
		&authStatsValue.FailureCount,
		&authStatsValue.TotalTokens,
		&authStatsValue.Tokens,
		&detail,
	)
	if authStatsValue.LastUsedAt.IsZero() || detail.Timestamp.After(authStatsValue.LastUsedAt) {
		authStatsValue.LastUsedAt = detail.Timestamp
	}

	model = strings.TrimSpace(model)
	if model == "" {
		model = "unknown"
	}
	modelStatsValue, ok := authStatsValue.Models[model]
	if !ok {
		modelStatsValue = &authModelStats{}
		authStatsValue.Models[model] = modelStatsValue
	}
	modelStatsValue.Rows++
	modelStatsValue.Timing.merge(timing)
	modelStatsValue.addDetail(detail)
	if modelStatsValue.LastUsedAt.IsZero() || detail.Timestamp.After(modelStatsValue.LastUsedAt) {
		modelStatsValue.LastUsedAt = detail.Timestamp
	}
}

func normalizeDetailQuery(query DetailQuery) DetailQuery {
	query.Offset = normalizeDetailsOffset(query.Offset)
	query.Limit = normalizeDetailsLimit(query.Limit)
	query.API = strings.TrimSpace(query.API)
	query.Model = strings.TrimSpace(query.Model)
	query.AuthIndex = strings.TrimSpace(query.AuthIndex)
	query.Source = strings.TrimSpace(query.Source)
	query.ClientIP = strings.TrimSpace(query.ClientIP)
	query.RequestPath = strings.TrimSpace(query.RequestPath)
	if query.ExecutionFilter == "all" {
		query.ExecutionFilter = ""
	}
	query.SortBy = normalizeDetailsSortBy(query.SortBy)
	query.SortOrder = normalizeDetailsSortOrder(query.SortOrder)
	return query
}

func normalizeDetailsOffset(offset int) int {
	if offset < 0 {
		return 0
	}
	return offset
}

func normalizeDetailsLimit(limit int) int {
	if limit <= 0 {
		return DefaultDetailsLimit
	}
	if limit > MaxDetailsLimit {
		return MaxDetailsLimit
	}
	return limit
}

func normalizeDetailsSortBy(sortBy string) string {
	switch strings.TrimSpace(sortBy) {
	case SortByTokens:
		return SortByTokens
	case SortByModel:
		return SortByModel
	case SortByAPI:
		return SortByAPI
	case SortByAuthIndex:
		return SortByAuthIndex
	default:
		return SortByCreatedAt
	}
}

func normalizeDetailsSortOrder(sortOrder string) string {
	if strings.TrimSpace(sortOrder) == SortOrderAsc {
		return SortOrderAsc
	}
	return SortOrderDesc
}

func sortDetailEntries(items []DetailEntry, sortBy, sortOrder string) {
	sort.Slice(items, func(i, j int) bool {
		cmp := compareDetailEntries(items[i], items[j], sortBy)
		if cmp == 0 {
			cmp = compareDetailEntries(items[i], items[j], SortByCreatedAt)
			if cmp == 0 {
				cmp = strings.Compare(items[i].API+"\x00"+items[i].Model+"\x00"+items[i].AuthIndex, items[j].API+"\x00"+items[j].Model+"\x00"+items[j].AuthIndex)
			}
		}
		if sortOrder == SortOrderAsc {
			return cmp < 0
		}
		return cmp > 0
	})
}

func compareDetailEntries(left, right DetailEntry, sortBy string) int {
	switch sortBy {
	case SortByTokens:
		return compareInt64(left.Tokens.TotalTokens, right.Tokens.TotalTokens)
	case SortByModel:
		return strings.Compare(left.Model, right.Model)
	case SortByAPI:
		return strings.Compare(left.API, right.API)
	case SortByAuthIndex:
		return strings.Compare(strings.TrimSpace(left.AuthIndex), strings.TrimSpace(right.AuthIndex))
	default:
		return left.Timestamp.Compare(right.Timestamp)
	}
}

func compareInt64(left, right int64) int {
	switch {
	case left < right:
		return -1
	case left > right:
		return 1
	default:
		return 0
	}
}

func newDetailPage(items []DetailEntry, total, offset, limit int) DetailPage {
	if items == nil {
		items = []DetailEntry{}
	}
	end := offset + len(items)
	hasMore := end < total
	nextOffset := 0
	if hasMore {
		nextOffset = end
	}
	return DetailPage{
		RequestIDSupported:        true,
		RequestPathSupported:      true,
		ExecutionFiltersSupported: true,
		WebsocketFiltersSupported: true,
		Items:                     items,
		Details:                   items,
		Total:                     total,
		Offset:                    offset,
		Limit:                     limit,
		NextOffset:                nextOffset,
		HasMore:                   hasMore,
		TotalMatched:              total,
	}
}

func normalizeSeriesBucket(bucket string) string {
	switch strings.TrimSpace(bucket) {
	case BucketMinute:
		return BucketMinute
	case BucketDay:
		return BucketDay
	default:
		return BucketHour
	}
}

func normalizeSeriesGroupBy(groupBy string) string {
	switch strings.TrimSpace(groupBy) {
	case GroupByAPI:
		return GroupByAPI
	case GroupByAuthIndex:
		return GroupByAuthIndex
	case GroupBySource:
		return GroupBySource
	case GroupByFailed:
		return GroupByFailed
	default:
		return GroupByModel
	}
}

func truncateUsageBucket(timestamp time.Time, bucket string) time.Time {
	timestamp = timestamp.UTC()
	switch bucket {
	case BucketMinute:
		return timestamp.Truncate(time.Minute)
	case BucketDay:
		return time.Date(timestamp.Year(), timestamp.Month(), timestamp.Day(), 0, 0, 0, 0, time.UTC)
	default:
		return timestamp.Truncate(time.Hour)
	}
}

func usageSeriesGroup(apiName, modelName string, detail RequestDetail, groupBy string) string {
	var group string
	switch groupBy {
	case GroupByAPI:
		group = apiName
	case GroupByAuthIndex:
		group = strings.TrimSpace(detail.AuthIndex)
	case GroupBySource:
		group = strings.TrimSpace(detail.Source)
	case GroupByFailed:
		if detail.Failed {
			return "failed"
		}
		return "success"
	default:
		group = modelName
	}
	if group == "" {
		return "unknown"
	}
	return group
}

func stringSet(values []string) map[string]struct{} {
	out := make(map[string]struct{}, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		out[value] = struct{}{}
	}
	return out
}

func cloneStringIntMap(values map[string]int64) map[string]int64 {
	if len(values) == 0 {
		return map[string]int64{}
	}
	out := make(map[string]int64, len(values))
	for key, value := range values {
		out[key] = value
	}
	return out
}

func cloneHourIntMap(values map[int]int64) map[string]int64 {
	if len(values) == 0 {
		return map[string]int64{}
	}
	out := make(map[string]int64, len(values))
	for hour, value := range values {
		out[formatHour(hour)] = value
	}
	return out
}
