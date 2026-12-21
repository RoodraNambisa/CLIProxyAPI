package usage

import (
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
		result = summarySnapshotFromAggregate(s.history.version, s.aggregateProjectedRangeLocked(TimeRange{}, summaryAggregateProjection(includeSources)), includeSources)
	}
	result.RequestsByDay = cloneStringIntMap(s.window.timeline.requestsByDay)
	result.RequestsByHour = cloneHourIntMap(s.window.timeline.requestsByHour)
	result.TokensByDay = cloneStringIntMap(s.window.timeline.tokensByDay)
	result.TokensByHour = cloneHourIntMap(s.window.timeline.tokensByHour)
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
	result = summarySnapshotFromAggregate(s.history.version, s.aggregateProjectedRangeLocked(timeRange, summaryAggregateProjection(includeSources)), includeSources)
	s.window.fillLegacyRangeMapsLocked(&result, timeRange)
	s.addArchiveCalendarLocked(&result, timeRange)
	s.mu.RUnlock()
	return result
}

func (s *retainedWindow) fillLegacyRangeMapsLocked(result *SummarySnapshot, timeRange TimeRange) {
	if result == nil || s.timeline.oldestAt.IsZero() || s.timeline.newestAt.IsZero() {
		return
	}
	if (timeRange.From.IsZero() || !timeRange.From.After(s.timeline.oldestAt)) &&
		(timeRange.To.IsZero() || timeRange.To.After(s.timeline.newestAt)) {
		result.RequestsByDay = cloneStringIntMap(s.timeline.requestsByDay)
		result.RequestsByHour = cloneHourIntMap(s.timeline.requestsByHour)
		result.TokensByDay = cloneStringIntMap(s.timeline.tokensByDay)
		result.TokensByHour = cloneHourIntMap(s.timeline.tokensByHour)
		return
	}
	effective := clampUsageRangeToBounds(timeRange, s.timeline.oldestAt, s.timeline.newestAt)
	if effective.From.IsZero() || effective.To.IsZero() || !effective.From.Before(effective.To) {
		return
	}
	var partial bool
	for key, stats := range s.timeline.legacyHours {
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
	result := newSummarySnapshot(s.history.version)
	result.TotalRequests = s.window.totalRequests
	result.SuccessCount = s.window.successCount
	result.FailureCount = s.window.failureCount
	result.TotalTokens = s.window.totalTokens
	result.Tokens = s.window.tokens
	var totals performanceTotals
	for apiName, stats := range s.window.apis {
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
	for modelName, stats := range s.window.models {
		if stats != nil {
			result.Models[modelName] = modelSummarySnapshotFromAggregate(stats)
		}
	}
	if includeSources {
		for source, stats := range s.window.sources {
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

func usageTimePointer(value time.Time) *time.Time {
	if value.IsZero() {
		return nil
	}
	result := value.UTC()
	return &result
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
