package usage

import (
	"sort"
	"strings"
	"time"
)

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
		timeRange.From = s.window.timeline.oldestAt
	}
	if timeRange.To.IsZero() && !s.window.timeline.newestAt.IsZero() {
		timeRange.To = s.window.timeline.newestAt.Add(time.Nanosecond)
	}
	timeRange = clampUsageRangeToBounds(timeRange, s.window.timeline.oldestAt, s.window.timeline.newestAt)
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
