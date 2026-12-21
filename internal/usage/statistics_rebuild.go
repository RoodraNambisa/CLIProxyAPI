package usage

import (
	"time"
)

func (s *retainedWindow) restoreAffectedAggregateTimesLocked(
	affectedAPIs map[string]struct{}, affectedSeries map[usageSeriesKey]struct{}, affectedModels, affectedSources map[string]struct{},
	affectedMinuteBuckets, affectedHourBuckets, affectedDayBuckets map[int64]struct{},
) {
	s.restoreAffectedBucketTimesLocked(s.timeline.minutes, affectedMinuteBuckets)
	s.restoreAffectedBucketTimesLocked(s.timeline.hours, affectedHourBuckets)
	s.restoreAffectedBucketTimesLocked(s.timeline.days, affectedDayBuckets)
	for series := range affectedSeries {
		stats := s.apis[series.API]
		if stats == nil {
			continue
		}
		modelStatsValue := stats.Models[series.Model]
		if modelStatsValue == nil || !modelStatsValue.LastUsedAt.IsZero() {
			continue
		}
		for _, bucket := range s.timeline.days {
			if bucket == nil || bucket.APIModels[series.API] == nil {
				continue
			}
			if bucketAggregate := bucket.APIModels[series.API][series.Model]; bucketAggregate != nil {
				touchTime(&modelStatsValue.LastUsedAt, bucketAggregate.LastUsedAt)
			}
		}
	}
	for apiName := range affectedAPIs {
		stats := s.apis[apiName]
		if stats == nil {
			continue
		}
		stats.LastUsedAt = time.Time{}
		for _, modelStatsValue := range stats.Models {
			if modelStatsValue == nil {
				continue
			}
			touchTime(&stats.LastUsedAt, modelStatsValue.LastUsedAt)
		}
	}
	for modelName := range affectedModels {
		aggregate := s.models[modelName]
		if aggregate == nil || !aggregate.LastUsedAt.IsZero() {
			continue
		}
		for _, bucket := range s.timeline.days {
			if bucket == nil {
				continue
			}
			if bucketAggregate := bucket.Models[modelName]; bucketAggregate != nil {
				touchTime(&aggregate.LastUsedAt, bucketAggregate.LastUsedAt)
			}
		}
	}
	for source := range affectedSources {
		aggregate := s.sources[source]
		if aggregate == nil || !aggregate.LastUsedAt.IsZero() {
			continue
		}
		for _, bucket := range s.timeline.days {
			if bucket == nil {
				continue
			}
			if bucketAggregate := bucket.Sources[source]; bucketAggregate != nil {
				touchTime(&aggregate.LastUsedAt, bucketAggregate.LastUsedAt)
			}
		}
	}
}

func (s *retainedWindow) restoreAffectedBucketTimesLocked(buckets map[int64]*usageAggregateBucket, affected map[int64]struct{}) {
	for key := range affected {
		bucket := buckets[key]
		if bucket == nil {
			continue
		}
		resetUsageAggregateBucketTimes(bucket)
		kept := bucket.detailIDs[:0]
		for _, detailID := range bucket.detailIDs {
			detail, location, ok := s.detailForIDLocked(detailID)
			if ok {
				kept = append(kept, detailID)
				touchBucketTimeForDetail(bucket, location.API, location.Model, detail)
			}
		}
		clear(bucket.detailIDs[len(kept):])
		bucket.detailIDs = kept
	}
}

func resetUsageAggregateBucketTimes(bucket *usageAggregateBucket) {
	if bucket == nil {
		return
	}
	bucket.Total.LastUsedAt = time.Time{}
	resetAggregateMapTimes(bucket.APIs)
	resetAggregateMapTimes(bucket.Models)
	resetNestedAggregateMapTimes(bucket.APIModels)
	resetAggregateMapTimes(bucket.Auths)
	resetNestedAggregateMapTimes(bucket.AuthModels)
	resetAggregateMapTimes(bucket.Sources)
	resetNestedAggregateMapTimes(bucket.AuthSources)
}

func touchBucketTimeForDetail(bucket *usageAggregateBucket, apiName, modelName string, detail RequestDetail) {
	if bucket == nil {
		return
	}
	touchTime(&bucket.Total.LastUsedAt, detail.Timestamp)
	touchAggregateMapTime(bucket.APIs, apiName, detail.Timestamp)
	touchAggregateMapTime(bucket.Models, modelName, detail.Timestamp)
	touchNestedAggregateMapTime(bucket.APIModels, apiName, modelName, detail.Timestamp)
	authIndex := normalizeUsageDimension(detail.AuthIndex)
	touchAggregateMapTime(bucket.Auths, authIndex, detail.Timestamp)
	touchNestedAggregateMapTime(bucket.AuthModels, authIndex, modelName, detail.Timestamp)
	source := normalizeUsageDimension(detail.Source)
	touchAggregateMapTime(bucket.Sources, source, detail.Timestamp)
	touchNestedAggregateMapTime(bucket.AuthSources, authIndex, source, detail.Timestamp)
}

func (s *retainedWindow) restoreDetailRangeTimesLocked(restoreExtremes, restoreFutureExtremes bool) {
	if restoreExtremes {
		s.timeline.oldestAt = time.Time{}
		s.timeline.newestAt = time.Time{}
	}
	if restoreFutureExtremes {
		s.timeline.dayOnlyFutureOldest = time.Time{}
		s.timeline.dayOnlyFutureNewest = time.Time{}
	}
	if !restoreExtremes && !restoreFutureExtremes {
		return
	}
	if restoreExtremes {
		oldestKey, newestKey, ok := aggregateBucketKeyBounds(s.timeline.days, func(bucket *usageAggregateBucket) bool {
			return bucket != nil && !bucket.Total.LastUsedAt.IsZero()
		})
		if ok {
			s.scanBucketDetailTimesLocked(s.timeline.days[oldestKey], time.Time{}, &s.timeline.oldestAt, nil)
			s.scanBucketDetailTimesLocked(s.timeline.days[newestKey], time.Time{}, nil, &s.timeline.newestAt)
		}
	}
	if restoreFutureExtremes {
		cutoff := time.Now().UTC().Add(usageFutureTolerance)
		oldestKey, newestKey, ok := aggregateBucketKeyBounds(s.timeline.days, func(bucket *usageAggregateBucket) bool {
			return bucket != nil && bucket.Total.LastUsedAt.After(cutoff)
		})
		if ok {
			s.scanBucketDetailTimesLocked(s.timeline.days[oldestKey], cutoff, &s.timeline.dayOnlyFutureOldest, nil)
			s.scanBucketDetailTimesLocked(s.timeline.days[newestKey], cutoff, nil, &s.timeline.dayOnlyFutureNewest)
		}
	}
}

func aggregateBucketKeyBounds(buckets map[int64]*usageAggregateBucket, include func(*usageAggregateBucket) bool) (int64, int64, bool) {
	var oldest, newest int64
	found := false
	for key, bucket := range buckets {
		if !include(bucket) {
			continue
		}
		if !found || key < oldest {
			oldest = key
		}
		if !found || key > newest {
			newest = key
		}
		found = true
	}
	return oldest, newest, found
}

func (s *retainedWindow) scanBucketDetailTimesLocked(bucket *usageAggregateBucket, after time.Time, oldest, newest *time.Time) {
	if bucket == nil {
		return
	}
	for _, detailID := range bucket.detailIDs {
		detail, _, ok := s.detailForIDLocked(detailID)
		if !ok || (!after.IsZero() && !detail.Timestamp.After(after)) {
			continue
		}
		if oldest != nil && (oldest.IsZero() || detail.Timestamp.Before(*oldest)) {
			*oldest = detail.Timestamp
		}
		if newest != nil && (newest.IsZero() || detail.Timestamp.After(*newest)) {
			*newest = detail.Timestamp
		}
	}
}

func resetAggregateMapTimes(values map[string]*aggregateStats) {
	for _, value := range values {
		if value != nil {
			value.LastUsedAt = time.Time{}
		}
	}
}

func resetNestedAggregateMapTimes(values map[string]map[string]*aggregateStats) {
	for _, nested := range values {
		resetAggregateMapTimes(nested)
	}
}

func touchTime(target *time.Time, timestamp time.Time) {
	if target != nil && (target.IsZero() || timestamp.After(*target)) {
		*target = timestamp
	}
}

func touchAggregateMapTime(values map[string]*aggregateStats, key string, timestamp time.Time) {
	if value := values[key]; value != nil {
		touchTime(&value.LastUsedAt, timestamp)
	}
}

func touchNestedAggregateMapTime(values map[string]map[string]*aggregateStats, first, second string, timestamp time.Time) {
	if nested := values[first]; nested != nil {
		touchAggregateMapTime(nested, second, timestamp)
	}
}

func (s *usageTimeline) removeLegacyHourEntryLocked(detail RequestDetail) {
	key := localHourKey(detail.Timestamp)
	stats := s.legacyHours[key]
	if stats == nil {
		return
	}
	stats.Rows--
	if stats.Rows <= 0 {
		delete(s.legacyHours, key)
		return
	}
	if detail.countsAsRequest() {
		stats.Requests = subtractNonNegativeInt64(stats.Requests, 1)
	}
	stats.Tokens = subtractNonNegativeInt64(stats.Tokens, detail.Tokens.TotalTokens)
}

func (s *retainedWindow) removeFromTimeBucketLocked(buckets map[int64]*usageAggregateBucket, step time.Duration, apiName, modelName string, detail RequestDetail) {
	// Only the day index covers every retained row, including future ones.
	// Both retention and explicit deletion remove each row here once.
	if step == 24*time.Hour && (detail.APIFallback || !detail.countsAsRequest()) {
		s.apis[apiName].adjustCaller(&detail, -1)
	}
	key := truncateAggregateTime(detail.Timestamp, step).Unix()
	bucket := buckets[key]
	if bucket == nil {
		return
	}
	bucket.remove(apiName, modelName, detail)
	if bucket.Total.empty() {
		delete(buckets, key)
	}
}

func subtractUsageAggregate(totalRequests, successCount, failureCount, totalTokens *int64, tokens *TokenStats, detail *RequestDetail) TokenStats {
	if detail.countsAsRequest() {
		*totalRequests = subtractNonNegativeInt64(*totalRequests, 1)
		if detail.Failed {
			*failureCount = subtractNonNegativeInt64(*failureCount, 1)
		} else {
			*successCount = subtractNonNegativeInt64(*successCount, 1)
		}
	}
	*totalTokens = subtractNonNegativeInt64(*totalTokens, detail.Tokens.TotalTokens)
	normalized := normaliseTokenStats(detail.Tokens)
	subtractNormalizedTokens(tokens, normalized)
	return normalized
}

func (s *RequestStatistics) rebuildLocked() {
	s.memory.resetWindow()
	s.queries.resetLocked()
	s.window = newRetainedWindow(s.window.apis)
	now := time.Now().UTC()

	for apiName, stats := range s.window.apis {
		if stats == nil {
			delete(s.window.apis, apiName)
			continue
		}
		stats.TotalRequests = 0
		stats.fallbackRequests = 0
		stats.uncountedCallers = 0
		stats.SuccessCount = 0
		stats.FailureCount = 0
		stats.TotalTokens = 0
		stats.Timing = performanceTotals{}
		stats.Tokens = TokenStats{}
		stats.LastUsedAt = time.Time{}
		if stats.Models == nil {
			stats.Models = make(map[string]*modelStats)
		}
		for modelName, modelStatsValue := range stats.Models {
			if modelStatsValue == nil || len(modelStatsValue.Details) == 0 {
				delete(stats.Models, modelName)
				continue
			}
			modelStatsValue.TotalRequests = 0
			modelStatsValue.SuccessCount = 0
			modelStatsValue.FailureCount = 0
			modelStatsValue.TotalTokens = 0
			modelStatsValue.Timing = performanceTotals{}
			modelStatsValue.Tokens = TokenStats{}
			modelStatsValue.LastUsedAt = time.Time{}
			for idx, detail := range modelStatsValue.Details {
				detail.normalizeImportedEvidence()
				s.window.index.internDetailLocked(&detail)
				detail.Tokens = normaliseTokenStats(detail.Tokens)
				if detail.LatencyMs < 0 {
					detail.LatencyMs = 0
				}
				if detail.Timestamp.IsZero() {
					detail.Timestamp = time.Now()
				}
				detail.normalizeMedia(modelName, "")
				detail.internalID = s.window.index.allocateIDLocked()
				modelStatsValue.Details[idx] = detail

				s.window.aggregateDetailLocked(apiName, modelName, stats, modelStatsValue, &detail, now)
				s.window.index.internStringLocked(apiName)
				s.window.index.internStringLocked(modelName)
			}
		}
		if len(stats.Models) == 0 {
			delete(s.window.apis, apiName)
		}
	}
	s.window.rebuildDetailIndexLocked()
	s.restoreArchiveBoundsLocked()
	s.window.timeline.pruneLocked(now)
}
