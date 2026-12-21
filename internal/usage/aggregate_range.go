package usage

import (
	"strings"
	"time"
)

func (s *usageTimeline) coversHistoryLocked(r TimeRange) bool {
	return r.IsZero() || !s.oldestAt.IsZero() && r.contains(s.oldestAt) && r.contains(s.newestAt)
}

func (s *RequestStatistics) aggregateRangeLocked(timeRange TimeRange) *usageAggregateBucket {
	var result *usageAggregateBucket
	if s.window.timeline.coversHistoryLocked(timeRange) {
		result = s.window.timeline.allTimeAggregateLocked()
		s.archive.visit(timeRange, result.addArchive)
		return result
	}
	result = newUsageAggregateBucket()
	s.archive.visit(timeRange, result.addArchive)
	if s.window.timeline.oldestAt.IsZero() || s.window.timeline.newestAt.IsZero() {
		return result
	}
	now := time.Now().UTC()
	buckets, step := s.window.timeline.bucketsForRangeLocked(timeRange, now)
	timeRange = clampUsageRangeToBucketBounds(timeRange, s.window.timeline.oldestAt, s.window.timeline.newestAt, step)
	if timeRange.From.IsZero() || timeRange.To.IsZero() || !timeRange.From.Before(timeRange.To) {
		return result
	}
	from := timeRange.From.UTC()
	to := timeRange.To.UTC()

	fullFrom := from
	if !from.IsZero() {
		fullFrom = ceilAggregateTime(from, step)
	}
	fullTo := to
	if !to.IsZero() {
		fullTo = truncateAggregateTime(to, step)
	}
	if !from.IsZero() && !to.IsZero() && !fullFrom.Before(fullTo) {
		s.window.addIndexedDetailsLocked(result, timeRange, nil)
		return result
	}

	if !from.IsZero() && from.Before(fullFrom) {
		edgeTo := fullFrom
		if !to.IsZero() && to.Before(edgeTo) {
			edgeTo = to
		}
		s.window.addIndexedDetailsLocked(result, TimeRange{From: from, To: edgeTo}, nil)
	}
	s.mergeAggregateBucketsLocked(result, buckets, fullFrom, fullTo, step)
	if !to.IsZero() && fullTo.Before(to) {
		edgeFrom := fullTo
		if !from.IsZero() && edgeFrom.Before(from) {
			edgeFrom = from
		}
		s.window.addIndexedDetailsLocked(result, TimeRange{From: edgeFrom, To: to}, nil)
	}
	return result
}

func (s *RequestStatistics) aggregateProjectedRangeLocked(timeRange TimeRange, projection usageAggregateProjection) *usageAggregateBucket {
	result := newUsageAggregateBucket()
	if projection.add == nil || projection.merge == nil {
		return result
	}
	if s.archive != nil && projection.archive != nil {
		var onPartial func(archiveSeries)
		if projection.trackAuthEdges {
			onPartial = func(k archiveSeries) {
				if k.Auth == "" {
					return
				}
				if result.partialAuths == nil {
					result.partialAuths = make(map[string]bool)
				}
				result.partialAuths[k.Auth] = true
				ensureAggregate(result.Auths, k.Auth)
			}
		}
		result.partial = s.archive.visitAuth(timeRange, projection.authIndex, onPartial, func(k archiveSeries, v *archiveValue) { projection.archive(result, k, v) })
	}
	if s.window.timeline.coversHistoryLocked(timeRange) {
		for _, bucket := range s.window.timeline.days {
			projection.merge(result, bucket)
		}
		return result
	}
	if s.window.timeline.oldestAt.IsZero() || s.window.timeline.newestAt.IsZero() {
		return result
	}
	now := time.Now().UTC()
	buckets, step := s.window.timeline.bucketsForRangeLocked(timeRange, now)
	timeRange = clampUsageRangeToBucketBounds(timeRange, s.window.timeline.oldestAt, s.window.timeline.newestAt, step)
	if timeRange.From.IsZero() || timeRange.To.IsZero() || !timeRange.From.Before(timeRange.To) {
		return result
	}
	from := timeRange.From.UTC()
	to := timeRange.To.UTC()
	fullFrom := ceilAggregateTime(from, step)
	fullTo := truncateAggregateTime(to, step)
	if !fullFrom.Before(fullTo) {
		s.window.addIndexedDetailsProjectedLocked(result, timeRange, projection)
		return result
	}
	if from.Before(fullFrom) {
		edgeTo := fullFrom
		if to.Before(edgeTo) {
			edgeTo = to
		}
		s.window.addIndexedDetailsProjectedLocked(result, TimeRange{From: from, To: edgeTo}, projection)
	}
	s.mergeAggregateBucketsProjectedLocked(result, buckets, fullFrom, fullTo, step, projection)
	if fullTo.Before(to) {
		edgeFrom := fullTo
		if edgeFrom.Before(from) {
			edgeFrom = from
		}
		s.window.addIndexedDetailsProjectedLocked(result, TimeRange{From: edgeFrom, To: to}, projection)
	}
	return result
}

func (s *RequestStatistics) mergeAggregateBucketsProjectedLocked(result *usageAggregateBucket, buckets map[int64]*usageAggregateBucket, from, to time.Time, step time.Duration, projection usageAggregateProjection) {
	if result == nil || !from.Before(to) {
		return
	}
	steps := int64(to.Sub(from) / step)
	if steps <= int64(len(buckets))+32 {
		for bucketTime := from; bucketTime.Before(to); bucketTime = bucketTime.Add(step) {
			projection.merge(result, buckets[bucketTime.Unix()])
		}
		return
	}
	for key, bucket := range buckets {
		bucketTime := time.Unix(key, 0).UTC()
		if bucketTime.Before(from) || !bucketTime.Before(to) {
			continue
		}
		projection.merge(result, bucket)
	}
}

func (s *retainedWindow) addIndexedDetailsProjectedLocked(target *usageAggregateBucket, timeRange TimeRange, projection usageAggregateProjection) {
	s.forEachIndexedDetailLocked(timeRange, func(apiName, modelName string, detail RequestDetail) {
		projection.add(target, apiName, modelName, detail)
	})
}

func summaryAggregateProjection(includeSources bool) usageAggregateProjection {
	return usageAggregateProjection{
		archive: func(target *usageAggregateBucket, k archiveSeries, v *archiveValue) {
			target.Total.merge(v.aggregateStats)
			ensureAggregate(target.APIs, k.API).merge(v.aggregateStats)
			ensureAggregate(target.Models, k.Model).merge(v.aggregateStats)
			ensureNestedAggregate(target.APIModels, k.API, k.Model).merge(v.aggregateStats)
		},
		add: func(target *usageAggregateBucket, apiName, modelName string, detail RequestDetail) {
			timing := detail.performance()
			target.Total.addMeasured(&detail, timing)
			ensureAggregate(target.APIs, apiName).addMeasured(&detail, timing)
			ensureAggregate(target.Models, modelName).addMeasured(&detail, timing)
			ensureNestedAggregate(target.APIModels, apiName, modelName).addMeasured(&detail, timing)
			if includeSources {
				source := strings.TrimSpace(detail.Source)
				if source == "" {
					source = "unknown"
				}
				ensureAggregate(target.Sources, source).addMeasured(&detail, timing)
			}
		},
		merge: func(target, source *usageAggregateBucket) {
			if target == nil || source == nil {
				return
			}
			target.Total.merge(source.Total)
			mergeAggregateMap(target.APIs, source.APIs)
			mergeAggregateMap(target.Models, source.Models)
			mergeNestedAggregateMap(target.APIModels, source.APIModels)
			if includeSources {
				mergeAggregateMap(target.Sources, source.Sources)
			}
		},
	}
}

func authAggregateProjection(selected string) usageAggregateProjection {
	return usageAggregateProjection{
		authIndex:      selected,
		trackAuthEdges: selected == "",
		archive: func(target *usageAggregateBucket, k archiveSeries, v *archiveValue) {
			if k.Auth == "" {
				return
			}
			ensureAggregate(target.Auths, k.Auth).merge(v.aggregateStats)
			ensureNestedAggregate(target.AuthModels, k.Auth, k.Model).merge(v.aggregateStats)
		},
		add: func(target *usageAggregateBucket, _ string, modelName string, detail RequestDetail) {
			authIndex := strings.TrimSpace(detail.AuthIndex)
			if authIndex == "" {
				authIndex = "unknown"
			}
			if selected != "" && selected != authIndex {
				return
			}
			timing := detail.performance()
			ensureAggregate(target.Auths, authIndex).addMeasured(&detail, timing)
			ensureNestedAggregate(target.AuthModels, authIndex, modelName).addMeasured(&detail, timing)
		},
		merge: func(target, source *usageAggregateBucket) {
			if target == nil || source == nil {
				return
			}
			if selected != "" {
				if stats := source.Auths[selected]; stats != nil {
					ensureAggregate(target.Auths, selected).merge(*stats)
					for model, item := range source.AuthModels[selected] {
						ensureNestedAggregate(target.AuthModels, selected, model).merge(*item)
					}
				}
				return
			}
			mergeAggregateMap(target.Auths, source.Auths)
			mergeNestedAggregateMap(target.AuthModels, source.AuthModels)
		},
	}
}

func sourceAggregateProjection() usageAggregateProjection {
	return usageAggregateProjection{
		add: func(target *usageAggregateBucket, _, _ string, detail RequestDetail) {
			source := strings.TrimSpace(detail.Source)
			if source == "" {
				source = "unknown"
			}
			ensureAggregate(target.Sources, source).addDetail(detail)
		},
		merge: func(target, source *usageAggregateBucket) {
			if target != nil && source != nil {
				mergeAggregateMap(target.Sources, source.Sources)
			}
		},
	}
}

func (s *RequestStatistics) mergeAggregateBucketsLocked(result *usageAggregateBucket, buckets map[int64]*usageAggregateBucket, from, to time.Time, step time.Duration) {
	if result == nil || !from.Before(to) {
		return
	}
	steps := int64(to.Sub(from) / step)
	if steps <= int64(len(buckets))+32 {
		for bucketTime := from; bucketTime.Before(to); bucketTime = bucketTime.Add(step) {
			result.merge(buckets[bucketTime.Unix()])
		}
		return
	}
	for key, bucket := range buckets {
		bucketTime := time.Unix(key, 0).UTC()
		if bucketTime.Before(from) || !bucketTime.Before(to) {
			continue
		}
		result.merge(bucket)
	}
}

func clampUsageRangeToBucketBounds(timeRange TimeRange, oldest, newest time.Time, step time.Duration) TimeRange {
	if oldest.IsZero() || newest.IsZero() || newest.Before(oldest) {
		return TimeRange{}
	}
	result := timeRange
	lowerBound := truncateAggregateTime(oldest, step)
	upperBound := truncateAggregateTime(newest, step).Add(step)
	if result.From.IsZero() || result.From.Before(lowerBound) {
		result.From = lowerBound
	}
	if result.To.IsZero() || result.To.After(upperBound) {
		result.To = upperBound
	}
	if !result.From.Before(result.To) {
		return TimeRange{}
	}
	return result
}

func (s *usageTimeline) bucketsForRangeLocked(timeRange TimeRange, now time.Time) (map[int64]*usageAggregateBucket, time.Duration) {
	actualFrom := timeRange.From
	if actualFrom.IsZero() || actualFrom.Before(s.oldestAt) {
		actualFrom = s.oldestAt
	}
	actualTo := timeRange.To
	newestExclusive := s.newestAt.Add(time.Nanosecond)
	if actualTo.IsZero() || actualTo.After(newestExclusive) {
		actualTo = newestExclusive
	}
	intersectsDayOnlyFuture := !s.dayOnlyFutureOldest.IsZero() &&
		actualTo.After(s.dayOnlyFutureOldest) &&
		!actualFrom.After(s.dayOnlyFutureNewest)
	if actualTo.After(now.Add(usageFutureTolerance)) || intersectsDayOnlyFuture {
		return s.days, 24 * time.Hour
	}
	from := timeRange.From.UTC()
	if !from.IsZero() && !from.Before(now.Add(-usageMinuteRetention).Truncate(time.Minute)) {
		return s.minutes, time.Minute
	}
	if !from.IsZero() && !from.Before(now.Add(-usageHourRetention).Truncate(time.Hour)) {
		return s.hours, time.Hour
	}
	return s.days, 24 * time.Hour
}

func (s *retainedWindow) addIndexedDetailsLocked(target *usageAggregateBucket, timeRange TimeRange, include func(string, string, RequestDetail) bool) {
	s.forEachIndexedDetailLocked(timeRange, func(apiName, modelName string, detail RequestDetail) {
		if include == nil || include(apiName, modelName, detail) {
			target.add(apiName, modelName, detail)
		}
	})
}

func (s *usageTimeline) allTimeAggregateLocked() *usageAggregateBucket {
	result := newUsageAggregateBucket()
	for _, bucket := range s.days {
		result.merge(bucket)
	}
	return result
}
