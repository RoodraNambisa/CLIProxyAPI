package usage

import (
	"strings"
	"time"
)

// RemoveAuthIndexes removes request details belonging to the supplied auth
// indexes and updates only the affected series and aggregates.
func (s *RequestStatistics) RemoveAuthIndexes(indexes []string) int {
	if s == nil {
		return 0
	}
	indexSet := make(map[string]struct{}, len(indexes))
	for _, index := range indexes {
		index = strings.TrimSpace(index)
		if index != "" {
			indexSet[index] = struct{}{}
		}
	}
	if len(indexSet) == 0 {
		return 0
	}
	s.flushPending()

	s.mu.Lock()
	defer s.mu.Unlock()
	removed := s.removeAuthIndexesLocked(indexSet)
	if s.history.restoreRemovals != nil {
		for id := range indexSet {
			s.history.restoreRemovals[id] = struct{}{}
		}
	} else {
		s.history.generation++
	}
	if removed == 0 {
		return 0
	}
	s.history.changed()
	return removed
}

// PruneAuthIndexes removes request details whose auth index is no longer
// present in the valid set.
func (s *RequestStatistics) PruneAuthIndexes(valid map[string]struct{}) int {
	if s == nil {
		return 0
	}
	s.flushPending()

	s.mu.Lock()
	defer s.mu.Unlock()
	stale := make(map[string]struct{})
	for authIndex := range s.window.index.byAuth {
		if _, ok := valid[authIndex]; !ok {
			stale[authIndex] = struct{}{}
		}
	}
	if s.archive != nil {
		for index := range s.archive.byAuth {
			if _, ok := valid[index]; !ok {
				stale[index] = struct{}{}
			}
		}
	}
	removed := s.removeAuthIndexesLocked(stale)
	if removed == 0 {
		return 0
	}
	s.history.generation++
	s.history.changed()
	return removed
}

func (s *RequestStatistics) removeAuthIndexesLocked(indexSet map[string]struct{}) int {
	affectedAPIs := make(map[string]struct{})
	affectedSeries := make(map[usageSeriesKey]struct{})
	affectedModels := make(map[string]struct{})
	affectedSources := make(map[string]struct{})
	affectedMinuteBuckets := make(map[int64]struct{})
	affectedHourBuckets := make(map[int64]struct{})
	affectedDayBuckets := make(map[int64]struct{})
	removed := s.removeArchivedAuthsLocked(indexSet)
	extremeRemoved := removed > 0
	futureExtremeRemoved := removed > 0
	for authIndex := range indexSet {
		for _, detailID := range s.window.index.byAuth[authIndex] {
			detail, location, ok := s.window.detailForIDLocked(detailID)
			if !ok || normalizeUsageDimension(detail.AuthIndex) != authIndex {
				continue
			}
			stats := s.window.apis[location.API]
			modelStatsValue := stats.Models[location.Model]
			affectedAPIs[location.API] = struct{}{}
			affectedSeries[usageSeriesKey{API: location.API, Model: location.Model}] = struct{}{}
			affectedModels[location.Model] = struct{}{}
			source := normalizeUsageDimension(detail.Source)
			affectedSources[source] = struct{}{}
			affectedMinuteBuckets[truncateAggregateTime(detail.Timestamp, time.Minute).Unix()] = struct{}{}
			affectedHourBuckets[truncateAggregateTime(detail.Timestamp, time.Hour).Unix()] = struct{}{}
			affectedDayBuckets[truncateAggregateTime(detail.Timestamp, 24*time.Hour).Unix()] = struct{}{}
			if detail.Timestamp.Equal(s.window.timeline.oldestAt) || detail.Timestamp.Equal(s.window.timeline.newestAt) {
				extremeRemoved = true
			}
			if detail.Timestamp.Equal(s.window.timeline.dayOnlyFutureOldest) || detail.Timestamp.Equal(s.window.timeline.dayOnlyFutureNewest) {
				futureExtremeRemoved = true
			}
			s.window.unlinkTimeIDsLocked(&detail, location)
			s.window.removeDetailAggregatesLocked(location.API, location.Model, stats, modelStatsValue, detail, false)
			s.window.index.removeDetailAtLocked(modelStatsValue, location, detailID)
			if len(modelStatsValue.Details) == 0 {
				delete(stats.Models, location.Model)
			}
			if len(stats.Models) == 0 {
				delete(s.window.apis, location.API)
			}
			removed++
		}
	}
	if removed == 0 {
		return 0
	}
	for authIndex := range indexSet {
		delete(s.window.index.byAuth, authIndex)
		delete(s.window.auths, authIndex)
	}
	s.window.restoreAffectedAggregateTimesLocked(affectedAPIs, affectedSeries, affectedModels, affectedSources, affectedMinuteBuckets, affectedHourBuckets, affectedDayBuckets)
	if extremeRemoved || futureExtremeRemoved {
		s.window.restoreDetailRangeTimesLocked(extremeRemoved, futureExtremeRemoved)
	}
	s.window.index.compactLocked()
	s.maybeReleaseHistoryCapacityLocked()
	s.restoreArchiveBoundsLocked()
	s.queries.invalidateFailuresLocked()
	return removed
}

func (s *detailLookup) removeDetailAtLocked(modelStatsValue *modelStats, location usageDetailLocation, detailID uint64) {
	if modelStatsValue == nil || location.Offset >= uint32(len(modelStatsValue.Details)) {
		return
	}
	// A large batch is compacted before releasing the write lock.
	if s.tombstones < usageDetailCompactionThreshold {
		if row := &modelStatsValue.Details[location.Offset]; row.ImageAggregation.Role != "attempt" {
			s.removedDeliveries = append(s.removedDeliveries, row.Timestamp)
		}
	}
	s.dropRowLocked(modelStatsValue, location, detailID)
	s.tombstones++
}

func (s *detailLookup) dropRowLocked(modelStatsValue *modelStats, location usageDetailLocation, detailID uint64) {
	row := &modelStatsValue.Details[location.Offset]
	if row.RequestID != "" {
		key := requestIDBucket(row.RequestID)
		ids := s.unlinkIDLocked(s.byRequest[key], location, requestSlot, detailID)
		if len(ids) == 0 {
			delete(s.byRequest, key)
			if len(s.byRequest) == 0 {
				s.byRequest = nil
			}
		} else {
			s.byRequest[key] = ids
		}
	}
	s.releaseStringsLocked(location.API, location.Model, row)
	lastOffset := len(modelStatsValue.Details) - 1
	if int(location.Offset) != lastOffset {
		moved := modelStatsValue.Details[lastOffset]
		modelStatsValue.Details[location.Offset] = moved
		if movedLocation, ok := s.locations[moved.internalID]; ok {
			movedLocation.Offset = location.Offset
			s.locations[moved.internalID] = movedLocation
		}
	}
	modelStatsValue.Details[lastOffset] = RequestDetail{}
	modelStatsValue.Details = modelStatsValue.Details[:lastOffset]
	delete(s.locations, detailID)
	modelStatsValue.Details = shrinkHistorySlice(modelStatsValue.Details)
}

func (s *retainedWindow) removeDetailAggregatesLocked(apiName, modelName string, stats *apiStats, modelStatsValue *modelStats, detail RequestDetail, oldest bool) {
	timing := detail.performance()
	stats.Timing.remove(timing)
	modelStatsValue.Timing.remove(timing)
	subtractUsageAggregate(&s.totalRequests, &s.successCount, &s.failureCount, &s.totalTokens, &s.tokens, &detail)
	subtractUsageAggregate(&stats.TotalRequests, &stats.SuccessCount, &stats.FailureCount, &stats.TotalTokens, &stats.Tokens, &detail)
	subtractUsageAggregate(&modelStatsValue.TotalRequests, &modelStatsValue.SuccessCount, &modelStatsValue.FailureCount, &modelStatsValue.TotalTokens, &modelStatsValue.Tokens, &detail)
	if !oldest && stats.LastUsedAt.Equal(detail.Timestamp) {
		stats.LastUsedAt = time.Time{}
	}
	if !oldest && modelStatsValue.LastUsedAt.Equal(detail.Timestamp) {
		modelStatsValue.LastUsedAt = time.Time{}
	}
	if aggregate := s.models[modelName]; aggregate != nil {
		aggregate.removeMeasured(&detail, timing)
		if !oldest && aggregate.LastUsedAt.Equal(detail.Timestamp) {
			aggregate.LastUsedAt = time.Time{}
		}
		if aggregate.empty() {
			delete(s.models, modelName)
		}
	}
	source := strings.TrimSpace(detail.Source)
	if source == "" {
		source = "unknown"
	}
	if aggregate := s.sources[source]; aggregate != nil {
		aggregate.removeMeasured(&detail, timing)
		if !oldest && aggregate.LastUsedAt.Equal(detail.Timestamp) {
			aggregate.LastUsedAt = time.Time{}
		}
		if aggregate.empty() {
			delete(s.sources, source)
		}
	}
	s.removeFromTimeBucketLocked(s.timeline.days, 24*time.Hour, apiName, modelName, detail)
	s.removeFromTimeBucketLocked(s.timeline.hours, time.Hour, apiName, modelName, detail)
	s.removeFromTimeBucketLocked(s.timeline.minutes, time.Minute, apiName, modelName, detail)
	dayKey := detail.Timestamp.Format("2006-01-02")
	hourKey := detail.Timestamp.Hour()
	if detail.countsAsRequest() {
		subtractStringCounter(s.timeline.requestsByDay, dayKey, 1)
		subtractIntCounter(s.timeline.requestsByHour, hourKey, 1)
	}
	totalTokens := nonNegativeInt64(detail.Tokens.TotalTokens)
	subtractTokenStringCounter(s.timeline.tokensByDay, s.timeline.tokenRowsByDay, dayKey, totalTokens)
	subtractTokenIntCounter(s.timeline.tokensByHour, s.timeline.tokenRowsByHour, hourKey, totalTokens)
	s.timeline.removeLegacyHourEntryLocked(detail)
}

func subtractStringCounter(values map[string]int64, key string, decrement int64) {
	remaining := subtractNonNegativeInt64(values[key], decrement)
	if remaining == 0 {
		delete(values, key)
		return
	}
	values[key] = remaining
}

func subtractIntCounter(values map[int]int64, key int, decrement int64) {
	remaining := subtractNonNegativeInt64(values[key], decrement)
	if remaining == 0 {
		delete(values, key)
		return
	}
	values[key] = remaining
}

func subtractTokenStringCounter(values, rows map[string]int64, key string, decrement int64) {
	remainingRows := subtractNonNegativeInt64(rows[key], 1)
	if remainingRows == 0 {
		delete(rows, key)
		delete(values, key)
		return
	}
	rows[key] = remainingRows
	values[key] = subtractNonNegativeInt64(values[key], decrement)
}

func subtractTokenIntCounter(values, rows map[int]int64, key int, decrement int64) {
	remainingRows := subtractNonNegativeInt64(rows[key], 1)
	if remainingRows == 0 {
		delete(rows, key)
		delete(values, key)
		return
	}
	rows[key] = remainingRows
	values[key] = subtractNonNegativeInt64(values[key], decrement)
}

func normalizeUsageDimension(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "unknown"
	}
	return value
}
