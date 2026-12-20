package usage

import "time"

func (s *RequestStatistics) recordPreparedBatch(records []preparedUsageRecord) {
	if s == nil || len(records) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	for index := range records {
		s.recordPreparedLocked(records[index], now)
	}
	s.pruneTimeBucketsLocked(now)
	s.retainDetailsLocked(now)
}

func (s *RequestStatistics) recordPreparedLocked(record preparedUsageRecord, now time.Time) {
	apiName := s.internStringLocked(record.apiName)
	modelName := s.internStringLocked(record.modelName)
	detail := &record.detail
	s.internDetailLocked(detail)

	api := s.apis[apiName]
	if api == nil {
		api = &apiStats{Models: make(map[string]*modelStats)}
		s.apis[apiName] = api
	}
	model := api.Models[modelName]
	if model == nil {
		model = &modelStats{}
		api.Models[modelName] = model
	}
	offset := len(model.Details)
	detail.internalID = s.allocateDetailIDLocked()
	model.Details = append(model.Details, *detail)
	s.aggregateDetailLocked(apiName, modelName, api, model, detail, now)
	s.indexLocationLocked(apiName, modelName, offset, detail.internalID)
	s.insertDetailRefLocked(usageDetailRef{Timestamp: detail.Timestamp, ID: detail.internalID}, detail.ImageAggregation.Role == "attempt")
	s.markChangedLocked()
}

// Live ingestion, historical imports and index rebuilds must produce the same
// totals. Rebuilds already own their detail rows and reconstruct indexes once.
func (s *RequestStatistics) aggregateDetailLocked(apiName, modelName string, api *apiStats, model *modelStats, detail *RequestDetail, now time.Time) {
	s.countDetailLocked(detail)
	// Reuse one immutable timing sample across credential, model, source
	// and time aggregates. None of these projections retains the row.
	timing := detail.performance()
	updateAPIAggregates(api, model, detail, timing)
	s.updateAuthStats(modelName, detail, timing)
	s.updateRealtimeAggregatesLocked(apiName, modelName, detail, timing, now)
}

func (s *RequestStatistics) allocateDetailIDLocked() uint64 {
	s.nextDetailID++
	if s.nextDetailID == 0 {
		s.nextDetailID++
	}
	return s.nextDetailID
}

func updateAPIAggregates(stats *apiStats, modelStatsValue *modelStats, detail *RequestDetail, timing performanceTotals) {
	if stats == nil || modelStatsValue == nil {
		return
	}
	stats.adjustCaller(detail, 1)
	stats.Timing.merge(timing)
	modelStatsValue.Timing.merge(timing)
	updateUsageAggregate(
		&stats.TotalRequests,
		&stats.SuccessCount,
		&stats.FailureCount,
		&stats.TotalTokens,
		&stats.Tokens,
		detail,
	)
	if stats.LastUsedAt.IsZero() || detail.Timestamp.After(stats.LastUsedAt) {
		stats.LastUsedAt = detail.Timestamp
	}
	updateUsageAggregate(
		&modelStatsValue.TotalRequests,
		&modelStatsValue.SuccessCount,
		&modelStatsValue.FailureCount,
		&modelStatsValue.TotalTokens,
		&modelStatsValue.Tokens,
		detail,
	)
	if modelStatsValue.LastUsedAt.IsZero() || detail.Timestamp.After(modelStatsValue.LastUsedAt) {
		modelStatsValue.LastUsedAt = detail.Timestamp
	}
}

func updateUsageAggregate(totalRequests, successCount, failureCount, totalTokens *int64, tokens *TokenStats, detail *RequestDetail) TokenStats {
	if detail.countsAsRequest() {
		if totalRequests != nil {
			*totalRequests = saturatingAddInt64(*totalRequests, 1)
		}
		if detail.Failed {
			if failureCount != nil {
				*failureCount = saturatingAddInt64(*failureCount, 1)
			}
		} else if successCount != nil {
			*successCount = saturatingAddInt64(*successCount, 1)
		}
	}
	normalizedTokens := normaliseTokenStats(detail.Tokens)
	if totalTokens != nil {
		*totalTokens = saturatingAddInt64(*totalTokens, normalizedTokens.TotalTokens)
	}
	if tokens != nil {
		addNormalizedTokens(tokens, normalizedTokens)
	}
	return normalizedTokens
}

func (s *RequestStatistics) recordImportedLocked(apiName, modelName string, detail RequestDetail, now time.Time) {
	detail.normalizeImportedEvidence()
	detail.normalizeMedia(modelName, "")
	detail.Generate = cloneGenerateFlag(detail.Generate)
	detail.Tokens.ModalityTokens = detail.Tokens.ModalityTokens.Clone()
	s.recordPreparedLocked(preparedUsageRecord{apiName: apiName, modelName: modelName, detail: detail}, now)
}

func (s *RequestStatistics) internDetailLocked(detail *RequestDetail) {
	detail.Source = s.internStringLocked(detail.Source)
	detail.ClientIP = s.internStringLocked(detail.ClientIP)
	detail.RequestMethod = s.internStringLocked(detail.RequestMethod)
	detail.RequestPath = s.internStringLocked(detail.RequestPath)
	detail.AuthIndex = s.internStringLocked(detail.AuthIndex)
	detail.RequestServiceTier = s.internStringLocked(detail.RequestServiceTier)
	detail.ServiceTierSource = s.internStringLocked(detail.ServiceTierSource)
	detail.EffectiveServiceTier = s.internStringLocked(detail.EffectiveServiceTier)
	detail.ResponseModel = s.internStringLocked(detail.ResponseModel)
	detail.ResponseServiceTier = s.internStringLocked(detail.ResponseServiceTier)
}

// Count requests and token rows separately. Auxiliary charges and image
// attempts can contribute tokens without representing a new request.
func (s *RequestStatistics) countDetailLocked(detail *RequestDetail) {
	request := detail.countsAsRequest()
	totalTokens := nonNegativeInt64(detail.Tokens.TotalTokens)
	if request {
		s.totalRequests = saturatingAddInt64(s.totalRequests, 1)
		if detail.Failed {
			s.failureCount = saturatingAddInt64(s.failureCount, 1)
		} else {
			s.successCount = saturatingAddInt64(s.successCount, 1)
		}
	}
	s.totalTokens = saturatingAddInt64(s.totalTokens, totalTokens)

	dayKey := detail.Timestamp.Format("2006-01-02")
	hourKey := detail.Timestamp.Hour()
	if request {
		s.requestsByDay[dayKey] = saturatingAddInt64(s.requestsByDay[dayKey], 1)
		s.requestsByHour[hourKey] = saturatingAddInt64(s.requestsByHour[hourKey], 1)
	}
	s.tokensByDay[dayKey] = saturatingAddInt64(s.tokensByDay[dayKey], totalTokens)
	s.tokensByHour[hourKey] = saturatingAddInt64(s.tokensByHour[hourKey], totalTokens)
	s.tokenRowsByDay[dayKey] = saturatingAddInt64(s.tokenRowsByDay[dayKey], 1)
	s.tokenRowsByHour[hourKey] = saturatingAddInt64(s.tokenRowsByHour[hourKey], 1)
	s.updateLegacyHourBucketLocked(detail)
}
