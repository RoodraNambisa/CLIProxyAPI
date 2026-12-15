package usage

// AuthCost is an estimate in USD at the current standard or configured prices.
// Missing prices and missing token breakdowns never turn into known zero spend.
type AuthCost struct {
	Money
	Status string `json:"status"`
}

// AuthSummariesWithCosts uses one consistent read of the requested page. No
// details, other credentials or historical time buckets are scanned.
func (s *RequestStatistics) AuthSummariesWithCosts(indexes []string, prices map[string]ModelPrice) ([]AuthUsageSnapshot, map[string]AuthCost) {
	if s == nil || len(indexes) == 0 {
		return nil, nil
	}
	requested := stringSet(indexes)
	summaries := make([]AuthUsageSnapshot, 0, len(requested))
	charges := make(map[string]AuthCost, len(requested))
	s.flushPending()
	s.mu.RLock()
	for id := range requested {
		a := s.combineAuthLocked(id)
		if a == nil {
			continue
		}
		summaries = append(summaries, authUsageSnapshot(id, a))
		var coverage CostCoverage
		var micros int64
		for name, m := range a.Models {
			micros = saturatingAddInt64(micros, coverage.addModel(name, &m.costAggregateStats, prices))
		}
		status := "complete"
		switch {
		case coverage.TotalTokens > 0 && coverage.CalculatedTokens == 0, coverage.TotalTokens == 0 && coverage.CalculatedRequests == 0:
			status = "unavailable"
		case coverage.Estimated || coverage.CalculatedTokens < coverage.TotalTokens || coverage.CalculatedRequests < coverage.TotalRequests:
			status = "partial"
		}
		charges[id] = AuthCost{Money: newUSDMoney(micros), Status: status}
	}
	s.mu.RUnlock()
	sortAuthSummaries(summaries)
	return summaries, charges
}

func (a *costAggregateStats) removeDetail(d RequestDetail) {
	subtractUsageAggregate(&a.TotalRequests, &a.SuccessCount, &a.FailureCount, &a.TotalTokens, &a.Tokens, d)
	t := normaliseTokenStats(d.Tokens)
	if a.longContext != nil {
		a.longContext.remove(t)
		if !a.longContext.hasLongInput() {
			a.longContext = nil
		}
	}
	if hasCostBreakdown(t) {
		if d.countsAsRequest() {
			a.CalculableRequests = subtractNonNegativeInt64(a.CalculableRequests, 1)
		}
		a.CalculableTokens = subtractNonNegativeInt64(a.CalculableTokens, t.TotalTokens)
		a.NonCachedInput = subtractNonNegativeInt64(a.NonCachedInput, nonCachedInputTokens(t))
	}
}
