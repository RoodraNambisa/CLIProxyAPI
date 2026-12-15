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
	return s.AuthSummariesWithBilling(indexes, prices, BillingOptions{})
}

// AuthSummariesWithBilling applies the current switches to a single credential page.
func (s *RequestStatistics) AuthSummariesWithBilling(indexes []string, prices map[string]ModelPrice, billing BillingOptions) ([]AuthUsageSnapshot, map[string]AuthCost) {
	if s == nil || len(indexes) == 0 {
		return nil, nil
	}
	requested := stringSet(indexes)
	summaries := make([]AuthUsageSnapshot, 0, len(requested))
	charges := make(map[string]AuthCost, len(requested))
	s.flushPending()
	// Resolve policy outside the statistics lock. The callback may consult
	// another store, and only the requested credentials need a lookup.
	var rules map[string]billingFlags
	if billing.Resolve != nil {
		rules = make(map[string]billingFlags, len(requested))
		for id := range requested {
			rules[id] = billing.flags(id)
		}
	}
	s.mu.RLock()
	for id := range requested {
		a := s.combineAuthLocked(id)
		if a == nil {
			continue
		}
		summaries = append(summaries, authUsageSnapshot(id, a))
		var coverage CostCoverage
		var micros int64
		flags := rules[id]
		for name, m := range a.Models {
			stats := m.costAggregateStats
			// A read-only view already has the right tiers when both switches
			// are enabled. Otherwise merge into a private, sparse slice.
			if flags.shortOnly || !flags.accelerated || m.missingTier > 0 {
				stats.billing = nil
				if m.missingTier > 0 && flags.accelerated {
					stats.billing.add(billingPart{Tier: unknownTier})
				}
				for _, part := range m.billing {
					stats.billing.add(part.apply(flags))
				}
			}
			micros = saturatingAddInt64(micros, coverage.addModel(name, &stats, prices))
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

func (a *authModelStats) removeDetail(model string, d RequestDetail) {
	a.Timing.remove(d.performance())
	t := subtractUsageAggregate(&a.TotalRequests, &a.SuccessCount, &a.FailureCount, &a.TotalTokens, &a.Tokens, &d)
	if len(a.billing) > 0 || a.missingTier > 0 {
		part := requestBilling(model, &d)
		if part.Tier == unknownTier {
			if a.missingTier > 0 {
				a.missingTier--
			}
		} else {
			a.billing.remove(part)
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
