package usage

import (
	"slices"
	"strings"
	"time"
)

// combineAuthLocked walks only the selected credential's model summaries.
// The active-only path borrows the immutable view under the caller's lock.
func (s *RequestStatistics) combineAuthLocked(index string) *authStats {
	live := s.window.auths[index]
	if s.archive == nil || len(s.archive.byAuth[index]) == 0 {
		return live
	}
	var out authStats
	if live != nil {
		out = *live
	}
	out.Models = make(map[string]*authModelStats, len(out.Models))
	if live != nil {
		for name, m := range live.Models {
			copyOfModel := *m
			copyOfModel.Media = m.Media.clone()
			copyOfModel.billing = slices.Clone(m.billing)
			out.Models[name] = &copyOfModel
		}
	}
	for k, v := range s.archive.byAuth[index] {
		out.TotalRequests = saturatingAddInt64(out.TotalRequests, v.TotalRequests)
		out.SuccessCount = saturatingAddInt64(out.SuccessCount, v.SuccessCount)
		out.FailureCount = saturatingAddInt64(out.FailureCount, v.FailureCount)
		out.TotalTokens = saturatingAddInt64(out.TotalTokens, v.TotalTokens)
		out.Timing.merge(v.Timing)
		addTokenStats(&out.Tokens, v.Tokens)
		touchTime(&out.LastUsedAt, v.LastUsedAt)
		m := out.Models[k.Model]
		if m == nil {
			m = &authModelStats{}
			out.Models[k.Model] = m
		}
		m.Timing.merge(v.Timing)
		m.mergeAggregate(v.aggregateStats)
		m.billing.merge(v.Billing)
		touchTime(&m.LastUsedAt, v.LastUsedAt)
	}
	return &out
}

func (s *RequestStatistics) authSummariesLocked(indexes map[string]struct{}) []AuthUsageSnapshot {
	count := len(indexes)
	if count == 0 {
		count = len(s.window.auths)
	}
	out := make([]AuthUsageSnapshot, 0, count)
	add := func(index string) {
		if v := s.combineAuthLocked(index); v != nil {
			out = append(out, authUsageSnapshot(index, v))
		}
	}
	if len(indexes) > 0 {
		for i := range indexes {
			add(i)
		}
	} else {
		for i := range s.window.auths {
			add(i)
		}
		if s.archive != nil {
			for i := range s.archive.byAuth {
				if s.window.auths[i] == nil {
					add(i)
				}
			}
		}
	}
	return out
}

func sortAuthSummaries(items []AuthUsageSnapshot) {
	slices.SortFunc(items, func(a, b AuthUsageSnapshot) int { return strings.Compare(a.AuthIndex, b.AuthIndex) })
}

func (b *usageAggregateBucket) addArchive(k archiveSeries, v *archiveValue) {
	b.Total.merge(v.aggregateStats)
	ensureAggregate(b.APIs, k.API).merge(v.aggregateStats)
	ensureAggregate(b.Models, k.Model).merge(v.aggregateStats)
	ensureNestedAggregate(b.APIModels, k.API, k.Model).merge(v.aggregateStats)
	if k.Auth != "" {
		ensureAggregate(b.Auths, k.Auth).merge(v.aggregateStats)
		ensureNestedAggregate(b.AuthModels, k.Auth, k.Model).merge(v.aggregateStats)
	}
}

func (s *RequestStatistics) addArchiveCalendarLocked(result *SummarySnapshot, r TimeRange) {
	if s.archive == nil {
		return
	}
	// Only the bounded clock breakdown is a calendar. Never put older
	// cross-day totals into a specific day or hour.
	s.archive.visitHours(r, func(_ archiveSeries, v *archiveValue) {
		t := v.First
		addLegacyRangeStats(result, t.Format("2006-01-02"), t.Hour(), v.TotalRequests, v.TotalTokens)
	})
}

func (s *RequestStatistics) finishSnapshotLocked(result *StatisticsSnapshot) {
	a := s.archive
	if a == nil {
		return
	}
	result.Archive = a.snapshot()
	result.TotalRequests = saturatingAddInt64(result.TotalRequests, a.total.TotalRequests)
	result.SuccessCount = saturatingAddInt64(result.SuccessCount, a.total.SuccessCount)
	result.FailureCount = saturatingAddInt64(result.FailureCount, a.total.FailureCount)
	result.TotalTokens = saturatingAddInt64(result.TotalTokens, a.total.TotalTokens)
	for k, v := range a.all {
		api := result.APIs[k.API]
		if api.Models == nil {
			api.Models = make(map[string]ModelSnapshot)
		}
		api.TotalRequests = saturatingAddInt64(api.TotalRequests, v.TotalRequests)
		api.TotalTokens = saturatingAddInt64(api.TotalTokens, v.TotalTokens)
		m := api.Models[k.Model]
		m.TotalRequests = saturatingAddInt64(m.TotalRequests, v.TotalRequests)
		m.TotalTokens = saturatingAddInt64(m.TotalTokens, v.TotalTokens)
		if m.Details == nil {
			m.Details = []RequestDetail{}
		}
		api.Models[k.Model] = m
		result.APIs[k.API] = api
	}
	s.addArchiveCalendarLocked(&SummarySnapshot{RequestsByDay: result.RequestsByDay, RequestsByHour: result.RequestsByHour, TokensByDay: result.TokensByDay, TokensByHour: result.TokensByHour}, TimeRange{})
}

func (s *RequestStatistics) metaLocked(now time.Time) MetaSnapshot {
	m := MetaSnapshot{Version: s.history.version, Enabled: StatisticsEnabled(), Available: true, AsOf: now, OldestAt: usageTimePointer(s.window.timeline.oldestAt), NewestAt: usageTimePointer(s.window.timeline.newestAt), TotalRequests: s.window.totalRequests, SuccessCount: s.window.successCount, FailureCount: s.window.failureCount, TotalTokens: s.window.totalTokens}
	if a := s.archive; a != nil {
		m.TotalRequests = saturatingAddInt64(m.TotalRequests, a.total.TotalRequests)
		m.SuccessCount = saturatingAddInt64(m.SuccessCount, a.total.SuccessCount)
		m.FailureCount = saturatingAddInt64(m.FailureCount, a.total.FailureCount)
		m.TotalTokens = saturatingAddInt64(m.TotalTokens, a.total.TotalTokens)
	}
	return m
}
