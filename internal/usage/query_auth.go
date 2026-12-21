package usage

import (
	"sort"
	"strings"
	"time"
)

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
	if s.window.timeline.coversHistoryLocked(query.TimeRange) {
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
	if !s.window.timeline.coversHistoryLocked(r) {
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
		return summary, out, len(out) > 0 || s.window.auths[authIndex] != nil || s.archive != nil && len(s.archive.byAuth[authIndex]) > 0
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

func (s *retainedWindow) updateAuthStats(model string, detail *RequestDetail, timing performanceTotals) {
	auths := s.auths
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
	authStatsValue.Timing.merge(timing)
	updateUsageAggregate(
		&authStatsValue.TotalRequests,
		&authStatsValue.SuccessCount,
		&authStatsValue.FailureCount,
		&authStatsValue.TotalTokens,
		&authStatsValue.Tokens,
		detail,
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
	modelStatsValue.addDetail(*detail)
	if modelStatsValue.LastUsedAt.IsZero() || detail.Timestamp.After(modelStatsValue.LastUsedAt) {
		modelStatsValue.LastUsedAt = detail.Timestamp
	}
}
