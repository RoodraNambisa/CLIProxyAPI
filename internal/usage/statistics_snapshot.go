package usage

import (
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// StatisticsSnapshot represents an immutable view of the aggregated metrics.
type StatisticsSnapshot struct {
	TotalRequests int64 `json:"total_requests"`
	SuccessCount  int64 `json:"success_count"`
	FailureCount  int64 `json:"failure_count"`
	TotalTokens   int64 `json:"total_tokens"`

	APIs    map[string]APISnapshot `json:"apis"`
	Archive *UsageArchiveSnapshot  `json:"archive,omitempty"`

	RequestsByDay  map[string]int64 `json:"requests_by_day"`
	RequestsByHour map[string]int64 `json:"requests_by_hour"`
	TokensByDay    map[string]int64 `json:"tokens_by_day"`
	TokensByHour   map[string]int64 `json:"tokens_by_hour"`
}

// APISnapshot summarises metrics for a single API key.
type APISnapshot struct {
	TotalRequests int64                    `json:"total_requests"`
	TotalTokens   int64                    `json:"total_tokens"`
	Models        map[string]ModelSnapshot `json:"models"`
}

// ModelSnapshot summarises metrics for a specific model.
type ModelSnapshot struct {
	TotalRequests int64           `json:"total_requests"`
	TotalTokens   int64           `json:"total_tokens"`
	Details       []RequestDetail `json:"details"`
}

// Snapshot returns a copy of the aggregated metrics for external consumption.
func (s *RequestStatistics) Snapshot() StatisticsSnapshot {
	result, _, _ := s.SnapshotWithState()
	return result
}

// SnapshotWithState returns a copy of the aggregated metrics together with the
// current mutation and persisted counters.
func (s *RequestStatistics) SnapshotWithState() (StatisticsSnapshot, uint64, uint64) {
	result := StatisticsSnapshot{}
	if s == nil {
		return result, 0, 0
	}
	s.flushPending()

	s.mu.RLock()
	result = s.snapshotLocked()
	version, persisted := s.history.version, s.history.saved
	s.mu.RUnlock()
	result.Archive.sort()
	return result, version, persisted
}

func (s *RequestStatistics) snapshotLocked() StatisticsSnapshot {
	result := s.window.snapshotLocked()
	s.finishSnapshotLocked(&result)
	return result
}

func (s *retainedWindow) snapshotLocked() StatisticsSnapshot {
	result := StatisticsSnapshot{}
	result.TotalRequests = s.totalRequests
	result.SuccessCount = s.successCount
	result.FailureCount = s.failureCount
	result.TotalTokens = s.totalTokens

	result.APIs = make(map[string]APISnapshot, len(s.apis))
	for apiName, stats := range s.apis {
		apiSnapshot := APISnapshot{
			TotalRequests: stats.TotalRequests,
			TotalTokens:   stats.TotalTokens,
			Models:        make(map[string]ModelSnapshot, len(stats.Models)),
		}
		for modelName, modelStatsValue := range stats.Models {
			requestDetails := make([]RequestDetail, len(modelStatsValue.Details))
			for index, detail := range modelStatsValue.Details {
				requestDetails[index] = publicRequestDetail(detail)
			}
			apiSnapshot.Models[modelName] = ModelSnapshot{
				TotalRequests: modelStatsValue.TotalRequests,
				TotalTokens:   modelStatsValue.TotalTokens,
				Details:       requestDetails,
			}
		}
		result.APIs[apiName] = apiSnapshot
	}

	result.RequestsByDay = make(map[string]int64, len(s.timeline.requestsByDay))
	for k, v := range s.timeline.requestsByDay {
		result.RequestsByDay[k] = v
	}

	result.RequestsByHour = make(map[string]int64, len(s.timeline.requestsByHour))
	for hour, v := range s.timeline.requestsByHour {
		key := formatHour(hour)
		result.RequestsByHour[key] = v
	}

	result.TokensByDay = make(map[string]int64, len(s.timeline.tokensByDay))
	for k, v := range s.timeline.tokensByDay {
		result.TokensByDay[k] = v
	}

	result.TokensByHour = make(map[string]int64, len(s.timeline.tokensByHour))
	for hour, v := range s.timeline.tokensByHour {
		key := formatHour(hour)
		result.TokensByHour[key] = v
	}

	return result
}

func publicRequestDetail(detail RequestDetail) RequestDetail {
	detail.internalID = 0
	detail.Media = cloneMedia(detail.Media)
	detail.Generate = cloneGenerateFlag(detail.Generate)
	detail.Tokens.ModalityTokens = detail.Tokens.ModalityTokens.Clone()
	return detail
}

func cloneGenerateFlag(value *bool) *bool {
	if value == nil {
		return nil
	}
	return coreusage.GenerateFlag(*value)
}
