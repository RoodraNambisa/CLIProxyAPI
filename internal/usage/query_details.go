package usage

import (
	"context"
	"sort"
	"strings"
	"time"
)

// SourceFacet summarises one usage source for remote filter suggestions.
type SourceFacet struct {
	Value         string     `json:"value"`
	TotalRequests int64      `json:"total_requests"`
	TotalTokens   int64      `json:"total_tokens"`
	LastUsedAt    *time.Time `json:"last_used_at"`
}

// DetailQuery filters usage request details.
type DetailQuery struct {
	// Snapshot requests a new paging boundary or resumes one from an earlier page.
	Snapshot              string
	ImageAggregationRole  string
	ImageAggregationBatch string
	ImageAggregationIndex *int
	ExecutionFilter       string
	// SessionID matches only the value stored under the collection policy.
	SessionID string `json:"-"`
	// RequestID matches the complete local CPA ID, independent of client and upstream IDs.
	RequestID string
	Search    *DetailSearch `json:"-"`
	// CallerLabels is read-only metadata for the current management query.
	// Never reinterpret a known key as a legacy route or email address.
	CallerLabels map[string]string `json:"-"`
	// RequireCaller excludes provider and route fallbacks even when the
	// legacy API dimension is identical to a configured caller's key.
	RequireCaller bool `json:"-"`

	API       string
	Model     string
	AuthIndex string
	Source    string
	ClientIP  string
	// RequestPath matches a literal substring of the recorded downstream path.
	RequestPath string
	Failed      *bool
	TimeRange   TimeRange
	SortBy      string
	SortOrder   string
	Offset      int
	Limit       int
}

// FailureSummaryQuery filters the safe failure aggregation view.
type FailureSummaryQuery struct {
	API       string
	Model     string
	Source    string
	TimeRange TimeRange
}

// FailureDimensionCount is one value in a failure distribution.
type FailureDimensionCount struct {
	Value   string  `json:"value"`
	Count   int64   `json:"count"`
	Percent float64 `json:"percent"`
}

// FailureBoundarySummary counts where failed requests crossed execution boundaries.
type FailureBoundarySummary struct {
	CredentialSelected      int64 `json:"credential_selected"`
	UpstreamCommitted       int64 `json:"upstream_committed"`
	AuthRequestSlotConsumed int64 `json:"auth_request_slot_consumed"`
}

// FailureSummary is a safe aggregate view that never returns request bodies or credentials.
type FailureSummary struct {
	AsOf           time.Time               `json:"as_of"`
	Total          int64                   `json:"total"`
	Main           int64                   `json:"main"`
	Auxiliary      int64                   `json:"auxiliary"`
	Boundaries     FailureBoundarySummary  `json:"boundaries"`
	ByErrorCode    []FailureDimensionCount `json:"by_error_code"`
	ByFailureStage []FailureDimensionCount `json:"by_failure_stage"`
	ByModel        []FailureDimensionCount `json:"by_model"`
	BySource       []FailureDimensionCount `json:"by_source"`
	ByHour         []FailureDimensionCount `json:"by_hour"`
}

// DetailEntry is a request detail with its API and model keys.
type DetailEntry struct {
	SourceMasked bool       `json:"source_masked,omitempty"`
	MediaCost    *MediaCost `json:"media_cost,omitempty"`
	TPS          *float64   `json:"tps"`
	API          string     `json:"api"`
	Model        string     `json:"model"`
	RequestDetail
}

// DetailPage is a filtered and paginated detail response.
type DetailPage struct {
	SearchSupported           bool   `json:"search_supported"`
	SearchApplied             bool   `json:"search_applied,omitempty"`
	SourceHeaderSupported     bool   `json:"source_header_supported"`
	SourceHeaderApplied       bool   `json:"source_header_applied,omitempty"`
	CallerFilterSupported     bool   `json:"caller_filter_supported"`
	CallerFilterApplied       bool   `json:"caller_filter_applied,omitempty"`
	Snapshot                  string `json:"snapshot,omitempty"`
	RequestIDSupported        bool   `json:"request_id_supported"`
	RequestIDHeaderSupported  bool   `json:"request_id_header_supported"`
	RequestIDHeaderApplied    bool   `json:"request_id_header_applied,omitempty"`
	ClientIPHeaderSupported   bool   `json:"client_ip_header_supported"`
	ClientIPHeaderApplied     bool   `json:"client_ip_header_applied,omitempty"`
	RequestPathSupported      bool   `json:"request_path_supported"`
	ExecutionFiltersSupported bool   `json:"execution_filters_supported"`
	WebsocketFiltersSupported bool   `json:"websocket_filters_supported"`
	// Resolved by management after releasing the statistics lock. Runtime
	// names never enter the retained request history or its snapshots.
	AttemptAuthLabels map[string]string `json:"attempt_auth_labels,omitempty"`
	// The management writer can omit both aliases to encode metadata alone.
	// newDetailPage always uses non-nil slices, including for an empty page.
	Items        []DetailEntry `json:"items,omitzero"`
	Details      []DetailEntry `json:"details,omitzero"`
	Total        int           `json:"total"`
	Offset       int           `json:"offset"`
	Limit        int           `json:"limit"`
	NextOffset   int           `json:"next_offset,omitempty"`
	HasMore      bool          `json:"has_more"`
	TotalMatched int           `json:"total_matched"`
}

// Details returns filtered request details in reverse chronological order.
func (s *RequestStatistics) Details(query DetailQuery) DetailPage {
	page, _ := s.DetailsContext(context.Background(), query)
	return page
}

// FailureSummary returns failure-only aggregates for management diagnostics.
func (s *RequestStatistics) FailureSummary(query FailureSummaryQuery) FailureSummary {
	result, _ := s.FailureSummaryContext(context.Background(), query)
	return result
}

func incrementFailureDimension(target map[string]int64, value, fallback string) {
	value = strings.TrimSpace(value)
	if value == "" {
		value = fallback
	}
	target[value]++
}

func sortedFailureDimensionCounts(values map[string]int64, total int64) []FailureDimensionCount {
	out := make([]FailureDimensionCount, 0, len(values))
	for value, count := range values {
		percent := float64(0)
		if total > 0 {
			percent = float64(count) * 100 / float64(total)
		}
		out = append(out, FailureDimensionCount{Value: value, Count: count, Percent: percent})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count == out[j].Count {
			return out[i].Value < out[j].Value
		}
		return out[i].Count > out[j].Count
	})
	return out
}

func detailMatchesQuery(detail *RequestDetail, query *DetailQuery) bool {
	return matchesDetailFields(detail, query, "")
}

func (q *DetailQuery) matchDetail(detail *RequestDetail, api, model string) detailMatch {
	if !matchesDetailFields(detail, q, api) {
		return noDetailMatch
	}
	match := recordedDetailMatch
	if q.Search != nil {
		match = q.Search.match(detail, api, model, q.CallerLabels)
	}
	// A path filter on a legacy row relies on the API not being a known
	// caller, even when the search term matched a recorded field.
	if match != noDetailMatch && q.RequestPath != "" && detail.RequestPath == "" {
		return catalogDetailMatch
	}
	return match
}

func matchesDetailFields(detail *RequestDetail, query *DetailQuery, api string) bool {
	if query.RequireCaller && detail.APIFallback {
		return false
	}
	if query.RequestID != "" && detail.RequestID != query.RequestID {
		return false
	}
	if query.SessionID != "" && detail.SessionID != query.SessionID {
		return false
	}
	if query.ExecutionFilter != "" && !detail.matchesExecutionFilter(query.ExecutionFilter) {
		return false
	}
	if query.ImageAggregationRole == "attempt" {
		if detail.ImageAggregation.Role != "attempt" {
			return false
		}
	} else if query.ImageAggregationRole == "delivery" && detail.ImageAggregation.Role == "attempt" {
		return false
	}
	if query.ImageAggregationBatch != "" && detail.ImageAggregation.BatchID != query.ImageAggregationBatch {
		return false
	}
	if query.ImageAggregationIndex != nil && detail.ImageAggregation.ImageIndex != *query.ImageAggregationIndex {
		return false
	}

	if query.RequestPath != "" {
		path := detail.RequestPath
		if path == "" && query.CallerLabels[api] == "" {
			_, path = LegacyRequestRoute(api)
		}
		if !strings.Contains(path, query.RequestPath) {
			return false
		}
	}
	if !query.TimeRange.contains(detail.Timestamp) {
		return false
	}
	if query.AuthIndex != "" && strings.TrimSpace(detail.AuthIndex) != query.AuthIndex {
		return false
	}
	if query.Source != "" && strings.TrimSpace(detail.Source) != query.Source {
		return false
	}
	if query.ClientIP != "" && strings.TrimSpace(detail.ClientIP) != query.ClientIP {
		return false
	}
	if query.Failed != nil && detail.Failed != *query.Failed {
		return false
	}
	return true
}

func normalizeDetailQuery(query DetailQuery) DetailQuery {
	query.Offset = normalizeDetailsOffset(query.Offset)
	query.Limit = normalizeDetailsLimit(query.Limit)
	query.API = strings.TrimSpace(query.API)
	query.Model = strings.TrimSpace(query.Model)
	query.AuthIndex = strings.TrimSpace(query.AuthIndex)
	query.Source = strings.TrimSpace(query.Source)
	query.ClientIP = strings.TrimSpace(query.ClientIP)
	query.RequestPath = strings.TrimSpace(query.RequestPath)
	if query.ExecutionFilter == "all" {
		query.ExecutionFilter = ""
	}
	query.SortBy = normalizeDetailsSortBy(query.SortBy)
	query.SortOrder = normalizeDetailsSortOrder(query.SortOrder)
	return query
}

func normalizeDetailsOffset(offset int) int {
	if offset < 0 {
		return 0
	}
	return offset
}

func normalizeDetailsLimit(limit int) int {
	if limit <= 0 {
		return DefaultDetailsLimit
	}
	if limit > MaxDetailsLimit {
		return MaxDetailsLimit
	}
	return limit
}

func normalizeDetailsSortBy(sortBy string) string {
	switch strings.TrimSpace(sortBy) {
	case SortByTokens:
		return SortByTokens
	case SortByModel:
		return SortByModel
	case SortByAPI:
		return SortByAPI
	case SortByAuthIndex:
		return SortByAuthIndex
	default:
		return SortByCreatedAt
	}
}

func normalizeDetailsSortOrder(sortOrder string) string {
	if strings.TrimSpace(sortOrder) == SortOrderAsc {
		return SortOrderAsc
	}
	return SortOrderDesc
}

func sortDetailEntries(items []DetailEntry, sortBy, sortOrder string) {
	sort.Slice(items, func(i, j int) bool {
		cmp := compareDetailEntries(items[i], items[j], sortBy)
		if cmp == 0 {
			cmp = compareDetailEntries(items[i], items[j], SortByCreatedAt)
			if cmp == 0 {
				cmp = strings.Compare(items[i].API+"\x00"+items[i].Model+"\x00"+items[i].AuthIndex, items[j].API+"\x00"+items[j].Model+"\x00"+items[j].AuthIndex)
			}
		}
		if sortOrder == SortOrderAsc {
			return cmp < 0
		}
		return cmp > 0
	})
}

func compareDetailEntries(left, right DetailEntry, sortBy string) int {
	switch sortBy {
	case SortByTokens:
		return compareInt64(left.Tokens.TotalTokens, right.Tokens.TotalTokens)
	case SortByModel:
		return strings.Compare(left.Model, right.Model)
	case SortByAPI:
		return strings.Compare(left.API, right.API)
	case SortByAuthIndex:
		return strings.Compare(strings.TrimSpace(left.AuthIndex), strings.TrimSpace(right.AuthIndex))
	default:
		return left.Timestamp.Compare(right.Timestamp)
	}
}

func compareInt64(left, right int64) int {
	switch {
	case left < right:
		return -1
	case left > right:
		return 1
	default:
		return 0
	}
}

func newDetailPage(items []DetailEntry, total, offset, limit int) DetailPage {
	if items == nil {
		items = []DetailEntry{}
	}
	end := offset + len(items)
	hasMore := end < total
	nextOffset := 0
	if hasMore {
		nextOffset = end
	}
	return DetailPage{
		SearchSupported: true, CallerFilterSupported: true, SourceHeaderSupported: true,
		RequestIDSupported:        true,
		RequestIDHeaderSupported:  true,
		ClientIPHeaderSupported:   true,
		RequestPathSupported:      true,
		ExecutionFiltersSupported: true,
		WebsocketFiltersSupported: true,
		Items:                     items,
		Details:                   items,
		Total:                     total,
		Offset:                    offset,
		Limit:                     limit,
		NextOffset:                nextOffset,
		HasMore:                   hasMore,
		TotalMatched:              total,
	}
}
