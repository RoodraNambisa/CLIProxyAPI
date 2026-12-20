// Package usage provides usage tracking and logging functionality for the CLI Proxy API server.
// It includes plugins for monitoring API usage, token consumption, and other metrics
// to help with observability and billing purposes.
package usage

import (
	"context"
	"crypto/sha256"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

var statisticsEnabled atomic.Bool

func init() {
	statisticsEnabled.Store(true)
	coreusage.RegisterDefaultPluginWithContextFilter(NewLoggerPlugin(), compactUsageContext)
}

// The dispatcher can outlive a request. Keep only the small metadata needed by
// this plugin, never a Gin writer, request body, cancellation tree or headers.
// SDK subscribers still receive the original context if they are registered.
type failedPublicationKey struct{}

func compactUsageContext(ctx context.Context) context.Context {
	base := context.Background()
	if ctx == nil {
		return base
	}
	if meta, ok := coreusage.RequestMetadataFromContext(ctx); ok {
		// Metadata values can be short substrings of a much larger request.
		meta.APIIdentifier = strings.Clone(meta.APIIdentifier)
		meta.ClientIP = strings.Clone(meta.ClientIP)
		meta.Method = strings.Clone(meta.Method)
		meta.Path = strings.Clone(meta.Path)
		return coreusage.WithRequestMetadata(base, meta)
	}
	if ginCtx, ok := ctx.Value("gin").(*gin.Context); ok && ginCtx != nil {
		id := resolveAPIIdentifier(ctx, coreusage.Record{})
		if id == "unknown" {
			id = ""
		}
		if ginCtx.Writer != nil && !resolveSuccess(ctx) {
			base = context.WithValue(base, failedPublicationKey{}, true)
		}
		return coreusage.WithRequestMetadata(base, coreusage.RequestMetadata{APIIdentifier: strings.Clone(id), ClientIP: strings.Clone(resolveClientIP(ctx))})
	}
	return base
}

// LoggerPlugin collects in-memory request statistics for usage analysis.
// It implements coreusage.Plugin to receive usage records emitted by the runtime.
type LoggerPlugin struct {
	stats *RequestStatistics
}

// NewLoggerPlugin constructs a new logger plugin instance.
//
// Returns:
//   - *LoggerPlugin: A new logger plugin instance wired to the shared statistics store.
func NewLoggerPlugin() *LoggerPlugin { return &LoggerPlugin{stats: defaultRequestStatistics} }

// HandleUsage implements coreusage.Plugin.
// It updates the in-memory statistics store whenever a usage record is received.
//
// Parameters:
//   - ctx: The context for the usage record
//   - record: The usage record to aggregate
func (p *LoggerPlugin) HandleUsage(ctx context.Context, record coreusage.Record) {
	if !statisticsEnabled.Load() {
		return
	}
	if p == nil || p.stats == nil {
		return
	}
	if ctx != nil && ctx.Value(failedPublicationKey{}) == true {
		record.Failed = true
	}
	p.stats.Record(ctx, record)
}

// SetStatisticsEnabled toggles whether in-memory statistics are recorded.
func SetStatisticsEnabled(enabled bool) { statisticsEnabled.Store(enabled) }

// StatisticsEnabled reports the current recording state.
func StatisticsEnabled() bool { return statisticsEnabled.Load() }

// RequestStatistics maintains aggregated request metrics in memory.
type RequestStatistics struct {
	retentionMu sync.Mutex
	mu          sync.RWMutex

	batch    *usageBatcher
	memory   memoryRetention
	archive  *usageArchive
	spooling *archiveCapture

	totalRequests  int64
	successCount   int64
	failureCount   int64
	totalTokens    int64
	tokens         TokenStats
	changeCount    uint64
	persistedCount uint64
	// historyGeneration advances on destructive history mutations so a
	// background restore cannot resurrect data cleared or pruned after it began.
	historyGeneration uint64
	consumedPending   string
	disk              diskWindowState
	restoreRemovals   map[string]struct{}

	apis map[string]*apiStats

	auths   map[string]*authStats
	models  map[string]*aggregateStats
	sources map[string]*aggregateStats

	oldestAt            time.Time
	newestAt            time.Time
	dayOnlyFutureOldest time.Time
	dayOnlyFutureNewest time.Time

	requestsByDay   map[string]int64
	requestsByHour  map[int]int64
	tokensByDay     map[string]int64
	tokensByHour    map[int]int64
	tokenRowsByDay  map[string]int64
	tokenRowsByHour map[int]int64

	minuteBuckets     map[int64]*usageAggregateBucket
	hourBuckets       map[int64]*usageAggregateBucket
	dayBuckets        map[int64]*usageAggregateBucket
	detailIndex       []usageDetailRef
	detailIndexDirty  bool
	detailIndexSorted int
	// Sparse companion to detailIndex for the management UI's default
	// delivery view. No extra storage for ordinary requests.
	imageAttempts         []usageDetailRef
	imageAttemptsSorted   int
	queryGeneration       uint64
	failureQueries        failureQueryCache
	detailLocations       map[uint64]usageDetailLocation
	detailIndexTombstones int
	nextDetailID          uint64
	authDetailIDs         map[string][]uint64
	requestDetailIDs      map[uint16][]uint64
	stringPool            map[string]internEntry
	lastPrunedMinute      int64
	legacyHourBuckets     map[legacyHourKey]*legacyHourStats
	// The sparse attempt index already excludes deleted attempts from
	// delivery counts. Keep the other deletion times only until compaction.
	removedDeliveries []time.Time
}

type legacyHourKey struct {
	StartUnix int64
	Day       string
	Hour      int
}

type legacyHourStats struct {
	Requests int64
	Tokens   int64
	Rows     int
}

type usageSeriesKey struct {
	API   string
	Model string
}

// apiStats holds aggregated metrics for a single API key.
type apiStats struct {
	Timing        performanceTotals
	TotalRequests int64
	SuccessCount  int64
	FailureCount  int64
	TotalTokens   int64
	Tokens        TokenStats
	LastUsedAt    time.Time
	Models        map[string]*modelStats
}

// modelStats holds aggregated metrics for a specific model within an API.
type modelStats struct {
	Timing        performanceTotals
	TotalRequests int64
	SuccessCount  int64
	FailureCount  int64
	TotalTokens   int64
	Tokens        TokenStats
	LastUsedAt    time.Time
	Details       []RequestDetail
}

type authStats struct {
	Timing        performanceTotals
	Rows          int
	TotalRequests int64
	SuccessCount  int64
	FailureCount  int64
	TotalTokens   int64
	Tokens        TokenStats
	LastUsedAt    time.Time
	Models        map[string]*authModelStats
}

type authModelStats struct {
	Timing performanceTotals
	costAggregateStats
	missingTier uint32
	Rows        int
	LastUsedAt  time.Time
}

// RequestDetail stores the timestamp, latency, and token usage for a single request.
type RequestDetail struct {
	Media *coreusage.MediaUsage `json:"media_usage,omitempty"`
	coreusage.CorrelationIDs
	ImageAggregation coreusage.ImageAggregation `json:"image_aggregation,omitzero"`
	Persistent       coreusage.PersistentInfo   `json:"persistent,omitzero"`
	Execution        coreusage.ExecutionInfo    `json:"execution,omitzero"`
	AttemptDetails   *coreusage.AttemptHistory  `json:"attempt_details,omitempty"`

	Timestamp            time.Time  `json:"timestamp"`
	LatencyMs            int64      `json:"latency_ms"`
	TTFTMs               int64      `json:"ttft_ms,omitempty"`
	FirstPacketMs        int64      `json:"first_packet_ms,omitempty"`
	Source               string     `json:"source"`
	ClientIP             string     `json:"client_ip"`
	RequestMethod        string     `json:"request_method,omitempty"`
	RequestPath          string     `json:"request_path,omitempty"`
	AuthIndex            string     `json:"auth_index"`
	RequestServiceTier   string     `json:"request_service_tier,omitempty"`
	ServiceTierSource    string     `json:"service_tier_source,omitempty"`
	EffectiveServiceTier string     `json:"effective_service_tier,omitempty"`
	ReasoningEffort      string     `json:"reasoning_effort,omitempty"`
	WorkMode             string     `json:"work_mode,omitempty"`
	ResponseModel        string     `json:"response_model,omitempty"`
	ResponseServiceTier  string     `json:"response_service_tier,omitempty"`
	Tokens               TokenStats `json:"tokens"`

	// Keep the flags together so retry evidence uses the existing padding.
	Failed         bool `json:"failed"`
	imageFullInput bool
	// The client response mode is independent of the upstream transport.
	Stream                  bool                `json:"stream,omitempty"`
	UpstreamTransport       coreusage.Transport `json:"upstream_transport,omitempty"`
	PreviousEffort          coreusage.Effort    `json:"previous_effort,omitempty"`
	Auxiliary               bool                `json:"auxiliary,omitempty"`
	CredentialSelected      bool                `json:"credential_selected"`
	UpstreamCommitted       bool                `json:"upstream_committed"`
	AuthRequestSlotConsumed bool                `json:"auth_request_slot_consumed"`

	Generate           *bool  `json:"generate,omitempty"`
	FailureStage       string `json:"failure_stage,omitempty"`
	ErrorCode          string `json:"error_code,omitempty"`
	StatusCode         int    `json:"status_code,omitempty"`
	UpstreamStatusCode int    `json:"upstream_status_code,omitempty"`
	ErrorType          string `json:"error_type,omitempty"`
	ErrorMessage       string `json:"error_message,omitempty"`
	ErrorResponse      string `json:"error_response,omitempty"`
	RequestID          string `json:"request_id,omitempty"`
	UpstreamRequestID  string `json:"upstream_request_id,omitempty"`
	internalID         uint64
}

// TokenStats captures the token usage breakdown for a request.
type TokenStats struct {
	*coreusage.ModalityTokens
	InputTokens         int64 `json:"input_tokens"`
	OutputTokens        int64 `json:"output_tokens"`
	ReasoningTokens     int64 `json:"reasoning_tokens"`
	CachedTokens        int64 `json:"cached_tokens"`
	CacheCreationTokens int64 `json:"cache_creation_tokens"`
	TotalTokens         int64 `json:"total_tokens"`
}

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

var defaultRequestStatistics = newRequestStatistics(true)

// GetRequestStatistics returns the shared statistics store.
func GetRequestStatistics() *RequestStatistics { return defaultRequestStatistics }

// NewRequestStatistics constructs an empty statistics store.
func NewRequestStatistics() *RequestStatistics {
	return newRequestStatistics(false)
}

func newRequestStatistics(async bool) *RequestStatistics {
	statistics := &RequestStatistics{
		memory: defaultMemoryRetention(),
		// Page boundaries belong to this store, including across process restarts.
		queryGeneration:   rand.Uint64(),
		apis:              make(map[string]*apiStats),
		auths:             make(map[string]*authStats),
		models:            make(map[string]*aggregateStats),
		sources:           make(map[string]*aggregateStats),
		requestsByDay:     make(map[string]int64),
		requestsByHour:    make(map[int]int64),
		tokensByDay:       make(map[string]int64),
		tokensByHour:      make(map[int]int64),
		tokenRowsByDay:    make(map[string]int64),
		tokenRowsByHour:   make(map[int]int64),
		minuteBuckets:     make(map[int64]*usageAggregateBucket),
		hourBuckets:       make(map[int64]*usageAggregateBucket),
		dayBuckets:        make(map[int64]*usageAggregateBucket),
		legacyHourBuckets: make(map[legacyHourKey]*legacyHourStats),
		authDetailIDs:     make(map[string][]uint64),
		detailLocations:   make(map[uint64]usageDetailLocation),
		stringPool:        make(map[string]internEntry),
	}
	if async {
		statistics.batch = newUsageBatcher(statistics)
	}
	return statistics
}

// Record ingests a new usage record and updates the aggregates.
func (s *RequestStatistics) Record(ctx context.Context, record coreusage.Record) {
	if s == nil {
		return
	}
	if !statisticsEnabled.Load() {
		return
	}
	timestamp := record.RequestedAt
	if timestamp.IsZero() {
		timestamp = time.Now()
	}
	detail := normaliseDetail(record.Detail)
	statsKey := record.APIKey
	if statsKey == "" {
		statsKey = resolveAPIIdentifier(ctx, record)
	}
	statsKey = strings.TrimSpace(statsKey)
	if statsKey == "" {
		statsKey = "unknown"
	}
	failed := record.Failed
	if !failed {
		failed = !resolveSuccess(ctx)
	}
	modelName := strings.TrimSpace(record.Model)
	if modelName == "" {
		modelName = "unknown"
	}
	metadata, _ := coreusage.RequestMetadataFromContext(ctx)
	requestDetail := RequestDetail{
		Media:                   record.Media,
		CorrelationIDs:          record.CorrelationIDs,
		ImageAggregation:        record.ImageAggregation,
		Execution:               record.Execution,
		Persistent:              record.Persistent,
		AttemptDetails:          record.AttemptDetails,
		Timestamp:               timestamp,
		LatencyMs:               normaliseLatency(record.Latency),
		TTFTMs:                  normaliseLatency(record.TTFT),
		FirstPacketMs:           normaliseLatency(record.FirstPacketLatency),
		Source:                  record.Source,
		ClientIP:                resolveClientIP(ctx),
		RequestMethod:           metadata.Method,
		RequestPath:             metadata.Path,
		AuthIndex:               record.AuthIndex,
		RequestServiceTier:      strings.TrimSpace(record.RequestServiceTier),
		ServiceTierSource:       strings.TrimSpace(record.ServiceTierSource),
		EffectiveServiceTier:    strings.TrimSpace(record.EffectiveServiceTier),
		ReasoningEffort:         record.ReasoningEffort,
		WorkMode:                record.WorkMode,
		ResponseModel:           strings.TrimSpace(record.ResponseModel),
		ResponseServiceTier:     strings.TrimSpace(record.ResponseServiceTier),
		Tokens:                  detail,
		Failed:                  failed,
		Stream:                  record.Stream,
		UpstreamTransport:       record.UpstreamTransport,
		PreviousEffort:          record.PreviousEffort,
		Generate:                cloneGenerateFlag(record.Generate),
		Auxiliary:               record.Auxiliary,
		FailureStage:            strings.TrimSpace(record.FailureStage),
		ErrorCode:               strings.TrimSpace(record.ErrorCode),
		StatusCode:              record.StatusCode,
		UpstreamStatusCode:      record.UpstreamStatusCode,
		ErrorType:               record.ErrorType,
		ErrorMessage:            record.ErrorMessage,
		ErrorResponse:           record.ErrorResponse,
		RequestID:               record.RequestID,
		UpstreamRequestID:       record.UpstreamRequestID,
		CredentialSelected:      record.CredentialSelected,
		UpstreamCommitted:       record.UpstreamCommitted,
		AuthRequestSlotConsumed: record.AuthRequestSlotConsumed,
	}
	if requestDetail.ResponseModel == "" {
		requestDetail.ResponseModel = strings.TrimSpace(record.Detail.ResponseModel)
	}
	if requestDetail.ResponseServiceTier == "" {
		requestDetail.ResponseServiceTier = strings.TrimSpace(record.Detail.ResponseServiceTier)
	}
	requestDetail.normalizeMedia(modelName, record.Provider)
	prepared := preparedUsageRecord{
		apiName:   statsKey,
		modelName: modelName,
		detail:    requestDetail,
	}
	if s.batch != nil {
		s.batch.enqueue(prepared)
		return
	}
	s.recordPreparedBatch([]preparedUsageRecord{prepared})
}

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
	statsKey := s.internStringLocked(record.apiName)
	modelName := s.internStringLocked(record.modelName)
	requestDetail := record.detail
	requestDetail.Source = s.internStringLocked(requestDetail.Source)
	requestDetail.ClientIP = s.internStringLocked(requestDetail.ClientIP)
	requestDetail.RequestMethod = s.internStringLocked(requestDetail.RequestMethod)
	requestDetail.RequestPath = s.internStringLocked(requestDetail.RequestPath)
	requestDetail.AuthIndex = s.internStringLocked(requestDetail.AuthIndex)
	requestDetail.RequestServiceTier = s.internStringLocked(requestDetail.RequestServiceTier)
	requestDetail.ServiceTierSource = s.internStringLocked(requestDetail.ServiceTierSource)
	requestDetail.EffectiveServiceTier = s.internStringLocked(requestDetail.EffectiveServiceTier)
	requestDetail.ResponseModel = s.internStringLocked(requestDetail.ResponseModel)
	requestDetail.ResponseServiceTier = s.internStringLocked(requestDetail.ResponseServiceTier)
	totalTokens := nonNegativeInt64(requestDetail.Tokens.TotalTokens)
	if requestDetail.countsAsRequest() {
		s.totalRequests = saturatingAddInt64(s.totalRequests, 1)
		if requestDetail.Failed {
			s.failureCount = saturatingAddInt64(s.failureCount, 1)
		} else {
			s.successCount = saturatingAddInt64(s.successCount, 1)
		}
	}
	s.totalTokens = saturatingAddInt64(s.totalTokens, totalTokens)

	stats := s.apis[statsKey]
	if stats == nil {
		stats = &apiStats{Models: make(map[string]*modelStats)}
		s.apis[statsKey] = stats
	}
	detailOffset, detailID := s.updateAPIStats(stats, modelName, requestDetail)
	requestDetail = stats.Models[modelName].Details[detailOffset]
	s.updateAuthStats(modelName, requestDetail)
	s.updateRealtimeAggregatesLocked(statsKey, modelName, requestDetail, now)
	s.indexLocationLocked(statsKey, modelName, detailOffset, detailID)
	s.insertDetailRefLocked(usageDetailRef{Timestamp: requestDetail.Timestamp, ID: detailID}, requestDetail.ImageAggregation.Role == "attempt")
	dayKey := requestDetail.Timestamp.Format("2006-01-02")
	hourKey := requestDetail.Timestamp.Hour()
	if requestDetail.countsAsRequest() {
		s.requestsByDay[dayKey] = saturatingAddInt64(s.requestsByDay[dayKey], 1)
		s.requestsByHour[hourKey] = saturatingAddInt64(s.requestsByHour[hourKey], 1)
	}
	s.tokensByDay[dayKey] = saturatingAddInt64(s.tokensByDay[dayKey], totalTokens)
	s.tokensByHour[hourKey] = saturatingAddInt64(s.tokensByHour[hourKey], totalTokens)
	s.tokenRowsByDay[dayKey] = saturatingAddInt64(s.tokenRowsByDay[dayKey], 1)
	s.tokenRowsByHour[hourKey] = saturatingAddInt64(s.tokenRowsByHour[hourKey], 1)
	s.updateLegacyHourBucketLocked(requestDetail)
	s.markChangedLocked()
}

func (s *RequestStatistics) updateAPIStats(stats *apiStats, model string, detail RequestDetail) (int, uint64) {
	modelStatsValue, ok := stats.Models[model]
	if !ok {
		modelStatsValue = &modelStats{}
		stats.Models[model] = modelStatsValue
	}
	detailOffset := len(modelStatsValue.Details)
	detail.internalID = s.allocateDetailIDLocked()
	modelStatsValue.Details = append(modelStatsValue.Details, detail)
	updateAPIAggregates(stats, modelStatsValue, detail)
	return detailOffset, detail.internalID
}

func (s *RequestStatistics) allocateDetailIDLocked() uint64 {
	s.nextDetailID++
	if s.nextDetailID == 0 {
		s.nextDetailID++
	}
	return s.nextDetailID
}

func updateAPIAggregates(stats *apiStats, modelStatsValue *modelStats, detail RequestDetail) {
	if stats == nil || modelStatsValue == nil {
		return
	}
	timing := detail.performance()
	stats.Timing.merge(timing)
	modelStatsValue.Timing.merge(timing)
	updateUsageAggregate(
		&stats.TotalRequests,
		&stats.SuccessCount,
		&stats.FailureCount,
		&stats.TotalTokens,
		&stats.Tokens,
		&detail,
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
		&detail,
	)
	if modelStatsValue.LastUsedAt.IsZero() || detail.Timestamp.After(modelStatsValue.LastUsedAt) {
		modelStatsValue.LastUsedAt = detail.Timestamp
	}
}

func (s *RequestStatistics) updateAuthStats(model string, detail RequestDetail) {
	updateAuthStatsMap(s.auths, model, detail)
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
	version, persisted := s.changeCount, s.persistedCount
	s.mu.RUnlock()
	result.Archive.sort()
	return result, version, persisted
}

func (s *RequestStatistics) snapshotLocked() StatisticsSnapshot {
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

	result.RequestsByDay = make(map[string]int64, len(s.requestsByDay))
	for k, v := range s.requestsByDay {
		result.RequestsByDay[k] = v
	}

	result.RequestsByHour = make(map[string]int64, len(s.requestsByHour))
	for hour, v := range s.requestsByHour {
		key := formatHour(hour)
		result.RequestsByHour[key] = v
	}

	result.TokensByDay = make(map[string]int64, len(s.tokensByDay))
	for k, v := range s.tokensByDay {
		result.TokensByDay[k] = v
	}

	result.TokensByHour = make(map[string]int64, len(s.tokensByHour))
	for hour, v := range s.tokensByHour {
		key := formatHour(hour)
		result.TokensByHour[key] = v
	}

	s.finishSnapshotLocked(&result)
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

type MergeResult struct {
	Added   int64 `json:"added"`
	Skipped int64 `json:"skipped"`
}

// MergeSnapshot merges an exported statistics snapshot into the current store.
// Existing data is preserved and duplicate request details are skipped.
func (s *RequestStatistics) MergeSnapshot(snapshot StatisticsSnapshot) MergeResult {
	result, _ := s.ImportSnapshot(snapshot)
	return result
}

func (s *RequestStatistics) mergePersistedSnapshot(snapshot StatisticsSnapshot) MergeResult {
	result, _ := s.mergeSnapshot(snapshot, true, false)
	return result
}

func (s *RequestStatistics) mergeSnapshotContext(ctx context.Context, snapshot StatisticsSnapshot, markPersistedIfClean, deduplicate bool) (MergeResult, error) {
	if s == nil {
		return MergeResult{}, nil
	}
	s.flushPending()
	s.mu.Lock()
	defer s.mu.Unlock()
	cleanBeforeMerge := s.changeCount == s.persistedCount
	result, errMerge := s.mergeSnapshotLocked(ctx, snapshot, deduplicate)
	if errMerge == nil && markPersistedIfClean && cleanBeforeMerge {
		s.persistedCount = s.changeCount
	}
	return result, errMerge
}

func (s *RequestStatistics) mergeSnapshot(snapshot StatisticsSnapshot, markPersistedIfClean, advanceHistory bool) (MergeResult, error) {
	result := MergeResult{}
	if s == nil {
		return result, nil
	}
	s.flushPending()

	s.mu.Lock()
	defer s.mu.Unlock()
	cleanBeforeMerge := s.changeCount == s.persistedCount
	result, err := s.mergeSnapshotLocked(context.Background(), snapshot, true)
	if err != nil {
		return result, err
	}
	if advanceHistory && result.Added > 0 {
		s.historyGeneration++
	}
	if markPersistedIfClean && cleanBeforeMerge {
		s.persistedCount = s.changeCount
	}
	return result, nil
}

func (s *RequestStatistics) mergeSnapshotLocked(ctx context.Context, snapshot StatisticsSnapshot, deduplicate bool) (MergeResult, error) {
	result := MergeResult{}
	select {
	case <-ctx.Done():
		return result, ctx.Err()
	default:
	}
	now := time.Now().UTC()
	snapshot.restoreLegacyTotals()
	if err := snapshot.Archive.validate(); err != nil {
		return result, err
	}
	snap := snapshot.Archive
	var seen map[[sha256.Size]byte]struct{}
	if deduplicate {
		var err error
		snap, result, err = s.planArchiveImportLocked(snapshot, now)
		if err != nil {
			return MergeResult{}, err
		}
		seen = make(map[[sha256.Size]byte]struct{}, len(s.detailLocations))
		for apiName, stats := range s.apis {
			if stats == nil {
				continue
			}
			for modelName, modelStatsValue := range stats.Models {
				if modelStatsValue == nil {
					continue
				}
				for _, detail := range modelStatsValue.Details {
					seen[dedupKey(apiName, modelName, detail)] = struct{}{}
				}
			}
		}
		if s.archive.overlapsNewDetails(snapshot, seen) {
			return MergeResult{}, ErrUsageArchiveOverlap
		}
	}
	s.mergeArchiveLocked(snap, now)
	processed := 0
	for apiName, apiSnapshot := range snapshot.APIs {
		apiName = strings.TrimSpace(apiName)
		if apiName == "" {
			continue
		}
		for modelName, modelSnapshot := range apiSnapshot.Models {
			modelName = strings.TrimSpace(modelName)
			if modelName == "" {
				modelName = "unknown"
			}
			for _, detail := range modelSnapshot.Details {
				processed++
				if processed%1024 == 0 {
					select {
					case <-ctx.Done():
						return result, ctx.Err()
					default:
					}
				}
				detail.Tokens = normaliseTokenStats(detail.Tokens)
				if detail.LatencyMs < 0 {
					detail.LatencyMs = 0
				}
				if detail.Timestamp.IsZero() {
					detail.Timestamp = time.Now()
				}
				if deduplicate {
					key := dedupKey(apiName, modelName, detail)
					if _, exists := seen[key]; exists {
						result.Skipped++
						continue
					}
					seen[key] = struct{}{}
				}
				stats := s.apis[apiName]
				if stats == nil {
					stats = &apiStats{Models: make(map[string]*modelStats)}
					s.apis[apiName] = stats
				}
				s.recordImported(apiName, modelName, stats, detail, now)
				result.Added++
				if result.Added%statisticsStreamBatchSize == 0 {
					s.retainDetailsLocked(now)
				}
			}
		}
	}
	if result.Added > 0 {
		s.sortDetailIndexLocked()
		s.pruneTimeBucketsLocked(now)
		s.retainDetailsLocked(now)
	}
	select {
	case <-ctx.Done():
		return result, ctx.Err()
	default:
	}
	return result, nil
}

// ApplyPreparedRestore atomically installs a fully built persisted store and
// replays the small live window collected while it was loading. A destructive
// mutation after expectedHistoryGeneration makes the restore stale.
func (s *RequestStatistics) ApplyPreparedRestore(prepared *RequestStatistics, expectedHistoryGeneration uint64) (MergeResult, bool) {
	if s == nil || prepared == nil || s == prepared {
		return MergeResult{}, false
	}
	s.flushPending()
	prepared.flushPending()

	prepared.mu.Lock()
	defer prepared.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.historyGeneration != expectedHistoryGeneration {
		return MergeResult{}, false
	}

	if len(s.restoreRemovals) > 0 {
		if prepared.removeAuthIndexesLocked(s.restoreRemovals) > 0 {
			prepared.markChangedLocked()
		}
	}
	// Preserve (timestamp, insertion ID) order independently of per-model
	// slice swaps. Borrow the detached live store instead of copying its payloads.
	s.sortDetailIndexLocked()
	live := RequestStatistics{apis: s.apis, detailLocations: s.detailLocations, detailIndex: s.detailIndex, archive: s.archive}
	liveChangeCount := s.changeCount
	historyGeneration := s.historyGeneration
	s.adoptPreparedLocked(prepared)
	if s.changeCount < liveChangeCount {
		s.changeCount = liveChangeCount
	}
	if s.persistedCount > s.changeCount {
		s.persistedCount = s.changeCount
	}
	s.historyGeneration = historyGeneration
	now := time.Now().UTC()
	s.mergeArchiveLocked(live.archive.snapshot(), now)
	result := MergeResult{}
	for _, ref := range live.detailIndex {
		d, loc := live.lookupDetailLocked(ref.ID)
		if d == nil {
			continue
		}
		stats := s.apis[loc.API]
		if stats == nil {
			stats = &apiStats{Models: make(map[string]*modelStats)}
			s.apis[loc.API] = stats
		}
		s.recordImported(loc.API, loc.Model, stats, *d, now)
		result.Added++
		if result.Added%statisticsStreamBatchSize == 0 {
			s.retainDetailsLocked(now)
		}
	}
	s.retainDetailsLocked(now)
	s.pruneTimeBucketsLocked(now)
	return result, true
}

func (s *RequestStatistics) adoptPreparedLocked(prepared *RequestStatistics) {
	s.queryGeneration++
	s.totalRequests = prepared.totalRequests
	s.successCount = prepared.successCount
	s.failureCount = prepared.failureCount
	s.totalTokens = prepared.totalTokens
	s.tokens = prepared.tokens
	s.changeCount = prepared.changeCount
	s.persistedCount = prepared.persistedCount
	s.apis = prepared.apis
	s.auths = prepared.auths
	s.models = prepared.models
	s.sources = prepared.sources
	s.oldestAt = prepared.oldestAt
	s.newestAt = prepared.newestAt
	s.dayOnlyFutureOldest = prepared.dayOnlyFutureOldest
	s.dayOnlyFutureNewest = prepared.dayOnlyFutureNewest
	s.requestsByDay = prepared.requestsByDay
	s.requestsByHour = prepared.requestsByHour
	s.tokensByDay = prepared.tokensByDay
	s.tokensByHour = prepared.tokensByHour
	s.tokenRowsByDay = prepared.tokenRowsByDay
	s.tokenRowsByHour = prepared.tokenRowsByHour
	s.minuteBuckets = prepared.minuteBuckets
	s.hourBuckets = prepared.hourBuckets
	s.dayBuckets = prepared.dayBuckets
	s.detailIndex = prepared.detailIndex
	s.detailIndexDirty = prepared.detailIndexDirty
	s.detailIndexSorted = prepared.detailIndexSorted
	s.imageAttempts = prepared.imageAttempts
	s.imageAttemptsSorted = prepared.imageAttemptsSorted
	s.detailLocations = prepared.detailLocations
	s.detailIndexTombstones = prepared.detailIndexTombstones
	s.removedDeliveries = prepared.removedDeliveries
	s.nextDetailID = prepared.nextDetailID
	s.authDetailIDs = prepared.authDetailIDs
	s.requestDetailIDs = prepared.requestDetailIDs
	s.stringPool = prepared.stringPool
	s.lastPrunedMinute = prepared.lastPrunedMinute
	s.legacyHourBuckets = prepared.legacyHourBuckets
	s.archive = prepared.archive
	s.consumedPending = prepared.consumedPending
	s.disk = diskWindowState{}
	s.invalidateFailuresLocked()
	s.memory.resetWindow()
	s.memory.tailMin = prepared.memory.tailMin
}

// HasPendingPersistence reports whether there are in-memory changes that have
// not been written to the snapshot file yet.
func (s *RequestStatistics) HasPendingPersistence() bool {
	if s == nil {
		return false
	}
	s.flushPending()
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.changeCount != s.persistedCount
}

// MarkPersisted advances the persisted counter to the provided snapshot
// version. Newer in-memory changes remain pending.
func (s *RequestStatistics) MarkPersisted(version uint64) {
	if s == nil {
		return
	}
	s.flushPending()
	s.mu.Lock()
	defer s.mu.Unlock()
	if version > s.changeCount {
		version = s.changeCount
	}
	if version > s.persistedCount {
		s.persistedCount = version
	}
}

// MarkAllPersisted marks the current in-memory state as already persisted.
func (s *RequestStatistics) MarkAllPersisted() {
	if s == nil {
		return
	}
	s.flushPending()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.persistedCount = s.changeCount
}

// Clear removes all in-memory request statistics and marks the store changed.
func (s *RequestStatistics) Clear() StatisticsSnapshot {
	previous, _, _ := s.clearWithState()
	return previous
}

func (s *RequestStatistics) clearWithState() (StatisticsSnapshot, StatisticsSnapshot, uint64) {
	if s == nil {
		return StatisticsSnapshot{}, StatisticsSnapshot{}, 0
	}
	s.flushPending()
	s.mu.Lock()
	defer s.mu.Unlock()

	previous := s.snapshotLocked()
	s.resetLocked()
	s.historyGeneration++
	s.markChangedLocked()
	return previous, s.snapshotLocked(), s.changeCount
}

func (s *RequestStatistics) clearMetaWithState() (MetaSnapshot, uint64) {
	if s == nil {
		return MetaSnapshot{}, 0
	}
	s.flushPending()
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	previous := s.metaLocked(now)
	s.resetLocked()
	s.historyGeneration++
	s.markChangedLocked()
	return previous, s.changeCount
}

func (s *RequestStatistics) resetLocked() {
	s.archive = nil
	s.consumedPending = ""
	s.disk = diskWindowState{}
	s.memory.resetWindow()
	s.invalidateFailuresLocked()
	s.queryGeneration++
	s.totalRequests = 0
	s.successCount = 0
	s.failureCount = 0
	s.totalTokens = 0
	s.tokens = TokenStats{}
	s.apis = make(map[string]*apiStats)
	s.auths = make(map[string]*authStats)
	s.models = make(map[string]*aggregateStats)
	s.sources = make(map[string]*aggregateStats)
	s.oldestAt = time.Time{}
	s.newestAt = time.Time{}
	s.dayOnlyFutureOldest = time.Time{}
	s.dayOnlyFutureNewest = time.Time{}
	s.requestsByDay = make(map[string]int64)
	s.requestsByHour = make(map[int]int64)
	s.tokensByDay = make(map[string]int64)
	s.tokensByHour = make(map[int]int64)
	s.tokenRowsByDay = make(map[string]int64)
	s.tokenRowsByHour = make(map[int]int64)
	s.minuteBuckets = make(map[int64]*usageAggregateBucket)
	s.hourBuckets = make(map[int64]*usageAggregateBucket)
	s.dayBuckets = make(map[int64]*usageAggregateBucket)
	s.legacyHourBuckets = make(map[legacyHourKey]*legacyHourStats)
	s.detailIndex = nil
	s.imageAttempts = nil
	s.imageAttemptsSorted = 0
	s.detailIndexDirty = false
	s.detailIndexSorted = 0
	s.detailLocations = make(map[uint64]usageDetailLocation)
	s.detailIndexTombstones = 0
	s.removedDeliveries = nil
	s.nextDetailID = 0
	s.authDetailIDs = make(map[string][]uint64)
	s.requestDetailIDs = nil
	s.stringPool = make(map[string]internEntry)
	s.lastPrunedMinute = 0
}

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
	if s.restoreRemovals != nil {
		for id := range indexSet {
			s.restoreRemovals[id] = struct{}{}
		}
	} else {
		s.historyGeneration++
	}
	if removed == 0 {
		return 0
	}
	s.markChangedLocked()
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
	for authIndex := range s.authDetailIDs {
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
	s.historyGeneration++
	s.markChangedLocked()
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
		for _, detailID := range s.authDetailIDs[authIndex] {
			detail, location, ok := s.detailForIDLocked(detailID)
			if !ok || normalizeUsageDimension(detail.AuthIndex) != authIndex {
				continue
			}
			stats := s.apis[location.API]
			modelStatsValue := stats.Models[location.Model]
			affectedAPIs[location.API] = struct{}{}
			affectedSeries[usageSeriesKey{API: location.API, Model: location.Model}] = struct{}{}
			affectedModels[location.Model] = struct{}{}
			source := normalizeUsageDimension(detail.Source)
			affectedSources[source] = struct{}{}
			affectedMinuteBuckets[truncateAggregateTime(detail.Timestamp, time.Minute).Unix()] = struct{}{}
			affectedHourBuckets[truncateAggregateTime(detail.Timestamp, time.Hour).Unix()] = struct{}{}
			affectedDayBuckets[truncateAggregateTime(detail.Timestamp, 24*time.Hour).Unix()] = struct{}{}
			if detail.Timestamp.Equal(s.oldestAt) || detail.Timestamp.Equal(s.newestAt) {
				extremeRemoved = true
			}
			if detail.Timestamp.Equal(s.dayOnlyFutureOldest) || detail.Timestamp.Equal(s.dayOnlyFutureNewest) {
				futureExtremeRemoved = true
			}
			s.unlinkTimeIDsLocked(&detail, location)
			s.removeDetailAggregatesLocked(location.API, location.Model, stats, modelStatsValue, detail, false)
			s.removeDetailAtLocked(modelStatsValue, location, detailID)
			if len(modelStatsValue.Details) == 0 {
				delete(stats.Models, location.Model)
			}
			if len(stats.Models) == 0 {
				delete(s.apis, location.API)
			}
			removed++
		}
	}
	if removed == 0 {
		return 0
	}
	for authIndex := range indexSet {
		delete(s.authDetailIDs, authIndex)
		delete(s.auths, authIndex)
	}
	s.restoreAffectedAggregateTimesLocked(affectedAPIs, affectedSeries, affectedModels, affectedSources, affectedMinuteBuckets, affectedHourBuckets, affectedDayBuckets)
	if extremeRemoved || futureExtremeRemoved {
		s.restoreDetailRangeTimesLocked(extremeRemoved, futureExtremeRemoved)
	}
	s.compactDetailIndexLocked()
	s.maybeReleaseHistoryCapacityLocked()
	s.restoreArchiveBoundsLocked()
	s.invalidateFailuresLocked()
	return removed
}

func (s *RequestStatistics) removeDetailAtLocked(modelStatsValue *modelStats, location usageDetailLocation, detailID uint64) {
	if modelStatsValue == nil || location.Offset >= uint32(len(modelStatsValue.Details)) {
		return
	}
	// A large batch is compacted before releasing the write lock.
	if s.detailIndexTombstones < usageDetailCompactionThreshold {
		if row := &modelStatsValue.Details[location.Offset]; row.ImageAggregation.Role != "attempt" {
			s.removedDeliveries = append(s.removedDeliveries, row.Timestamp)
		}
	}
	s.dropRowLocked(modelStatsValue, location, detailID)
	s.detailIndexTombstones++
}

func (s *RequestStatistics) dropRowLocked(modelStatsValue *modelStats, location usageDetailLocation, detailID uint64) {
	row := &modelStatsValue.Details[location.Offset]
	if row.RequestID != "" {
		key := requestIDBucket(row.RequestID)
		ids := s.unlinkIDLocked(s.requestDetailIDs[key], location, requestSlot, detailID)
		if len(ids) == 0 {
			delete(s.requestDetailIDs, key)
			if len(s.requestDetailIDs) == 0 {
				s.requestDetailIDs = nil
			}
		} else {
			s.requestDetailIDs[key] = ids
		}
	}
	s.releaseStringsLocked(location.API, location.Model, row)
	lastOffset := len(modelStatsValue.Details) - 1
	if int(location.Offset) != lastOffset {
		moved := modelStatsValue.Details[lastOffset]
		modelStatsValue.Details[location.Offset] = moved
		if movedLocation, ok := s.detailLocations[moved.internalID]; ok {
			movedLocation.Offset = location.Offset
			s.detailLocations[moved.internalID] = movedLocation
		}
	}
	modelStatsValue.Details[lastOffset] = RequestDetail{}
	modelStatsValue.Details = modelStatsValue.Details[:lastOffset]
	delete(s.detailLocations, detailID)
	modelStatsValue.Details = shrinkHistorySlice(modelStatsValue.Details)
}

func (s *RequestStatistics) removeDetailAggregatesLocked(apiName, modelName string, stats *apiStats, modelStatsValue *modelStats, detail RequestDetail, oldest bool) {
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
	s.removeFromTimeBucketLocked(s.dayBuckets, 24*time.Hour, apiName, modelName, detail)
	s.removeFromTimeBucketLocked(s.hourBuckets, time.Hour, apiName, modelName, detail)
	s.removeFromTimeBucketLocked(s.minuteBuckets, time.Minute, apiName, modelName, detail)
	dayKey := detail.Timestamp.Format("2006-01-02")
	hourKey := detail.Timestamp.Hour()
	if detail.countsAsRequest() {
		subtractStringCounter(s.requestsByDay, dayKey, 1)
		subtractIntCounter(s.requestsByHour, hourKey, 1)
	}
	totalTokens := nonNegativeInt64(detail.Tokens.TotalTokens)
	subtractTokenStringCounter(s.tokensByDay, s.tokenRowsByDay, dayKey, totalTokens)
	subtractTokenIntCounter(s.tokensByHour, s.tokenRowsByHour, hourKey, totalTokens)
	s.removeLegacyHourEntryLocked(detail)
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

func (s *RequestStatistics) restoreAffectedAggregateTimesLocked(
	affectedAPIs map[string]struct{}, affectedSeries map[usageSeriesKey]struct{}, affectedModels, affectedSources map[string]struct{},
	affectedMinuteBuckets, affectedHourBuckets, affectedDayBuckets map[int64]struct{},
) {
	s.restoreAffectedBucketTimesLocked(s.minuteBuckets, affectedMinuteBuckets)
	s.restoreAffectedBucketTimesLocked(s.hourBuckets, affectedHourBuckets)
	s.restoreAffectedBucketTimesLocked(s.dayBuckets, affectedDayBuckets)
	for series := range affectedSeries {
		stats := s.apis[series.API]
		if stats == nil {
			continue
		}
		modelStatsValue := stats.Models[series.Model]
		if modelStatsValue == nil || !modelStatsValue.LastUsedAt.IsZero() {
			continue
		}
		for _, bucket := range s.dayBuckets {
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
		for _, bucket := range s.dayBuckets {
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
		for _, bucket := range s.dayBuckets {
			if bucket == nil {
				continue
			}
			if bucketAggregate := bucket.Sources[source]; bucketAggregate != nil {
				touchTime(&aggregate.LastUsedAt, bucketAggregate.LastUsedAt)
			}
		}
	}
}

func (s *RequestStatistics) restoreAffectedBucketTimesLocked(buckets map[int64]*usageAggregateBucket, affected map[int64]struct{}) {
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

func (s *RequestStatistics) restoreDetailRangeTimesLocked(restoreExtremes, restoreFutureExtremes bool) {
	if restoreExtremes {
		s.oldestAt = time.Time{}
		s.newestAt = time.Time{}
	}
	if restoreFutureExtremes {
		s.dayOnlyFutureOldest = time.Time{}
		s.dayOnlyFutureNewest = time.Time{}
	}
	if !restoreExtremes && !restoreFutureExtremes {
		return
	}
	if restoreExtremes {
		oldestKey, newestKey, ok := aggregateBucketKeyBounds(s.dayBuckets, func(bucket *usageAggregateBucket) bool {
			return bucket != nil && !bucket.Total.LastUsedAt.IsZero()
		})
		if ok {
			s.scanBucketDetailTimesLocked(s.dayBuckets[oldestKey], time.Time{}, &s.oldestAt, nil)
			s.scanBucketDetailTimesLocked(s.dayBuckets[newestKey], time.Time{}, nil, &s.newestAt)
		}
	}
	if restoreFutureExtremes {
		cutoff := time.Now().UTC().Add(usageFutureTolerance)
		oldestKey, newestKey, ok := aggregateBucketKeyBounds(s.dayBuckets, func(bucket *usageAggregateBucket) bool {
			return bucket != nil && bucket.Total.LastUsedAt.After(cutoff)
		})
		if ok {
			s.scanBucketDetailTimesLocked(s.dayBuckets[oldestKey], cutoff, &s.dayOnlyFutureOldest, nil)
			s.scanBucketDetailTimesLocked(s.dayBuckets[newestKey], cutoff, nil, &s.dayOnlyFutureNewest)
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

func (s *RequestStatistics) scanBucketDetailTimesLocked(bucket *usageAggregateBucket, after time.Time, oldest, newest *time.Time) {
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

func (s *RequestStatistics) removeLegacyHourEntryLocked(detail RequestDetail) {
	key := localHourKey(detail.Timestamp)
	stats := s.legacyHourBuckets[key]
	if stats == nil {
		return
	}
	stats.Rows--
	if stats.Rows <= 0 {
		delete(s.legacyHourBuckets, key)
		return
	}
	if detail.countsAsRequest() {
		stats.Requests = subtractNonNegativeInt64(stats.Requests, 1)
	}
	stats.Tokens = subtractNonNegativeInt64(stats.Tokens, detail.Tokens.TotalTokens)
}

func (s *RequestStatistics) removeFromTimeBucketLocked(buckets map[int64]*usageAggregateBucket, step time.Duration, apiName, modelName string, detail RequestDetail) {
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

func (s *RequestStatistics) recordImported(apiName, modelName string, stats *apiStats, detail RequestDetail, now time.Time) {
	detail.normalizeImportedEvidence()
	detail.normalizeMedia(modelName, "")
	detail.Generate = cloneGenerateFlag(detail.Generate)
	detail.Tokens.ModalityTokens = detail.Tokens.ModalityTokens.Clone()
	apiName = s.internStringLocked(apiName)
	modelName = s.internStringLocked(modelName)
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
	totalTokens := detail.Tokens.TotalTokens
	if totalTokens < 0 {
		totalTokens = 0
	}

	if detail.countsAsRequest() {
		s.totalRequests = saturatingAddInt64(s.totalRequests, 1)
		if detail.Failed {
			s.failureCount = saturatingAddInt64(s.failureCount, 1)
		} else {
			s.successCount = saturatingAddInt64(s.successCount, 1)
		}
	}
	s.totalTokens = saturatingAddInt64(s.totalTokens, totalTokens)

	detailOffset, detailID := s.updateAPIStats(stats, modelName, detail)
	detail = stats.Models[modelName].Details[detailOffset]
	s.updateAuthStats(modelName, detail)
	s.updateRealtimeAggregatesLocked(apiName, modelName, detail, now)
	s.indexLocationLocked(apiName, modelName, detailOffset, detailID)
	s.insertDetailRefLocked(usageDetailRef{Timestamp: detail.Timestamp, ID: detailID}, detail.ImageAggregation.Role == "attempt")

	dayKey := detail.Timestamp.Format("2006-01-02")
	hourKey := detail.Timestamp.Hour()

	if detail.countsAsRequest() {
		s.requestsByDay[dayKey] = saturatingAddInt64(s.requestsByDay[dayKey], 1)
		s.requestsByHour[hourKey] = saturatingAddInt64(s.requestsByHour[hourKey], 1)
	}
	s.tokensByDay[dayKey] = saturatingAddInt64(s.tokensByDay[dayKey], totalTokens)
	s.tokensByHour[hourKey] = saturatingAddInt64(s.tokensByHour[hourKey], totalTokens)
	s.tokenRowsByDay[dayKey] = saturatingAddInt64(s.tokenRowsByDay[dayKey], 1)
	s.tokenRowsByHour[hourKey] = saturatingAddInt64(s.tokenRowsByHour[hourKey], 1)
	s.updateLegacyHourBucketLocked(detail)
	s.markChangedLocked()
}

func (s *RequestStatistics) rebuildLocked() {
	s.memory.resetWindow()
	s.invalidateFailuresLocked()
	s.queryGeneration++
	s.totalRequests = 0
	s.successCount = 0
	s.failureCount = 0
	s.totalTokens = 0
	s.tokens = TokenStats{}
	s.requestsByDay = make(map[string]int64)
	s.requestsByHour = make(map[int]int64)
	s.tokensByDay = make(map[string]int64)
	s.tokensByHour = make(map[int]int64)
	s.tokenRowsByDay = make(map[string]int64)
	s.tokenRowsByHour = make(map[int]int64)
	s.auths = make(map[string]*authStats)
	s.models = make(map[string]*aggregateStats)
	s.sources = make(map[string]*aggregateStats)
	s.oldestAt = time.Time{}
	s.newestAt = time.Time{}
	s.dayOnlyFutureOldest = time.Time{}
	s.dayOnlyFutureNewest = time.Time{}
	s.minuteBuckets = make(map[int64]*usageAggregateBucket)
	s.hourBuckets = make(map[int64]*usageAggregateBucket)
	s.dayBuckets = make(map[int64]*usageAggregateBucket)
	s.legacyHourBuckets = make(map[legacyHourKey]*legacyHourStats)
	s.detailIndex = nil
	s.imageAttempts = nil
	s.imageAttemptsSorted = 0
	s.detailIndexDirty = false
	s.detailIndexSorted = 0
	s.detailLocations = make(map[uint64]usageDetailLocation)
	s.detailIndexTombstones = 0
	s.removedDeliveries = nil
	s.nextDetailID = 0
	s.authDetailIDs = make(map[string][]uint64)
	s.stringPool = make(map[string]internEntry)
	s.lastPrunedMinute = 0
	now := time.Now().UTC()

	for apiName, stats := range s.apis {
		if stats == nil {
			delete(s.apis, apiName)
			continue
		}
		stats.TotalRequests = 0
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
				detail.Tokens = normaliseTokenStats(detail.Tokens)
				if detail.LatencyMs < 0 {
					detail.LatencyMs = 0
				}
				if detail.Timestamp.IsZero() {
					detail.Timestamp = time.Now()
				}
				detail.normalizeMedia(modelName, "")
				detail.internalID = s.allocateDetailIDLocked()
				modelStatsValue.Details[idx] = detail

				totalTokens := nonNegativeInt64(detail.Tokens.TotalTokens)
				if detail.countsAsRequest() {
					s.totalRequests = saturatingAddInt64(s.totalRequests, 1)
					if detail.Failed {
						s.failureCount = saturatingAddInt64(s.failureCount, 1)
					} else {
						s.successCount = saturatingAddInt64(s.successCount, 1)
					}
				}
				s.totalTokens = saturatingAddInt64(s.totalTokens, totalTokens)

				updateAPIAggregates(stats, modelStatsValue, detail)
				s.updateAuthStats(modelName, detail)
				s.updateRealtimeAggregatesLocked(apiName, modelName, detail, now)
				s.internStringLocked(apiName)
				s.internStringLocked(modelName)

				dayKey := detail.Timestamp.Format("2006-01-02")
				hourKey := detail.Timestamp.Hour()
				if detail.countsAsRequest() {
					s.requestsByDay[dayKey] = saturatingAddInt64(s.requestsByDay[dayKey], 1)
					s.requestsByHour[hourKey] = saturatingAddInt64(s.requestsByHour[hourKey], 1)
				}
				s.tokensByDay[dayKey] = saturatingAddInt64(s.tokensByDay[dayKey], totalTokens)
				s.tokensByHour[hourKey] = saturatingAddInt64(s.tokensByHour[hourKey], totalTokens)
				s.tokenRowsByDay[dayKey] = saturatingAddInt64(s.tokenRowsByDay[dayKey], 1)
				s.tokenRowsByHour[hourKey] = saturatingAddInt64(s.tokenRowsByHour[hourKey], 1)
				s.updateLegacyHourBucketLocked(detail)
			}
		}
		if len(stats.Models) == 0 {
			delete(s.apis, apiName)
		}
	}
	s.rebuildDetailIndexLocked()
	s.restoreArchiveBoundsLocked()
	s.pruneTimeBucketsLocked(now)
}

func (s *RequestStatistics) markChangedLocked() {
	s.changeCount++
}

func dedupKey(apiName, modelName string, detail RequestDetail) [sha256.Size]byte {
	timestamp := detail.Timestamp.UTC().Format(time.RFC3339Nano)
	tokens := normaliseTokenStats(detail.Tokens)
	key := fmt.Sprintf(
		"%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%t|%t|%d|%d|%d|%d|%d|%d",
		apiName,
		modelName,
		timestamp,
		detail.Source,
		strings.TrimSpace(detail.ClientIP),
		detail.AuthIndex,
		strings.TrimSpace(detail.RequestServiceTier),
		strings.TrimSpace(detail.ResponseServiceTier),
		detail.RequestMethod,
		detail.RequestPath,
		detail.Failed,
		detail.Auxiliary,
		tokens.InputTokens,
		tokens.OutputTokens,
		tokens.ReasoningTokens,
		tokens.CachedTokens,
		tokens.CacheCreationTokens,
		tokens.TotalTokens,
	)
	if tier := comparableTier(detail.EffectiveServiceTier); tier != "" {
		key += "|outbound|" + tier
	} else if detail.omittedServiceTier() {
		key += "|outbound|omitted"
	} else if raw := strings.TrimSpace(detail.EffectiveServiceTier); raw != "" {
		key += fmt.Sprintf("|outbound|%q", raw)
	}
	if detail.RequestID != "" {
		key += fmt.Sprintf("|request|%q", detail.RequestID)
	}
	if detail.CorrelationIDs != (coreusage.CorrelationIDs{}) {
		key += fmt.Sprintf("|client|%q|%q|%q", detail.SessionID, detail.ParentSessionID, detail.ClientRequestID)
	}
	if detail.ImageAggregation.Role != "" {
		key += fmt.Sprintf("|%s|%s|%d|%d", detail.ImageAggregation.Role, detail.ImageAggregation.BatchID, detail.ImageAggregation.ImageIndex, detail.ImageAggregation.AttemptIndex)
	}
	if m := detail.Media; m != nil && (m.Seconds > 0 || m.ActiveSeconds > 0 || m.StandbySeconds > 0 || m.VideoSeconds > 0) {
		key += fmt.Sprintf("|time|%g|%g|%g|%g|%t", m.Seconds, m.ActiveSeconds, m.StandbySeconds, m.VideoSeconds, m.Project)
	}
	return sha256.Sum256([]byte(key))
}

func resolveAPIIdentifier(ctx context.Context, record coreusage.Record) string {
	if metadata, ok := coreusage.RequestMetadataFromContext(ctx); ok {
		if metadata.APIIdentifier != "" {
			return metadata.APIIdentifier
		}
		if record.Provider != "" {
			return record.Provider
		}
		return "unknown"
	}
	if ctx != nil {
		if ginCtx, ok := ctx.Value("gin").(*gin.Context); ok && ginCtx != nil {
			path := ginCtx.FullPath()
			if path == "" && ginCtx.Request != nil {
				path = ginCtx.Request.URL.Path
			}
			method := ""
			if ginCtx.Request != nil {
				method = ginCtx.Request.Method
			}
			if path != "" {
				if method != "" {
					return method + " " + path
				}
				return path
			}
		}
	}
	if record.Provider != "" {
		return record.Provider
	}
	return "unknown"
}

func resolveSuccess(ctx context.Context) bool {
	// Captured HTTP requests use the producer's explicit Record.Failed outcome.
	// The consumer may run before headers are written or after Gin is reused.
	if _, captured := coreusage.RequestMetadataFromContext(ctx); captured {
		return true
	}
	if ctx == nil {
		return true
	}
	ginCtx, ok := ctx.Value("gin").(*gin.Context)
	if !ok || ginCtx == nil {
		return true
	}
	status := ginCtx.Writer.Status()
	if status == 0 {
		return true
	}
	return status < httpStatusBadRequest
}

func resolveClientIP(ctx context.Context) string {
	if metadata, ok := coreusage.RequestMetadataFromContext(ctx); ok {
		return metadata.ClientIP
	}
	if ctx == nil {
		return ""
	}
	ginCtx, ok := ctx.Value("gin").(*gin.Context)
	if !ok || ginCtx == nil {
		return ""
	}
	return logging.ResolveClientIP(ginCtx)
}

const httpStatusBadRequest = 400

func normaliseDetail(detail coreusage.Detail) TokenStats {
	tokens := TokenStats{
		ModalityTokens:      detail.ModalityTokens.Clone(),
		InputTokens:         detail.InputTokens,
		OutputTokens:        detail.OutputTokens,
		ReasoningTokens:     detail.ReasoningTokens,
		CachedTokens:        detail.CachedTokens,
		CacheCreationTokens: detail.CacheCreationTokens,
		TotalTokens:         detail.TotalTokens,
	}
	return normaliseTokenStats(tokens)
}

func normaliseTokenStats(tokens TokenStats) TokenStats {
	tokens.InputTokens = nonNegativeInt64(tokens.InputTokens)
	tokens.OutputTokens = nonNegativeInt64(tokens.OutputTokens)
	tokens.ReasoningTokens = nonNegativeInt64(tokens.ReasoningTokens)
	tokens.CachedTokens = nonNegativeInt64(tokens.CachedTokens)
	tokens.CacheCreationTokens = nonNegativeInt64(tokens.CacheCreationTokens)
	tokens.TotalTokens = nonNegativeInt64(tokens.TotalTokens)
	if tokens.TotalTokens == 0 {
		input := maxUsageTokenCount(tokens.InputTokens, tokens.CachedTokens, tokens.CacheCreationTokens)
		output := maxUsageTokenCount(tokens.OutputTokens, tokens.ReasoningTokens)
		tokens.TotalTokens = saturatingAddInt64(input, output)
	}
	return tokens
}

func maxUsageTokenCount(values ...int64) int64 {
	var maximum int64
	for _, value := range values {
		if value > maximum {
			maximum = value
		}
	}
	return maximum
}

func normaliseLatency(latency time.Duration) int64 {
	if latency <= 0 {
		return 0
	}
	return latency.Milliseconds()
}

func formatHour(hour int) string {
	if hour < 0 {
		hour = 0
	}
	hour = hour % 24
	return fmt.Sprintf("%02d", hour)
}
