// Package usage provides usage tracking and logging functionality for the CLI Proxy API server.
// It includes plugins for monitoring API usage, token consumption, and other metrics
// to help with observability and billing purposes.
package usage

import (
	"context"
	"fmt"
	"strings"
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
	apiFallback := statsKey == ""
	if apiFallback {
		statsKey = resolveAPIIdentifier(ctx, record)
	}
	statsKey = strings.TrimSpace(statsKey)
	if statsKey == "" {
		statsKey = "unknown"
		apiFallback = true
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
		SourceIsAccount:         record.SourceIsAccount,
		APIFallback:             apiFallback,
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
