package management

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
)

type usageExportPayload struct {
	Version    int                      `json:"version"`
	ExportedAt time.Time                `json:"exported_at"`
	Usage      usage.StatisticsSnapshot `json:"usage"`
}

var errUsageStoreChanged = errors.New("usage store changed during import")

type usageImportPayload struct {
	Version int                      `json:"version"`
	Usage   usage.StatisticsSnapshot `json:"usage"`
}

// GetUsageStatistics returns the in-memory request statistics snapshot.
func (reports UsageReports) GetUsageStatistics(c *gin.Context) {
	h := reports.open()
	var snapshot usage.StatisticsSnapshot
	if stats := h.stats; stats != nil {
		snapshot = stats.Snapshot()
	}
	c.JSON(http.StatusOK, gin.H{
		"usage":           snapshot,
		"failed_requests": snapshot.FailureCount,
	})
}

// GetUsageMeta returns the smallest usage statistics view for frontend refresh checks.
func (reports UsageReports) GetUsageMeta(c *gin.Context) {
	h := reports.open()
	var meta usage.MetaSnapshot
	if stats := h.stats; stats != nil {
		meta = stats.Meta()
	}
	c.JSON(http.StatusOK, gin.H{
		"usage":           meta,
		"failed_requests": meta.FailureCount,
	})
}

// ClearUsageStatistics removes all request usage statistics and persists the empty state.
func (h *Handler) ClearUsageStatistics(c *gin.Context) {
	history := h.usageHistory(h.currentConfig())
	stats, dispatcher := history.stats, history.dispatcher
	if stats == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "usage statistics unavailable"})
		return
	}
	if active := h.usagePruneTaskManagerSnapshot().history().Active; active != nil {
		c.JSON(http.StatusConflict, gin.H{
			"error":   "usage prune task is already running",
			"code":    "usage_prune_in_progress",
			"task_id": active.TaskID,
		})
		return
	}
	if err := dispatcher.Barrier(c.Request.Context()); err != nil {
		status, message := usageBarrierErrorResponse(err)
		c.JSON(status, gin.H{"error": message})
		return
	}
	path := history.path
	previous, err := usage.ClearAndPersistRequestStatisticsMeta(path, stats)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"cleared": true,
			"error":   "failed to persist cleared usage statistics",
		})
		return
	}
	meta := stats.Meta()
	c.JSON(http.StatusOK, gin.H{
		"cleared":                true,
		"version":                meta.Version,
		"total_requests_before":  previous.TotalRequests,
		"success_count_before":   previous.SuccessCount,
		"failure_count_before":   previous.FailureCount,
		"total_tokens_before":    previous.TotalTokens,
		"total_requests_after":   meta.TotalRequests,
		"success_count_after":    meta.SuccessCount,
		"failure_count_after":    meta.FailureCount,
		"total_tokens_after":     meta.TotalTokens,
		"failed_requests_before": previous.FailureCount,
		"failed_requests_after":  meta.FailureCount,
	})
}

func usageBarrierErrorResponse(err error) (int, string) {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return http.StatusRequestTimeout, "usage statistics clear canceled"
	}
	return http.StatusServiceUnavailable, "usage statistics queue unavailable"
}

// GetUsageSummary returns aggregated usage statistics without request details.
func (reports UsageReports) GetUsageSummary(c *gin.Context) {
	h := reports.open()
	timeRange, ok := parseUsageTimeRange(c)
	if !ok {
		return
	}
	includeSources := true
	if raw := strings.TrimSpace(c.Query("include_sources")); raw != "" {
		var err error
		includeSources, err = strconv.ParseBool(raw)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid include_sources"})
			return
		}
	}
	var summary usage.SummarySnapshot
	if stats := h.stats; stats != nil {
		if timeRange.IsZero() {
			if includeSources {
				summary = stats.Summary()
			} else {
				summary = stats.SummaryWithoutSources()
			}
		} else {
			if includeSources {
				summary = stats.SummaryForRange(timeRange)
			} else {
				summary = stats.SummaryForRangeWithoutSources(timeRange)
			}
		}
	}
	c.JSON(http.StatusOK, gin.H{
		"usage":           summary,
		"failed_requests": summary.FailureCount,
	})
}

// GetUsageFacets returns bounded remote suggestions for high-cardinality usage filters.
func (reports UsageReports) GetUsageFacets(c *gin.Context) {
	h := reports.open()
	c.Header("Cache-Control", "no-store")
	params, err := url.ParseQuery(c.Request.URL.RawQuery)
	if err != nil || len(params["kind"]) > 1 || len(params["limit"]) > 1 || len(params["q"]) > 1 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid usage facet query"})
		return
	}
	timeRange, ok := parseUsageTimeRange(c)
	if !ok {
		return
	}
	kind := strings.TrimSpace(params.Get("kind"))
	if kind == "" {
		kind = "source"
	}
	if kind != "source" && kind != "caller" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid kind"})
		return
	}
	query := strings.TrimSpace(params.Get("q"))
	if len(query) > maxUsageAuthSearchBytes {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid q"})
		return
	}
	limit := 100
	if raw := strings.TrimSpace(params.Get("limit")); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > 100 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid limit"})
			return
		}
		limit = value
	}
	if kind == "caller" || len(c.Request.Header.Values(usageSearchHeader)) != 0 {
		text, ok := usageSearchText(c)
		if !ok {
			return
		}
		query = text
	}
	if kind == "caller" {
		h.usageCallerFacets(c, timeRange, query, limit)
		return
	}
	items, total, err := h.usageSourceFacets(c.Request.Context(), timeRange, query, limit)
	if err != nil {
		c.Status(http.StatusRequestTimeout)
		return
	}
	writeUsageCandidates(c, gin.H{"kind": kind, "items": items, "total": total}, query != "")
}

func (h usageReport) usageSourceFacets(ctx context.Context, r usage.TimeRange, query string, limit int) ([]usage.SourceFacet, int, error) {
	stats := h.stats
	if stats == nil {
		return []usage.SourceFacet{}, 0, nil
	}
	policy := usage.SourceFacetPolicy{Withheld: make(map[string]struct{})}
	for index, info := range h.usageAuthInfoByIndex() {
		if info.SourceWithheld || info.keyAccount() {
			policy.Withheld[index] = struct{}{}
		}
	}
	redactor, err := h.usageIdentityRedactor(ctx, stats)
	if err != nil {
		return nil, 0, err
	}
	policy.Allow = func(value string) bool {
		return len(value) <= maxUsageSourceBytes && !redactor.contains(value)
	}
	return stats.VisibleSourceFacets(ctx, r, query, limit, policy)
}

// Paged auth queries can reuse rows across header and legacy URL searches.
// Acknowledge only the applied header on this request's response.
func writeUsageCandidates(c *gin.Context, response gin.H, filteredBySearch bool) {
	if filteredBySearch && c.GetHeader(usageSearchHeader) != "" {
		response["search_applied"] = true
	}
	c.JSON(http.StatusOK, response)
}

// GetUsageSeries returns grouped time-series usage aggregates.
func (reports UsageReports) GetUsageSeries(c *gin.Context) {
	h := reports.open()
	query, ok := parseUsageSeriesQuery(c)
	if !ok {
		return
	}
	var result usage.SeriesResult
	if stats := h.stats; stats != nil {
		result = stats.Series(query)
	} else {
		result = usage.SeriesResult{
			Bucket:  query.Bucket,
			GroupBy: query.GroupBy,
			Items:   []usage.SeriesEntry{},
		}
	}
	c.JSON(http.StatusOK, result)
}

// GetUsageHealth returns continuous service-health buckets without request details.
func (reports UsageReports) GetUsageHealth(c *gin.Context) {
	h := reports.open()
	query, ok := parseUsageHealthQuery(c)
	if !ok {
		return
	}
	var result usage.HealthResult
	if stats := h.stats; stats != nil {
		result = stats.Health(query)
	} else {
		result = usage.HealthResult{
			AsOf:    time.Now().UTC(),
			From:    query.TimeRange.From,
			To:      query.TimeRange.To,
			Bucket:  query.Bucket,
			GroupBy: query.GroupBy,
			Items:   []usage.HealthEntry{},
		}
	}
	c.JSON(http.StatusOK, result)
}

// GetUsageRates returns trailing RPM/TPM and output speed, plus a minute sparkline.
func (reports UsageReports) GetUsageRates(c *gin.Context) {
	h := reports.open()
	query, ok := parseUsageRatesQuery(c)
	if !ok {
		return
	}
	var result usage.RatesResult
	if stats := h.stats; stats != nil {
		result = stats.Rates(query)
	} else {
		result = usage.RatesResult{
			AsOf:             time.Now().UTC(),
			WindowMinutes:    query.WindowMinutes,
			SparklineMinutes: query.SparklineMinutes,
			Items:            []usage.RateEntry{},
		}
	}
	c.JSON(http.StatusOK, result)
}

// GetUsageTokens returns token breakdowns grouped into time buckets.
func (reports UsageReports) GetUsageTokens(c *gin.Context) {
	h := reports.open()
	query, ok := parseUsageTokenQuery(c)
	if !ok {
		return
	}
	var result usage.TokenResult
	if stats := h.stats; stats != nil {
		result = stats.TokensForQuery(query)
	} else {
		result = usage.TokenResult{
			AsOf:    time.Now().UTC(),
			Bucket:  query.Bucket,
			GroupBy: query.GroupBy,
			Items:   []usage.TokenEntry{},
		}
	}
	c.JSON(http.StatusOK, result)
}

// GetUsageCosts returns server-side cost totals and breakdowns using shared prices.
func (reports UsageReports) GetUsageCosts(c *gin.Context) {
	h := reports.open()
	query, ok := parseUsageCostQuery(c)
	if !ok {
		return
	}
	query.Prices, query.Billing = h.usageBilling()
	var result usage.CostResult
	if stats := h.stats; stats != nil {
		result = stats.Costs(query)
	} else {
		result = usage.CostResult{
			AsOf:               time.Now().UTC(),
			Bucket:             query.Bucket,
			Total:              usage.Money{Currency: usage.CostCurrencyUSD},
			ByModel:            []usage.ModelCostEntry{},
			ByAPI:              []usage.APICostEntry{},
			Series:             []usage.CostSeriesEntry{},
			UnpricedModels:     []usage.UnpricedModelEntry{},
			UncalculatedModels: []usage.UncalculatedModelEntry{},
		}
	}
	c.JSON(http.StatusOK, result)
}

// ExportUsageStatistics returns a complete usage snapshot for backup/migration.
func (reports UsageReports) ExportUsageStatistics(c *gin.Context) {
	h := reports.open()
	var snapshot usage.StatisticsSnapshot
	if stats := h.stats; stats != nil {
		snapshot = stats.Snapshot()
	}
	version := 1
	if snapshot.Archive != nil {
		version = 2
	}
	c.JSON(http.StatusOK, usageExportPayload{
		Version:    version,
		ExportedAt: time.Now().UTC(),
		Usage:      snapshot,
	})
}

// ImportUsageStatistics merges a previously exported usage snapshot into memory.
func (h *Handler) ImportUsageStatistics(c *gin.Context) {
	target := h.usage.importTarget()
	stats := target.stats
	if stats == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "usage statistics unavailable"})
		return
	}

	data, err := c.GetRawData()
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "failed to read request body"})
		return
	}

	var payload usageImportPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid json"})
		return
	}
	if payload.Version != 0 && payload.Version != 1 && payload.Version != 2 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "unsupported version"})
		return
	}

	result, err := h.usage.importArchive(target, payload.Usage)
	if errors.Is(err, errUsageStoreChanged) {
		c.JSON(http.StatusConflict, gin.H{"error": "usage store changed during import"})
		return
	}
	if errors.Is(err, usage.ErrUsageArchiveOverlap) {
		c.JSON(http.StatusConflict, gin.H{"error": "usage_archive_overlap"})
		return
	}
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid usage archive"})
		return
	}
	snapshot := stats.Meta()
	c.JSON(http.StatusOK, gin.H{
		"added":           result.Added,
		"skipped":         result.Skipped,
		"total_requests":  snapshot.TotalRequests,
		"failed_requests": snapshot.FailureCount,
	})
}
