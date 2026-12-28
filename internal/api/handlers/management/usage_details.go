package management

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
)

// GetUsageDetails returns filtered request usage details with offset pagination.
func (reports UsageReports) GetUsageDetails(c *gin.Context) {
	h := reports.open()
	// The same URL may address different sessions. Never cache these pages.
	c.Header("Cache-Control", "no-store")
	// URL.Query silently discards malformed pairs, which could widen the result.
	if raw := c.Request.URL.RawQuery; strings.ContainsAny(raw, "%;") {
		if _, err := url.ParseQuery(raw); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid detail query"})
			return
		}
	}
	query, ok := parseUsageDetailQuery(c)
	if !ok {
		return
	}
	query.Snapshot = "new"
	if values, supplied := c.GetQueryArray("snapshot"); supplied {
		if len(values) != 1 || values[0] == "" || values[0] == "new" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid snapshot"})
			return
		}
		query.Snapshot = values[0]
	}
	filters, ok := h.prepareDetailSearch(c, &query)
	if !ok {
		return
	}
	page, err := filters.stats.DetailsContext(c.Request.Context(), query)
	if errors.Is(err, usage.ErrDetailSnapshotInvalid) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid snapshot"})
		return
	}
	if errors.Is(err, usage.ErrDetailSnapshotExpired) {
		c.JSON(http.StatusConflict, gin.H{"error": "usage_detail_snapshot_expired"})
		return
	}
	if err != nil {
		c.Status(http.StatusRequestTimeout)
		return
	}
	page.ClientIPHeaderApplied = query.ClientIP != "" && c.GetHeader(usageClientIPHeader) != ""
	page.RequestIDHeaderApplied = query.RequestID != "" && c.GetHeader(usageRequestIDHeader) != ""
	var hasMedia, hasIdentities, hasLegacyRoute bool
	for i := range page.Items {
		row := &page.Items[i]
		hasMedia = hasMedia || row.Media != nil
		hasIdentities = hasIdentities || row.AttemptDetails != nil || row.Source != "" && row.Source != row.API
		if filters.labels == nil && !hasLegacyRoute {
			_, path := usage.LegacyRequestRoute(row.API)
			hasLegacyRoute = path != ""
		}
	}
	if hasLegacyRoute {
		filters.labels = h.routeShapedCallerKeys()
	}
	if hasIdentities && !filters.search {
		filters.redactor, err = h.usageIdentityRedactor(c.Request.Context(), filters.stats)
		if err != nil {
			c.Status(http.StatusRequestTimeout)
			return
		}
	}
	if hasMedia {
		usage.PriceMediaDetails(page.Items, h.usageCostPrices())
	}
	page.AttemptAuthLabels = h.attemptAuthLabels(page.Items, filters.redactor)
	filters.apply(&page)
	c.Header("Cache-Control", "no-store")
	writeUsageDetailPage(c, page)
}

// Resolve each safe index at most once on this page. The upstream model call
// does not fetch labels or carry names into retained history. A removed
// credential is still identifiable by its recorded index.
func (h usageReport) attemptAuthLabels(rows []usage.DetailEntry, redactor *usageIdentityRedactor) map[string]string {
	manager := h.directory
	if manager == nil {
		return nil
	}
	var labels map[string]string
	for i := range rows {
		history := rows[i].AttemptDetails
		for j := 0; j < history.Len(); j++ {
			id := history.At(j).AuthIndex
			if id == "" {
				continue
			}
			if _, seen := labels[id]; seen {
				continue
			}
			if labels == nil {
				labels = make(map[string]string)
			}
			label := ""
			if item, ok := usageAuthInfoForManager(manager, id); ok {
				redactor.redact(&item)
				label = strings.TrimSpace(item.Label)
				if label == "" && strings.HasSuffix(item.Name, ".json") && !strings.ContainsAny(item.Name, "/\\") {
					label = item.Name
				}
			}
			if len(label) > 256 {
				label = ""
			}
			labels[id] = label
		}
	}
	for key, value := range labels {
		if value == "" {
			delete(labels, key)
		}
	}
	return labels
}

func writeUsageDetailPage(c *gin.Context, page usage.DetailPage) {
	if len(page.Items) == 0 {
		c.JSON(http.StatusOK, page)
		return
	}
	// Both names expose the same page. Marshal the rows (including textual
	// enums) once and reuse the bytes without building a second large buffer.
	rows, err := json.Marshal(page.Items)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to encode usage details"})
		return
	}
	page.Items, page.Details = nil, nil
	metadata, err := json.Marshal(page)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to encode usage details"})
		return
	}
	if c.Request.Context().Err() != nil {
		c.Status(http.StatusRequestTimeout)
		return
	}
	// Only the two fixed field names are appended to the encoded object.
	prefix := append(metadata[:len(metadata)-1], `,"items":`...)
	c.Header("Content-Type", "application/json; charset=utf-8")
	c.Status(http.StatusOK)
	for _, part := range [][]byte{prefix, rows, []byte(`,"details":`), rows, []byte("}")} {
		if _, errWrite := c.Writer.Write(part); errWrite != nil {
			_ = c.Error(errWrite)
			c.Abort()
			return
		}
	}
}

// GetUsageFailureSummary returns safe failure aggregates without raw error bodies.
func (reports UsageReports) GetUsageFailureSummary(c *gin.Context) {
	h := reports.open()
	timeRange, ok := parseUsageTimeRange(c)
	if !ok {
		return
	}
	query := usage.FailureSummaryQuery{
		API:       strings.TrimSpace(c.Query("api")),
		Model:     strings.TrimSpace(c.Query("model")),
		Source:    strings.TrimSpace(c.Query("source")),
		TimeRange: timeRange,
	}
	var summary usage.FailureSummary
	if stats := h.stats; stats != nil {
		var err error
		summary, err = stats.FailureSummaryContext(c.Request.Context(), query)
		if err != nil {
			c.Status(http.StatusRequestTimeout)
			return
		}
	} else {
		summary = (*usage.RequestStatistics)(nil).FailureSummary(query)
	}
	c.JSON(http.StatusOK, gin.H{"failures": summary})
}
