package management

import (
	"encoding/base64"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
)

const (
	maxUsageHealthFilterValues = 200
	maxUsageHealthFilterBytes  = 16 * 1024
	maxUsageRequestIDBytes     = 128
	usageSessionHeader         = "X-CPA-Usage-Session"
	usageSearchHeader          = "X-CPA-Usage-Search"
	usageSourceHeader          = "X-CPA-Usage-Source"
	usageRequestIDHeader       = "X-CPA-Usage-Request-ID"
	usageClientIPHeader        = "X-CPA-Usage-Client-IP"
	maxUsageSourceBytes        = 2048
	maxUsageSessionBytes       = 256 // Matches session.explicitID at collection time.
)

// Only compare the already displayed ID. Never derive a raw ID or search
// parent sessions, request IDs or other fields when collection is disabled.
func parseUsageSession(values []string) (string, bool) {
	return decodeUsageFilter(values, maxUsageSessionBytes)
}

// Search and session identifiers must never appear in request URLs.
func decodeUsageFilter(values []string, maxBytes int) (string, bool) {
	if len(values) == 0 {
		return "", true
	}
	if len(values) != 1 || len(values[0]) == 0 || len(values[0]) > base64.RawURLEncoding.EncodedLen(maxBytes) {
		return "", false
	}
	// Strict decoding checks padding bits but still ignores CR and LF.
	if strings.ContainsAny(values[0], "\r\n") {
		return "", false
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(values[0])
	if err != nil || !utf8.Valid(raw) {
		return "", false
	}
	id := string(raw)
	if strings.TrimSpace(id) != id || strings.IndexFunc(id, unicode.IsControl) >= 0 {
		return "", false
	}
	return id, true
}

// Keep the legacy query parameter for existing clients. A header always
// requires one address and cannot silently fall back to a URL value.
func parseUsageClientIP(c *gin.Context) (string, bool) {
	headers := c.Request.Header.Values(usageClientIPHeader)
	if len(headers) == 0 {
		return strings.TrimSpace(c.Query("client_ip")), true
	}
	if _, inURL := c.GetQueryArray("client_ip"); inURL {
		return "", false
	}
	const maxAddressBytes = 45 // IPv6 with an embedded dotted IPv4 address
	raw, ok := decodeUsageFilter(headers, maxAddressBytes)
	if !ok {
		return "", false
	}
	ip, err := netip.ParseAddr(raw)
	if err != nil || ip.Zone() != "" {
		return "", false
	}
	return ip.Unmap().String(), true
}

func parseUsageDetailQuery(c *gin.Context) (usage.DetailQuery, bool) {
	timeRange, ok := parseUsageTimeRange(c)
	if !ok {
		return usage.DetailQuery{}, false
	}
	sortBy, sortOrder, ok := parseUsageSort(c)
	if !ok {
		return usage.DetailQuery{}, false
	}
	clientIP, ok := parseUsageClientIP(c)
	if !ok {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid client_ip"})
		return usage.DetailQuery{}, false
	}
	query := usage.DetailQuery{
		ImageAggregationRole:  strings.TrimSpace(c.Query("image_aggregation_role")),
		ImageAggregationBatch: strings.TrimSpace(c.Query("image_aggregation_batch")),
		API:                   strings.TrimSpace(c.Query("api")),
		Model:                 strings.TrimSpace(c.Query("model")),
		AuthIndex:             strings.TrimSpace(c.Query("auth_index")),
		Source:                strings.TrimSpace(c.Query("source")),
		ClientIP:              clientIP,
		RequestPath:           strings.TrimSpace(c.Query("request_path")),
		TimeRange:             timeRange,
		SortBy:                sortBy,
		SortOrder:             sortOrder,
		Limit:                 usage.DefaultDetailsLimit,
	}
	// Preserve case and spelling, including IDs in older snapshots. An
	// explicitly empty filter must never fall back to an unfiltered page.
	values, supplied := c.GetQueryArray("request_id")
	if headers := c.Request.Header.Values(usageRequestIDHeader); len(headers) != 0 {
		id, valid := decodeUsageFilter(headers, maxUsageRequestIDBytes)
		if supplied || !valid {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request_id"})
			return usage.DetailQuery{}, false
		}
		values, supplied = []string{id}, true
	}
	if supplied {
		if len(values) != 1 || values[0] == "" || len(values[0]) > maxUsageRequestIDBytes ||
			!utf8.ValidString(values[0]) || strings.IndexFunc(values[0], unicode.IsSpace) >= 0 ||
			strings.IndexFunc(values[0], unicode.IsControl) >= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request_id"})
			return usage.DetailQuery{}, false
		}
		query.RequestID = values[0]
	}
	if values, supplied := c.GetQueryArray("execution_filter"); supplied {
		if len(values) != 1 || !usage.ValidExecutionFilter(values[0]) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid execution_filter"})
			return usage.DetailQuery{}, false
		}
		query.ExecutionFilter = values[0]
	}
	query.SessionID, ok = parseUsageSession(c.Request.Header.Values(usageSessionHeader))
	if _, inURL := c.GetQueryArray("session_id"); inURL || !ok {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid usage session filter"})
		return usage.DetailQuery{}, false
	}
	if query.ImageAggregationRole != "" && query.ImageAggregationRole != "all" && query.ImageAggregationRole != "attempt" && query.ImageAggregationRole != "delivery" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid image_aggregation_role"})
		return usage.DetailQuery{}, false
	}
	if raw := c.Query("image_aggregation_index"); raw != "" {
		index, err := strconv.Atoi(raw)
		if err != nil || index < 0 || index > 9 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid image_aggregation_index"})
			return usage.DetailQuery{}, false
		}
		query.ImageAggregationIndex = &index
	}
	if len(query.ImageAggregationBatch) > 64 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid image_aggregation_batch"})
		return usage.DetailQuery{}, false
	}

	if rawOffset := strings.TrimSpace(c.Query("offset")); rawOffset != "" {
		offset, err := strconv.Atoi(rawOffset)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid offset"})
			return usage.DetailQuery{}, false
		}
		query.Offset = offset
	}
	if rawLimit := strings.TrimSpace(c.Query("limit")); rawLimit != "" {
		limit, err := strconv.Atoi(rawLimit)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid limit"})
			return usage.DetailQuery{}, false
		}
		query.Limit = limit
	}
	if rawFailed := strings.TrimSpace(c.Query("failed")); rawFailed != "" {
		failed, err := strconv.ParseBool(rawFailed)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid failed"})
			return usage.DetailQuery{}, false
		}
		query.Failed = &failed
	}
	return query, true
}

func parseUsageTimeRange(c *gin.Context) (usage.TimeRange, bool) {
	var timeRange usage.TimeRange
	if rawFrom := strings.TrimSpace(c.Query("from")); rawFrom != "" {
		from, err := time.Parse(time.RFC3339, rawFrom)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid from"})
			return usage.TimeRange{}, false
		}
		timeRange.From = from
	}
	if rawTo := strings.TrimSpace(c.Query("to")); rawTo != "" {
		to, err := time.Parse(time.RFC3339, rawTo)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid to"})
			return usage.TimeRange{}, false
		}
		timeRange.To = to
	}
	if !timeRange.From.IsZero() && !timeRange.To.IsZero() && timeRange.From.After(timeRange.To) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid time range"})
		return usage.TimeRange{}, false
	}
	return timeRange, true
}

func parseUsageSort(c *gin.Context) (string, string, bool) {
	sortBy := strings.TrimSpace(c.Query("sort_by"))
	if sortBy == "" {
		sortBy = usage.SortByCreatedAt
	}
	if !isUsageSortBy(sortBy) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid sort_by"})
		return "", "", false
	}
	sortOrder := strings.TrimSpace(c.Query("sort_order"))
	if sortOrder == "" {
		sortOrder = usage.SortOrderDesc
	}
	if sortOrder != usage.SortOrderAsc && sortOrder != usage.SortOrderDesc {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid sort_order"})
		return "", "", false
	}
	return sortBy, sortOrder, true
}

func parseUsageAuthIndexList(c *gin.Context) []string {
	raw := strings.TrimSpace(c.Query("auth_index"))
	if raw == "" {
		return nil
	}
	seen := map[string]struct{}{}
	out := []string{}
	for _, part := range strings.Split(raw, ",") {
		authIndex := strings.TrimSpace(part)
		if authIndex == "" {
			continue
		}
		if _, ok := seen[authIndex]; ok {
			continue
		}
		seen[authIndex] = struct{}{}
		out = append(out, authIndex)
	}
	return out
}

func parseUsageSeriesQuery(c *gin.Context) (usage.SeriesQuery, bool) {
	timeRange, ok := parseUsageTimeRange(c)
	if !ok {
		return usage.SeriesQuery{}, false
	}
	if timeRange.IsZero() {
		now := time.Now().UTC()
		timeRange.From = now.Add(-24 * time.Hour)
		timeRange.To = now
	}
	bucket := strings.TrimSpace(c.Query("bucket"))
	if bucket == "" {
		bucket = usage.BucketHour
	}
	if !isUsageBucket(bucket) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid bucket"})
		return usage.SeriesQuery{}, false
	}
	groupBy := strings.TrimSpace(c.Query("group_by"))
	if groupBy == "" {
		groupBy = usage.GroupByModel
	}
	if !isUsageGroupBy(groupBy) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid group_by"})
		return usage.SeriesQuery{}, false
	}
	return usage.SeriesQuery{
		TimeRange: timeRange,
		Bucket:    bucket,
		GroupBy:   groupBy,
	}, true
}

func parseUsageHealthQuery(c *gin.Context) (usage.HealthQuery, bool) {
	timeRange, ok := parseUsageTimeRange(c)
	if !ok {
		return usage.HealthQuery{}, false
	}
	bucket := strings.TrimSpace(c.Query("bucket"))
	if bucket == "" {
		bucket = usage.Bucket15Min
	}
	if bucket != usage.Bucket15Min && bucket != usage.BucketHour && bucket != usage.BucketDay {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid bucket"})
		return usage.HealthQuery{}, false
	}
	groupBy := strings.TrimSpace(c.Query("group_by"))
	if groupBy == "" {
		groupBy = usage.GroupByNone
	}
	if groupBy != usage.GroupByNone && groupBy != usage.GroupByAuthIndex && groupBy != usage.GroupBySource {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid group_by"})
		return usage.HealthQuery{}, false
	}
	authIndexes, ok := parseUsageCSVList(c, "auth_index")
	if !ok {
		return usage.HealthQuery{}, false
	}
	sources, ok := parseUsageCSVList(c, "source")
	if !ok {
		return usage.HealthQuery{}, false
	}
	explicitGroups := 0
	if groupBy == usage.GroupByAuthIndex {
		explicitGroups = len(authIndexes)
	} else if groupBy == usage.GroupBySource {
		explicitGroups = len(sources)
	}
	if explicitGroups > 0 && usageHealthBucketCount(timeRange, bucket, time.Now().UTC())*explicitGroups > usage.MaxUsageAnalyticsItems {
		c.JSON(http.StatusBadRequest, gin.H{"error": "too many health groups for time range"})
		return usage.HealthQuery{}, false
	}
	return usage.HealthQuery{
		TimeRange:   timeRange,
		Bucket:      bucket,
		GroupBy:     groupBy,
		AuthIndexes: authIndexes,
		Sources:     sources,
	}, true
}

func parseUsageRatesQuery(c *gin.Context) (usage.RatesQuery, bool) {
	windowMinutes, ok := parseUsagePositiveMinutes(c, "window_minutes", usage.DefaultRatesWindowMinutes)
	if !ok {
		return usage.RatesQuery{}, false
	}
	sparklineMinutes, ok := parseUsagePositiveMinutes(c, "sparkline_minutes", usage.DefaultSparklineMinutes)
	if !ok {
		return usage.RatesQuery{}, false
	}
	return usage.RatesQuery{
		WindowMinutes:    windowMinutes,
		SparklineMinutes: sparklineMinutes,
	}, true
}

func parseUsageTokenQuery(c *gin.Context) (usage.TokenQuery, bool) {
	timeRange, ok := parseUsageTimeRange(c)
	if !ok {
		return usage.TokenQuery{}, false
	}
	if timeRange.IsZero() {
		now := time.Now().UTC()
		timeRange = usage.TimeRange{From: now.Add(-usage.DefaultTokenRange), To: now}
	}
	bucket := strings.TrimSpace(c.Query("bucket"))
	if bucket == "" {
		bucket = usage.BucketDay
	}
	if bucket != usage.BucketHour && bucket != usage.BucketDay {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid bucket"})
		return usage.TokenQuery{}, false
	}
	groupBy := strings.TrimSpace(c.Query("group_by"))
	if groupBy == "" {
		groupBy = usage.GroupByNone
	}
	if groupBy != usage.GroupByNone && groupBy != usage.GroupByModel && groupBy != usage.GroupByAPI {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid group_by"})
		return usage.TokenQuery{}, false
	}
	return usage.TokenQuery{TimeRange: timeRange, Bucket: bucket, GroupBy: groupBy}, true
}

func parseUsageCostQuery(c *gin.Context) (usage.CostQuery, bool) {
	timeRange, ok := parseUsageTimeRange(c)
	if !ok {
		return usage.CostQuery{}, false
	}
	if timeRange.IsZero() {
		now := time.Now().UTC()
		timeRange = usage.TimeRange{From: now.Add(-usage.DefaultTokenRange), To: now}
	}
	bucket := strings.TrimSpace(c.Query("bucket"))
	if bucket == "" {
		bucket = usage.BucketDay
	}
	if bucket != usage.BucketHour && bucket != usage.BucketDay {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid bucket"})
		return usage.CostQuery{}, false
	}
	return usage.CostQuery{TimeRange: timeRange, Bucket: bucket}, true
}

func parseUsagePositiveMinutes(c *gin.Context, name string, fallback int) (int, bool) {
	raw := strings.TrimSpace(c.Query(name))
	if raw == "" {
		return fallback, true
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value <= 0 || value > usage.MaxUsageAnalyticsMinutes {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid " + name})
		return 0, false
	}
	return value, true
}

func parseUsageCSVList(c *gin.Context, name string) ([]string, bool) {
	raw := c.Query(name)
	if len(raw) > maxUsageHealthFilterBytes {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid " + name})
		return nil, false
	}
	seen := map[string]struct{}{}
	values := make([]string, 0)
	for _, value := range strings.Split(raw, ",") {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		values = append(values, value)
		if len(values) > maxUsageHealthFilterValues {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid " + name})
			return nil, false
		}
	}
	return values, true
}

func usageHealthBucketCount(timeRange usage.TimeRange, bucket string, now time.Time) int {
	step := 15 * time.Minute
	if bucket == usage.BucketHour {
		step = time.Hour
	} else if bucket == usage.BucketDay {
		step = 24 * time.Hour
	}
	if timeRange.IsZero() {
		end := truncateUsageManagementTime(now, step).Add(step)
		timeRange = usage.TimeRange{From: end.Add(-usage.DefaultHealthRange), To: end}
	} else {
		if timeRange.To.IsZero() {
			timeRange.To = now
		}
		if timeRange.From.IsZero() {
			timeRange.From = timeRange.To.Add(-usage.DefaultHealthRange)
		}
	}
	first := truncateUsageManagementTime(timeRange.From, step)
	if !first.Before(timeRange.To) {
		return 0
	}
	span := timeRange.To.Sub(first)
	buckets := int(span / step)
	if span%step != 0 {
		buckets++
	}
	if buckets > usage.MaxUsageAnalyticsBuckets {
		return usage.MaxUsageAnalyticsBuckets
	}
	return buckets
}

func truncateUsageManagementTime(value time.Time, step time.Duration) time.Time {
	value = value.UTC()
	if step == 24*time.Hour {
		return time.Date(value.Year(), value.Month(), value.Day(), 0, 0, 0, 0, time.UTC)
	}
	return value.Truncate(step)
}

func isUsageSortBy(sortBy string) bool {
	switch sortBy {
	case usage.SortByCreatedAt, usage.SortByTokens, usage.SortByModel, usage.SortByAPI, usage.SortByAuthIndex:
		return true
	default:
		return false
	}
}

func isUsageBucket(bucket string) bool {
	switch bucket {
	case usage.BucketMinute, usage.BucketHour, usage.BucketDay:
		return true
	default:
		return false
	}
}

func isUsageGroupBy(groupBy string) bool {
	switch groupBy {
	case usage.GroupByAPI, usage.GroupByModel, usage.GroupByAuthIndex, usage.GroupBySource, usage.GroupByFailed:
		return true
	default:
		return false
	}
}
