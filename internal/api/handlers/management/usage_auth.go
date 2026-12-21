package management

import (
	"net/http"
	"strings"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type usageAuthInfo coreauth.UsageAuthInfo

type usageAuthCatalogCache struct {
	mu       sync.Mutex
	manager  *coreauth.Manager
	revision uint64
	infos    map[string]usageAuthInfo
	sources  coreauth.UsageSourceCache
}

// GetUsageAuthSummaries returns per-auth usage summaries enriched with current auth metadata.
func (h *Handler) GetUsageAuthSummaries(c *gin.Context) {
	timeRange, ok := parseUsageTimeRange(c)
	if !ok {
		return
	}
	pageQuery, ok := parseUsageAuthPageQuery(c)
	if !ok {
		return
	}
	authIndexes := parseUsageAuthIndexList(c)
	_, hasFrom := c.GetQuery("from")
	_, hasTo := c.GetQuery("to")
	includeCost := len(authIndexes) > 0 && !hasFrom && !hasTo && c.Query("include_cost") == "true"

	var rows []usageAuthRow
	var costs map[string]usage.AuthCost
	var err error
	// Prices can change independently of the usage and catalog cache versions.
	if pageQuery.Enabled && !includeCost {
		rows, err = h.cachedUsageAuthRows(c.Request.Context(), timeRange, authIndexes, pageQuery)
	} else {
		query := usage.AuthUsageQuery{TimeRange: timeRange, AuthIndexes: authIndexes}
		rows, costs, err = h.queryUsageAuthRows(c.Request.Context(), h.usageStatisticsSnapshot(), query, pageQuery, includeCost)
	}
	if err != nil {
		c.Status(http.StatusRequestTimeout)
		return
	}

	response := gin.H{"tps_supported": true}
	if pageQuery.Enabled {
		response["total"] = len(rows)
		pageRows, page, totalPages := paginateUsageAuthRows(rows, pageQuery.Page, pageQuery.PageSize)
		rows = pageRows
		response["pagination"] = gin.H{
			"enabled":     true,
			"page":        page,
			"page_size":   pageQuery.PageSize,
			"total_pages": totalPages,
		}
		c.Header("Cache-Control", "no-store")
	}
	auths := make([]gin.H, 0, len(rows))
	for _, row := range rows {
		item := buildUsageAuthResponse(row.Summary, row.Info, row.Stale)
		if cost, ok := costs[row.Summary.AuthIndex]; ok {
			item["cost"] = cost
		}
		auths = append(auths, item)
	}
	response["auths"] = auths
	writeUsageCandidates(c, response, pageQuery.Enabled && pageQuery.Search != "")
}

// GetUsageAuthSummary returns one auth usage summary by auth_index.
func (h *Handler) GetUsageAuthSummary(c *gin.Context) {
	authIndex := strings.TrimSpace(c.Param("auth_index"))
	if authIndex == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "auth_index is required"})
		return
	}
	stats := h.usageStatisticsSnapshot()
	info, current, err := h.usageAuthForResponse(c.Request.Context(), stats, authIndex)
	if err != nil {
		c.Status(http.StatusRequestTimeout)
		return
	}
	summary, hasUsage := usage.AuthUsageSnapshot{AuthIndex: authIndex}, false
	if stats != nil {
		summary, hasUsage = stats.AuthSummary(authIndex)
	}
	if !current && !hasUsage {
		c.JSON(http.StatusNotFound, gin.H{"error": "auth usage not found"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"auth": buildUsageAuthResponse(summary, info, !current)})
}

// GetUsageAuthModelSummaries returns per-model usage summaries for one auth index.
func (h *Handler) GetUsageAuthModelSummaries(c *gin.Context) {
	authIndex := strings.TrimSpace(c.Param("auth_index"))
	if authIndex == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "auth_index is required"})
		return
	}
	timeRange, ok := parseUsageTimeRange(c)
	if !ok {
		return
	}
	stats := h.usageStatisticsSnapshot()
	info, current, err := h.usageAuthForResponse(c.Request.Context(), stats, authIndex)
	if err != nil {
		c.Status(http.StatusRequestTimeout)
		return
	}
	summary := usage.AuthUsageSnapshot{AuthIndex: authIndex}
	models := []usage.AuthModelUsageSnapshot{}
	hasUsage := false
	if stats != nil {
		summary, models, hasUsage = stats.AuthModelSummariesForRange(authIndex, timeRange)
		if models == nil {
			models = []usage.AuthModelUsageSnapshot{}
		}
	}
	if !current && !hasUsage {
		c.JSON(http.StatusNotFound, gin.H{"error": "auth usage not found"})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"range_supported": true,
		"truncated":       summary.Truncated,
		"auth":            buildUsageAuthResponse(summary, info, !current),
		"models":          models,
	})
}

func (h *Handler) usageAuthInfoByIndex() map[string]usageAuthInfo {
	manager := h.coreAuthRuntimeManager()
	if manager == nil {
		return map[string]usageAuthInfo{}
	}
	revision := manager.ManagementAuthCatalogRevision()
	cache := &h.usageAuthCatalog
	cache.mu.Lock()
	if cache.manager == manager && cache.revision == revision && cache.infos != nil {
		infos := cache.infos
		cache.mu.Unlock()
		return infos
	}
	cache.mu.Unlock()

	revision, summaries := manager.UsageAuthCatalogSnapshot()
	infos := make(map[string]usageAuthInfo, len(summaries))
	// Keep the first runtime ID as the owner. A historical source cannot be
	// attributed to a particular sibling when credentials share an index.
	for _, info := range summaries {
		if authIndex := strings.TrimSpace(info.AuthIndex); authIndex != "" {
			if owner, exists := infos[authIndex]; !exists {
				infos[authIndex] = usageAuthInfo(info)
			} else if !owner.SourceWithheld && (info.SourceWithheld || owner.keyAccount() || usageAuthInfo(info).keyAccount()) {
				owner.SourceWithheld = true
				infos[authIndex] = owner
			}
		}
	}

	cache.mu.Lock()
	if cache.manager != manager || cache.revision <= revision || cache.infos == nil {
		cache.manager = manager
		cache.revision = revision
		cache.infos = infos
	}
	infos = cache.infos
	cache.mu.Unlock()
	return infos
}

func (h *Handler) usageAuthInfoByAuthIndex(authIndex string) (usageAuthInfo, bool) {
	return usageAuthInfoForManager(h.coreAuthRuntimeManager(), authIndex)
}

func usageAuthInfoForManager(manager *coreauth.Manager, authIndex string) (usageAuthInfo, bool) {
	if manager == nil {
		return usageAuthInfo{}, false
	}
	info, ok := manager.UsageAuthInfoByIndex(authIndex)
	if !ok {
		return usageAuthInfo{}, false
	}
	return usageAuthInfo(info), true
}

func buildUsageAuthResponse(summary usage.AuthUsageSnapshot, info usageAuthInfo, stale bool) gin.H {
	if summary.AuthIndex == "" {
		summary.AuthIndex = info.AuthIndex
	}
	item := gin.H{
		"auth_index":     summary.AuthIndex,
		"total_requests": summary.TotalRequests,
		"success_count":  summary.SuccessCount,
		"failure_count":  summary.FailureCount,
		"total_tokens":   summary.TotalTokens,
		"tokens":         summary.Tokens,
		"last_used_at":   summary.LastUsedAt,
		"model_count":    summary.ModelCount,
	}
	if summary.Truncated {
		item["truncated"] = true
	}
	if summary.Performance.LatencySamples > 0 {
		item["performance"] = summary.Performance
	}
	if stale {
		item["stale"] = true
	}
	if info.ID != "" {
		item["id"] = info.ID
	}
	if info.Name != "" {
		item["name"] = info.Name
	}
	if info.Provider != "" {
		item["provider"] = info.Provider
		item["type"] = info.Provider
	}
	if info.Label != "" {
		item["label"] = info.Label
	}
	if info.Status != "" {
		item["status"] = info.Status
	}
	item["disabled"] = info.Disabled
	if info.AccountType != "" {
		item["account_type"] = info.AccountType
	}
	if info.Account != "" {
		item["account"] = info.Account
	}
	if info.Email != "" {
		item["email"] = info.Email
	}
	return item
}
