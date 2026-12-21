package management

import (
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
)

type historyCleanupRequest struct {
	OlderThanDays       *int   `json:"older_than_days"`
	MaxStorageMegabytes *int64 `json:"max_storage_megabytes"`
}

type usageStorageConfigRequest struct {
	MemoryMaxDetails    usageMemoryLimitPatch `json:"usage-statistics-memory-max-details"`
	MemoryRetentionDays usageMemoryLimitPatch `json:"usage-statistics-memory-retention-days"`
	PersistenceEnabled  *bool                 `json:"usage-statistics-persistence-enabled"`
	PersistInterval     *int                  `json:"usage-statistics-persist-interval-seconds"`
	DetailRetentionDays *int                  `json:"usage-statistics-detail-retention-days"`
	MaxStorageMegabytes *int                  `json:"usage-statistics-max-storage-megabytes"`
}

// Omitted limits are unchanged. Explicit zero resets a limit, and null is invalid.
type usageMemoryLimitPatch struct {
	value int
	set   bool
}

func (p *usageMemoryLimitPatch) UnmarshalJSON(data []byte) error {
	value, err := strconv.Atoi(string(data))
	if err != nil {
		return errFieldValue
	}
	p.value, p.set = value, true
	return nil
}

// GetUsageStorageConfig returns effective memory limits and separate snapshot settings.
func (h *Handler) GetUsageStorageConfig(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	maxDetails, retentionDays := cfg.UsageMemoryLimits()
	c.JSON(http.StatusOK, gin.H{
		"usage-statistics-memory-max-details":       maxDetails,
		"usage-statistics-memory-retention-days":    retentionDays,
		"usage-statistics-persistence-enabled":      cfg.UsageStatisticsPersistence(),
		"usage-statistics-persist-interval-seconds": cfg.UsageStatisticsPersistIntervalSeconds,
		"usage-statistics-detail-retention-days":    cfg.UsageStatisticsDetailRetentionDays,
		"usage-statistics-max-storage-megabytes":    cfg.UsageStatisticsMaxStorageMB,
	})
}

// PutUsageStorageConfig updates only the supplied memory and snapshot settings.
func (h *Handler) PutUsageStorageConfig(c *gin.Context) {
	var request usageStorageConfigRequest
	if errBind := c.ShouldBindJSON(&request); errBind != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	if !request.MemoryMaxDetails.set && !request.MemoryRetentionDays.set && request.PersistenceEnabled == nil &&
		request.PersistInterval == nil && request.DetailRetentionDays == nil && request.MaxStorageMegabytes == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "no usage storage fields supplied"})
		return
	}
	if errLimits := config.ValidateUsageMemoryLimits(request.MemoryMaxDetails.value, request.MemoryRetentionDays.value); errLimits != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errLimits.Error()})
		return
	}
	for _, value := range []*int{request.PersistInterval, request.DetailRetentionDays, request.MaxStorageMegabytes} {
		if value != nil && *value < 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "usage storage values must not be negative"})
			return
		}
	}
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	if h.settings.draft == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	// A client can echo the effective default returned for a missing YAML key.
	maxDetails, _ := h.settings.draft.UsageMemoryLimits()
	if request.MemoryMaxDetails.set && request.MemoryMaxDetails.value != maxDetails {
		h.settings.draft.UsageStatisticsMemoryMaxDetails = request.MemoryMaxDetails.value
	}
	if request.MemoryRetentionDays.set {
		h.settings.draft.UsageStatisticsMemoryRetentionDays = request.MemoryRetentionDays.value
	}
	if request.PersistenceEnabled != nil {
		value := *request.PersistenceEnabled
		h.settings.draft.UsageStatisticsPersistenceEnabled = &value
	}
	if request.PersistInterval != nil {
		h.settings.draft.UsageStatisticsPersistIntervalSeconds = *request.PersistInterval
	}
	if request.DetailRetentionDays != nil {
		h.settings.draft.UsageStatisticsDetailRetentionDays = *request.DetailRetentionDays
	}
	if request.MaxStorageMegabytes != nil {
		h.settings.draft.UsageStatisticsMaxStorageMB = *request.MaxStorageMegabytes
	}
	h.persistLocked(c)
}

// GetStorageHistory returns safe aggregate storage and restore information.
func (h *Handler) GetStorageHistory(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	maxDetails, retentionDays := cfg.UsageMemoryLimits()
	stats := h.usageStatisticsSnapshot()
	var usageMeta usage.MetaSnapshot
	detailCount := 0
	if stats != nil {
		usageMeta = stats.Meta()
		detailCount = stats.DetailCount()
	}
	usageStorage, errUsage := usage.InspectStatisticsStorage(h.usageStatisticsFilePath())
	if errUsage != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to inspect usage storage"})
		return
	}
	logDir := h.logDirectory()
	protectedPath := ""
	if cfg.LoggingToFile && strings.TrimSpace(logDir) != "" {
		protectedPath = filepath.Join(logDir, defaultLogFileName)
	}
	logStorage, errLogs := logging.InspectLogDirectoryContext(c.Request.Context(), logDir, protectedPath)
	if errLogs != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to inspect log storage"})
		return
	}
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, gin.H{
		"usage": gin.H{
			"collection_enabled":       cfg.UsageStatisticsEnabled,
			"memory_max_details":       maxDetails,
			"memory_retention_days":    retentionDays,
			"persistence_enabled":      cfg.UsageStatisticsPersistence(),
			"persist_interval_seconds": cfg.UsageStatisticsPersistIntervalSeconds,
			"detail_retention_days":    cfg.UsageStatisticsDetailRetentionDays,
			"max_storage_megabytes":    cfg.UsageStatisticsMaxStorageMB,
			"detail_count":             detailCount,
			"meta":                     usageMeta,
			"storage":                  usageStorage,
			"restore":                  h.usageRestoreStatusSnapshot(),
			"prune_tasks":              h.usagePruneTaskManagerSnapshot().history().response(),
		},
		"logs": gin.H{
			"file_logging_enabled": cfg.LoggingToFile,
			"retention_days":       cfg.LogsRetentionDays,
			"max_total_size_mb":    cfg.LogsMaxTotalSizeMB,
			"storage":              logStorage,
		},
	})
}

// PruneUsageHistory creates one asynchronous time and size retention task.
func (h *Handler) PruneUsageHistory(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	cfg := h.currentConfig()
	stats := h.usageStatisticsSnapshot()
	if cfg == nil || stats == nil {
		c.JSON(http.StatusServiceUnavailable, taskRequestError("usage_statistics_unavailable", "usage statistics unavailable"))
		return
	}
	restore := h.usageRestoreStatusSnapshot()
	if restore.Active {
		c.JSON(http.StatusConflict, taskRequestError("usage_restore_in_progress", "usage statistics restore is still running"))
		return
	}
	request, message := bindHistoryCleanupRequest(c, cfg.UsageStatisticsDetailRetentionDays, int64(cfg.UsageStatisticsMaxStorageMB))
	if message != "" {
		c.JSON(http.StatusBadRequest, taskRequestError("usage_prune_invalid_request", message))
		return
	}
	storage, errInspect := usage.InspectStatisticsStorage(h.usageStatisticsFilePath())
	if errInspect != nil {
		c.JSON(http.StatusServiceUnavailable, taskRequestError("usage_storage_inspect_failed", "Could not inspect usage storage."))
		return
	}
	if usagePruneBlocked(restore, storage, stats) {
		c.JSON(http.StatusConflict, taskRequestError("usage_history_not_loaded", usageHistoryNotLoaded))
		return
	}
	manager := h.usagePruneTaskManagerSnapshot()
	task, active, errSubmit := manager.submit(usagePrunePolicy{
		OlderThanDays:       *request.OlderThanDays,
		MaxStorageMegabytes: *request.MaxStorageMegabytes,
	}, h.usagePruneRunnerSnapshot())
	if active {
		writeActiveTaskConflict(c, "usage_prune_in_progress", "usage prune task is already running", task, task.response().Summary)
		return
	}
	if errSubmit != nil {
		c.JSON(http.StatusServiceUnavailable, taskRequestError("usage_prune_tasks_unavailable", "usage prune tasks unavailable"))
		return
	}
	c.JSON(http.StatusAccepted, task.response())
}

// PreviewLogPrune and PruneLogHistory share validation and policy normalization.
func (h *Handler) PreviewLogPrune(c *gin.Context) { h.handleLogPrune(c, true) }

func (h *Handler) PruneLogHistory(c *gin.Context) { h.handleLogPrune(c, false) }

func (h *Handler) handleLogPrune(c *gin.Context, preview bool) {
	c.Header("Cache-Control", "no-store")
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	var request struct {
		Kind                json.RawMessage `json:"kind"`
		OlderThanDays       *int            `json:"older_than_days"`
		MaxStorageMegabytes *int64          `json:"max_storage_megabytes"`
		All                 *bool           `json:"all"`
		Version             *string         `json:"version"`
	}
	if c.Request.ContentLength != 0 {
		dec := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 4096))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&request); err != nil || dec.Decode(&struct{}{}) != io.EOF {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
			return
		}
	}
	legacy := request.Kind == nil && !preview && request.All == nil && request.Version == nil
	var kind string
	var days int
	var megabytes int64
	if legacy {
		days, megabytes = cfg.LogsRetentionDays, int64(cfg.LogsMaxTotalSizeMB)
	} else if json.Unmarshal(request.Kind, &kind) != nil || kind != "all" && kind != logging.LogMain && kind != logging.LogRequest && kind != logging.LogError {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid log kind"})
		return
	}
	if request.OlderThanDays != nil {
		days = *request.OlderThanDays
	}
	if request.MaxStorageMegabytes != nil {
		megabytes = *request.MaxStorageMegabytes
	}
	all := request.All != nil && *request.All
	if days < 0 || megabytes < 0 || !all && days == 0 && megabytes == 0 || !legacy && (days > 36500 || megabytes > math.MaxInt64/(1024*1024)) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid retention policy"})
		return
	}
	dir := h.logDirectory()
	protected := ""
	if cfg.LoggingToFile && strings.TrimSpace(dir) != "" {
		protected = filepath.Join(dir, defaultLogFileName)
	}
	var result any
	var err error
	if legacy {
		result, err = logging.CleanupLogDirectory(dir, days, historyMegabytesToBytes(megabytes), protected, time.Now().UTC())
	} else {
		policy := logging.LogPrunePolicy{Kind: kind, OlderThanDays: days, MaxBytes: historyMegabytesToBytes(megabytes), All: all}
		version := ""
		if request.Version != nil {
			version = *request.Version
		}
		result, err = logging.PruneLogFiles(c.Request.Context(), dir, protected, policy, preview, version)
	}
	if errors.Is(err, logging.ErrLogPruneScopeTooLarge) {
		c.JSON(http.StatusUnprocessableEntity, gin.H{"error": "log_prune_scope_too_large"})
		return
	}
	if errors.Is(err, logging.ErrLogPreviewChanged) {
		c.JSON(http.StatusConflict, gin.H{"error": "log cleanup preview changed or missing"})
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to prune log history"})
		return
	}
	c.JSON(http.StatusOK, result)
}

func bindHistoryCleanupRequest(c *gin.Context, defaultDays int, defaultMegabytes int64) (historyCleanupRequest, string) {
	var request historyCleanupRequest
	if c.Request.ContentLength != 0 {
		if errBind := c.ShouldBindJSON(&request); errBind != nil {
			return request, "invalid body"
		}
	}
	if request.OlderThanDays == nil {
		value := defaultDays
		request.OlderThanDays = &value
	}
	if request.MaxStorageMegabytes == nil {
		value := defaultMegabytes
		request.MaxStorageMegabytes = &value
	}
	if *request.OlderThanDays < 0 || *request.MaxStorageMegabytes < 0 {
		return request, "retention values must not be negative"
	}
	if *request.OlderThanDays == 0 && *request.MaxStorageMegabytes == 0 {
		return request, "at least one retention policy is required"
	}
	return request, ""
}

func historyMegabytesToBytes(megabytes int64) int64 {
	if megabytes <= 0 {
		return 0
	}
	if megabytes > math.MaxInt64/(1024*1024) {
		return math.MaxInt64
	}
	return megabytes * 1024 * 1024
}
