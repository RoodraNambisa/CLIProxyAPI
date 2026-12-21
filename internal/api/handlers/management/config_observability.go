package management

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// Debug
func (h SettingsEndpoints) GetDebug(c *gin.Context) {
	cfg := h.currentConfig()
	c.JSON(200, gin.H{"debug": cfg != nil && cfg.Debug})
}
func (h SettingsEndpoints) PutDebug(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v bool) { draft.Debug = v })
}

// UsageStatisticsEnabled
func (h SettingsEndpoints) GetUsageStatisticsEnabled(c *gin.Context) {
	cfg := h.currentConfig()
	c.JSON(200, gin.H{"usage-statistics-enabled": cfg != nil && cfg.UsageStatisticsEnabled})
}
func (h SettingsEndpoints) PutUsageStatisticsEnabled(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v bool) { draft.UsageStatisticsEnabled = v })
}

// LoggingToFile
func (h SettingsEndpoints) GetLoggingToFile(c *gin.Context) {
	cfg := h.currentConfig()
	c.JSON(200, gin.H{"logging-to-file": cfg != nil && cfg.LoggingToFile})
}
func (h SettingsEndpoints) PutLoggingToFile(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v bool) { draft.LoggingToFile = v })
}

// LogsMaxTotalSizeMB
func (h SettingsEndpoints) GetLogsMaxTotalSizeMB(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"logs-max-total-size-mb": cfg.LogsMaxTotalSizeMB})
}
func (h SettingsEndpoints) PutLogsMaxTotalSizeMB(c *gin.Context) {
	var body struct {
		Value *int `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	value := *body.Value
	if value < 0 {
		value = 0
	}
	h.set(c, func(candidate *config.Config) { candidate.LogsMaxTotalSizeMB = value })
}

// LogsRetentionDays
func (h SettingsEndpoints) GetLogsRetentionDays(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"logs-retention-days": cfg.LogsRetentionDays})
}

func (h SettingsEndpoints) PutLogsRetentionDays(c *gin.Context) {
	var body struct {
		Value *int `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil || *body.Value < 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.set(c, func(candidate *config.Config) { candidate.LogsRetentionDays = *body.Value })
}

// ErrorLogsMaxFiles
func (h SettingsEndpoints) GetErrorLogsMaxFiles(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"error-logs-max-files": cfg.ErrorLogsMaxFiles})
}
func (h SettingsEndpoints) PutErrorLogsMaxFiles(c *gin.Context) {
	var body struct {
		Value *int `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	value := *body.Value
	if value < 0 {
		value = 10
	}
	h.set(c, func(candidate *config.Config) { candidate.ErrorLogsMaxFiles = value })
}

// Request log
func (h SettingsEndpoints) GetRequestLog(c *gin.Context) {
	cfg := h.currentConfig()
	c.JSON(200, gin.H{"request-log": cfg != nil && cfg.RequestLog})
}
func (h SettingsEndpoints) PutRequestLog(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v bool) { draft.RequestLog = v })
}

// Request body audit
func (h SettingsEndpoints) GetRequestBodyAudit(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"request-body-audit": config.NormalizeRequestBodyAudit(cfg.RequestBodyAudit)})
}

func (h SettingsEndpoints) PutRequestBodyAudit(c *gin.Context) {
	if h.currentConfig() == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	var body struct {
		Value *config.RequestBodyAuditConfig `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.set(c, func(candidate *config.Config) {
		candidate.RequestBodyAudit = config.NormalizeRequestBodyAudit(*body.Value)
	})
}

func (h SettingsEndpoints) GetRequestBodyRelease(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"request-body-release": config.NormalizeRequestBodyRelease(cfg.RequestBodyRelease)})
}

func (h SettingsEndpoints) PutRequestBodyRelease(c *gin.Context) {
	if h.currentConfig() == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	var body struct {
		Value *config.RequestBodyReleaseConfig `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.set(c, func(candidate *config.Config) {
		candidate.RequestBodyRelease = config.NormalizeRequestBodyRelease(*body.Value)
	})
}

// Websocket auth
func (h SettingsEndpoints) GetWebsocketAuth(c *gin.Context) {
	cfg := h.currentConfig()
	c.JSON(200, gin.H{"ws-auth": cfg != nil && cfg.WebsocketAuth})
}
func (h SettingsEndpoints) PutWebsocketAuth(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v bool) { draft.WebsocketAuth = v })
}
