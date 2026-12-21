package management

import (
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
)

func trafficRequestError(c *gin.Context, status int, code, message string) {
	c.JSON(status, managementRequestError("traffic_"+code, message, message, status == http.StatusServiceUnavailable))
}

func (h *Handler) GetTraffic(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	manager := h.coreAuthRuntimeManager()
	if manager == nil {
		trafficRequestError(c, http.StatusServiceUnavailable, "unavailable", "auth manager unavailable")
		return
	}
	minutes := 30
	if raw := c.Query("window_minutes"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 || v > 1440 {
			trafficRequestError(c, http.StatusBadRequest, "invalid_window", "window_minutes must be 1–1440")
			return
		}
		minutes = v
	}
	mode, basis := c.DefaultQuery("mode", "rolling"), c.DefaultQuery("basis", "admitted")
	if mode != "rolling" && mode != "current_minute" || basis != "admitted" && basis != "completed" {
		trafficRequestError(c, http.StatusBadRequest, "invalid_query", "invalid traffic query")
		return
	}
	c.JSON(http.StatusOK, manager.TrafficController().Overview(time.Now().UTC(), minutes*60, mode == "current_minute", basis == "completed"))
}

func (h *Handler) GetCredentialTraffic(c *gin.Context) { h.batchTraffic(c, false) }
func (h *Handler) GetKeyTraffic(c *gin.Context)        { h.batchTraffic(c, true) }
func (h *Handler) batchTraffic(c *gin.Context, keys bool) {
	c.Header("Cache-Control", "no-store")
	var query struct {
		IDs           []string          `json:"ids"`
		QuotaVersions map[string]string `json:"quota_versions"`
	}
	if c.ShouldBindJSON(&query) != nil || len(query.IDs) > 200 || len(query.QuotaVersions) > 200 {
		trafficRequestError(c, http.StatusBadRequest, "invalid_batch", "provide at most 200 ids")
		return
	}
	for id, version := range query.QuotaVersions {
		if len(id) > 256 || len(version) > 64 {
			trafficRequestError(c, http.StatusBadRequest, "invalid_batch", "invalid quota version")
			return
		}
	}
	for _, id := range query.IDs {
		if len(id) > 256 {
			trafficRequestError(c, http.StatusBadRequest, "invalid_id", "invalid traffic id")
			return
		}
	}
	manager := h.coreAuthRuntimeManager()
	if manager == nil {
		trafficRequestError(c, http.StatusServiceUnavailable, "unavailable", "auth manager unavailable")
		return
	}
	now := time.Now().UTC()
	if keys {
		c.JSON(200, gin.H{"as_of": now, "items": manager.TrafficController().KeySnapshots(query.IDs, now)})
		return
	}
	if len(query.QuotaVersions) == 0 {
		c.JSON(http.StatusOK, gin.H{"as_of": now, "items": manager.CredentialTraffic(query.IDs, now)})
		return
	}
	cfg := h.currentConfig()
	items := manager.CredentialTrafficWithQuota(query.IDs, now, cfg != nil && cfg.Codex.ObserveQuota, query.QuotaVersions)
	c.JSON(200, gin.H{"as_of": now, "items": items})
}

func (h *Handler) GetAdmissionOptions(c *gin.Context) {
	c.JSON(200, gin.H{"features": gin.H{"admission": true, "traffic": true, "credential_concurrency": true, "key_rpm": true, "queue": true, "management_ui": true}})
}
