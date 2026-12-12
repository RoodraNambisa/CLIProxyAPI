package management

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
)

func (h *Handler) GetRoutingSessionBindings(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	page, errPage := strconv.Atoi(c.DefaultQuery("page", "1"))
	size, errSize := strconv.Atoi(c.DefaultQuery("page_size", "50"))
	if errPage != nil || page < 1 || page > 1_000_000 || errSize != nil || size < 1 || size > 200 {
		c.JSON(400, gin.H{"error": "invalid page or page_size"})
		return
	}
	rows, enabled := h.authManager.SessionBindings(strings.TrimSpace(c.Query("auth_index")))
	start := min(len(rows), (page-1)*size)
	c.JSON(200, gin.H{"enabled": enabled, "items": rows[start:min(len(rows), start+size)], "total": len(rows), "page": page, "page_size": size})
}

func (h *Handler) UnbindRoutingSession(c *gin.Context) {
	var body struct {
		SessionID string `json:"session_id"`
		AuthIndex string `json:"auth_index"`
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4096)
	if c.ShouldBindJSON(&body) != nil || (strings.TrimSpace(body.AuthIndex) == "") == (strings.TrimSpace(body.SessionID) == "") {
		c.JSON(400, gin.H{"error": "provide exactly one of session_id or auth_index"})
		return
	}
	c.JSON(200, gin.H{"removed": h.authManager.UnbindSession(strings.TrimSpace(body.SessionID), strings.TrimSpace(body.AuthIndex))})
}
