package management

import (
	"net/http"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

// GetAvailableModels exposes the live registry through management auth. A
// single downstream key can have a deliberately empty catalog. Never use its
// scope, enumerate keys or query upstream providers for an admin overview.
func (h *Handler) GetAvailableModels(c *gin.Context) {
	if h == nil || h.sentinelOnly {
		c.Status(http.StatusNotFound)
		return
	}
	models := registry.GetGlobalRegistry().GetAvailableModels("openai")
	ids := make([]string, 0, len(models))
	for _, m := range models {
		if id, ok := m["id"].(string); ok && strings.TrimSpace(id) != "" {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	type entry struct {
		ID string `json:"id"`
	}
	items := make([]entry, 0, len(ids))
	for _, id := range slices.Compact(ids) {
		items = append(items, entry{id})
	}
	c.Header("Cache-Control", "private, no-store")
	c.JSON(http.StatusOK, gin.H{"object": "list", "data": items})
}
