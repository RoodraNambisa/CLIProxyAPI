package management

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

// GetStaticModelDefinitions returns static model metadata for a given channel.
// Channel is provided via path param (:channel) or query param (?channel=...).
func (h *Handler) GetStaticModelDefinitions(c *gin.Context) {
	channel := strings.TrimSpace(c.Param("channel"))
	if channel == "" {
		channel = strings.TrimSpace(c.Query("channel"))
	}
	if channel == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "channel is required"})
		return
	}
	if strings.EqualFold(channel, "gemini-cli") {
		c.JSON(http.StatusGone, gin.H{"error": "Gemini CLI is no longer supported"})
		return
	}

	models := registry.GetStaticModelDefinitionsByChannel(channel)
	if models == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "unknown channel", "channel": channel})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"channel": strings.ToLower(strings.TrimSpace(channel)),
		"models":  models,
	})
}

func (h *Handler) ModelCatalogStatus(c *gin.Context) {
	if h.hostOwnsCatalog {
		c.JSON(http.StatusOK, map[string]registry.CatalogStatus{})
		return
	}
	c.JSON(http.StatusOK, registry.ModelCatalogStatus())
}
func (h *Handler) RefreshModelCatalogs(c *gin.Context) {
	if h.hostOwnsCatalog {
		c.JSON(http.StatusConflict, gin.H{"error": "the host owns catalog refresh"})
		return
	}
	which := c.Query("catalog")
	if which != "" && which != "catalog" && which != "codex-catalog" && which != "devin-catalog" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "unknown catalog"})
		return
	}
	registry.RefreshModelCatalogs(c.Request.Context(), which)
	h.ModelCatalogStatus(c)
}
