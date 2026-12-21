package management

import (
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// Quota exceeded toggles
func (h *Handler) GetSwitchProject(c *gin.Context) {
	cfg := h.currentConfig()
	c.JSON(200, gin.H{"switch-project": cfg != nil && cfg.QuotaExceeded.SwitchProject})
}
func (h *Handler) PutSwitchProject(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v bool) { draft.QuotaExceeded.SwitchProject = v })
}

func (h *Handler) GetSwitchPreviewModel(c *gin.Context) {
	cfg := h.currentConfig()
	c.JSON(200, gin.H{"switch-preview-model": cfg != nil && cfg.QuotaExceeded.SwitchPreviewModel})
}
func (h *Handler) PutSwitchPreviewModel(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v bool) { draft.QuotaExceeded.SwitchPreviewModel = v })
}
