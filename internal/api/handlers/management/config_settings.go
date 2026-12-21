package management

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// SettingsEndpoints is the HTTP surface for settings without external
// dependencies. It reads immutable publications and edits private candidates.
// File writes, live application and compensation belong to the config owner.
type SettingsEndpoints struct {
	isolated      bool
	currentConfig func() *config.Config
	change        func(*gin.Context, func(*config.Config) bool) bool
}

func (h *Handler) Settings() SettingsEndpoints {
	return SettingsEndpoints{isolated: h != nil && h.isolated, currentConfig: h.currentConfig, change: h.changeSetting}
}

func (h SettingsEndpoints) set(c *gin.Context, apply func(*config.Config)) {
	h.change(c, func(candidate *config.Config) bool {
		apply(candidate)
		return true
	})
}

func writeScalar[T bool | int | string](h SettingsEndpoints, c *gin.Context, set func(*config.Config, T)) {
	var body struct {
		Value *T `json:"value"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.set(c, func(draft *config.Config) { set(draft, *body.Value) })
}

func (h SettingsEndpoints) editDraft(c *gin.Context, edit func(*config.Config) string) {
	h.change(c, func(candidate *config.Config) bool {
		if missing := edit(candidate); missing != "" {
			c.JSON(http.StatusNotFound, gin.H{"error": missing})
			return false
		}
		return true
	})
}
