package management

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// oauth-excluded-models: map[string][]string
func (h *Handler) GetOAuthExcludedModels(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"oauth-excluded-models": config.NormalizeOAuthExcludedModels(cfg.OAuthExcludedModels)})
}

func (h *Handler) PutOAuthExcludedModels(c *gin.Context) {
	data, err := c.GetRawData()
	if err != nil {
		c.JSON(400, gin.H{"error": "failed to read body"})
		return
	}
	var entries map[string][]string
	if err = json.Unmarshal(data, &entries); err != nil {
		var wrapper struct {
			Items map[string][]string `json:"items"`
		}
		if err2 := json.Unmarshal(data, &wrapper); err2 != nil {
			c.JSON(400, gin.H{"error": "invalid body"})
			return
		}
		entries = wrapper.Items
	}
	dropRetiredGeminiCLIConfigKey(entries)
	normalized := config.NormalizeOAuthExcludedModels(entries)
	h.editOAuthModels(c, func(draft *config.Config) string {
		draft.OAuthExcludedModels = normalized
		return ""
	})
}

func (h *Handler) PatchOAuthExcludedModels(c *gin.Context) {
	var body struct {
		Provider *string  `json:"provider"`
		Models   []string `json:"models"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || body.Provider == nil {
		c.JSON(400, gin.H{"error": "invalid body"})
		return
	}
	provider := strings.ToLower(strings.TrimSpace(*body.Provider))
	if provider == "" {
		c.JSON(400, gin.H{"error": "invalid provider"})
		return
	}
	if provider == "gemini-cli" {
		c.JSON(http.StatusGone, gin.H{"error": "Gemini CLI is no longer supported"})
		return
	}
	normalized := config.NormalizeExcludedModels(body.Models)
	h.updateOAuthExcludedModels(c, provider, normalized)
}

func (h *Handler) DeleteOAuthExcludedModels(c *gin.Context) {
	provider := strings.ToLower(strings.TrimSpace(c.Query("provider")))
	if provider == "" {
		c.JSON(400, gin.H{"error": "missing provider"})
		return
	}
	h.updateOAuthExcludedModels(c, provider, nil)
}

func (h *Handler) updateOAuthExcludedModels(c *gin.Context, provider string, entries []string) {
	h.editOAuthModels(c, func(draft *config.Config) string {
		if provider == "gemini-cli" {
			draft.OAuthExcludedModels = config.NormalizeOAuthExcludedModels(draft.OAuthExcludedModels)
		} else if !setOAuthEntries(&draft.OAuthExcludedModels, provider, entries) {
			return "provider not found"
		}
		return ""
	})
}

// oauth-model-alias: map[string][]OAuthModelAlias
func (h *Handler) GetOAuthModelAlias(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"oauth-model-alias": sanitizedOAuthModelAlias(cfg.OAuthModelAlias)})
}

func (h *Handler) PutOAuthModelAlias(c *gin.Context) {
	data, err := c.GetRawData()
	if err != nil {
		c.JSON(400, gin.H{"error": "failed to read body"})
		return
	}
	var entries map[string][]config.OAuthModelAlias
	if err = json.Unmarshal(data, &entries); err != nil {
		var wrapper struct {
			Items map[string][]config.OAuthModelAlias `json:"items"`
		}
		if err2 := json.Unmarshal(data, &wrapper); err2 != nil {
			c.JSON(400, gin.H{"error": "invalid body"})
			return
		}
		entries = wrapper.Items
	}
	dropRetiredGeminiCLIConfigKey(entries)
	normalized := sanitizedOAuthModelAlias(entries)
	h.editOAuthModels(c, func(draft *config.Config) string {
		draft.OAuthModelAlias = normalized
		return ""
	})
}

func (h *Handler) PatchOAuthModelAlias(c *gin.Context) {
	var body struct {
		Provider *string                  `json:"provider"`
		Channel  *string                  `json:"channel"`
		Aliases  []config.OAuthModelAlias `json:"aliases"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil {
		c.JSON(400, gin.H{"error": "invalid body"})
		return
	}
	channelRaw := ""
	if body.Channel != nil {
		channelRaw = *body.Channel
	} else if body.Provider != nil {
		channelRaw = *body.Provider
	}
	channel := strings.ToLower(strings.TrimSpace(channelRaw))
	if channel == "" {
		c.JSON(400, gin.H{"error": "invalid channel"})
		return
	}
	if channel == "gemini-cli" {
		c.JSON(http.StatusGone, gin.H{"error": "Gemini CLI is no longer supported"})
		return
	}

	normalizedMap := sanitizedOAuthModelAlias(map[string][]config.OAuthModelAlias{channel: body.Aliases})
	normalized := normalizedMap[channel]
	h.updateOAuthModelAlias(c, channel, normalized)
}

func (h *Handler) DeleteOAuthModelAlias(c *gin.Context) {
	channel := strings.ToLower(strings.TrimSpace(c.Query("channel")))
	if channel == "" {
		channel = strings.ToLower(strings.TrimSpace(c.Query("provider")))
	}
	if channel == "" {
		c.JSON(400, gin.H{"error": "missing channel"})
		return
	}
	h.updateOAuthModelAlias(c, channel, nil)
}

func (h *Handler) updateOAuthModelAlias(c *gin.Context, channel string, entries []config.OAuthModelAlias) {
	h.editOAuthModels(c, func(draft *config.Config) string {
		if channel == "gemini-cli" {
			draft.OAuthModelAlias = sanitizedOAuthModelAlias(draft.OAuthModelAlias)
		} else if !setOAuthEntries(&draft.OAuthModelAlias, channel, entries) {
			return "channel not found"
		}
		return ""
	})
}

// PATCH with an empty normalized list and DELETE have the same semantics.
func setOAuthEntries[T any](all *map[string][]T, name string, entries []T) bool {
	if len(entries) == 0 {
		if _, found := (*all)[name]; !found {
			return false
		}
		delete(*all, name)
		if len(*all) == 0 {
			*all = nil
		}
		return true
	}
	if *all == nil {
		*all = make(map[string][]T)
	}
	(*all)[name] = entries
	return true
}

// The write token serializes management edits. The draft lock also excludes
// SetConfig, including hot reloads initiated outside the HTTP middleware.
func (h *Handler) editOAuthModels(c *gin.Context, edit func(*config.Config) string) {
	release, ok := h.beginConfigWrite(c)
	if !ok {
		return
	}
	defer release()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	if missing := edit(h.cfg); missing != "" {
		c.JSON(http.StatusNotFound, gin.H{"error": missing})
		return
	}
	h.persistLocked(c)
}
