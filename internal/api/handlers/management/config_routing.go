package management

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
)

// Request retry
func (h SettingsEndpoints) GetRequestRetry(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"request-retry": cfg.RequestRetry})
}
func (h SettingsEndpoints) PutRequestRetry(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v int) { draft.RequestRetry = clampNonNegativeInt(v) })
}

func (h SettingsEndpoints) GetNonRetryableErrors(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"non-retryable-errors": config.NormalizeNonRetryableErrorRules(cfg.NonRetryableErrors)})
}

func (h SettingsEndpoints) PutNonRetryableErrors(c *gin.Context) {
	if h.currentConfig() == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	var body struct {
		Value *[]config.NonRetryableErrorRule `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.set(c, func(candidate *config.Config) {
		candidate.NonRetryableErrors = config.NormalizeNonRetryableErrorRules(*body.Value)
	})
}

func (h SettingsEndpoints) GetAuthModelExclusions(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"auth-model-exclusions":                          config.NormalizeAuthModelExclusionRules(cfg.AuthModelExclusions),
		"auth-model-exclusions-image-priority-supported": true,
	})
}

func (h SettingsEndpoints) PutAuthModelExclusions(c *gin.Context) {
	if h.currentConfig() == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	var body struct {
		Value *[]config.AuthModelExclusionRule `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.set(c, func(candidate *config.Config) {
		candidate.AuthModelExclusions = config.NormalizeAuthModelExclusionRules(*body.Value)
	})
}

// Max retry credentials
func (h SettingsEndpoints) GetMaxRetryCredentials(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"max-retry-credentials": cfg.MaxRetryCredentials})
}
func (h SettingsEndpoints) PutMaxRetryCredentials(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v int) { draft.MaxRetryCredentials = clampNonNegativeInt(v) })
}

// Max retry interval
func (h SettingsEndpoints) GetMaxRetryInterval(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"max-retry-interval": cfg.MaxRetryInterval})
}
func (h SettingsEndpoints) PutMaxRetryInterval(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v int) { draft.MaxRetryInterval = clampNonNegativeInt(v) })
}

// ForceModelPrefix
func (h SettingsEndpoints) GetForceModelPrefix(c *gin.Context) {
	cfg := h.currentConfig()
	c.JSON(200, gin.H{"force-model-prefix": cfg != nil && cfg.ForceModelPrefix})
}
func (h SettingsEndpoints) PutForceModelPrefix(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v bool) { draft.ForceModelPrefix = v })
}

func normalizeRoutingStrategy(strategy string) (string, bool) {
	return config.NormalizeRoutingStrategy(strategy)
}

func clampNonNegativeInt(value int) int {
	if value < 0 {
		return 0
	}
	return value
}

func normalizeFillFirstRange(value int) int {
	return config.NormalizeFillFirstRange(value)
}

func normalizeFillFirstPerAuthRPM(value int) int {
	return config.NormalizeFillFirstPerAuthRPM(value)
}

func normalizePerAuthRequestLimit(value int) int {
	return config.NormalizePerAuthRequestLimit(value)
}

func normalizePerAuthRequestWindowMinutes(value int) int {
	return config.NormalizePerAuthRequestWindowMinutes(value)
}

func (h SettingsEndpoints) updateRoutingConfig(c *gin.Context, update func(*config.RoutingConfig)) bool {
	if h.currentConfig() == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "config not initialized"})
		return false
	}
	return h.change(c, func(candidate *config.Config) bool {
		routing := candidate.Routing
		update(&routing)
		normalized, errNormalize := config.NormalizeRoutingConfig(routing)
		if errNormalize != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid routing config", "message": errNormalize.Error()})
			return false
		}
		candidate.Routing = normalized
		return true
	})
}

// RoutingStrategy
func (h SettingsEndpoints) GetRoutingStrategy(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	strategy, ok := normalizeRoutingStrategy(cfg.Routing.Strategy)
	if !ok {
		c.JSON(200, gin.H{"strategy": strings.TrimSpace(cfg.Routing.Strategy)})
		return
	}
	c.JSON(200, gin.H{"strategy": strategy})
}
func (h SettingsEndpoints) PutRoutingStrategy(c *gin.Context) {
	var body struct {
		Value *string `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	normalized, ok := normalizeRoutingStrategy(*body.Value)
	if !ok {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid strategy"})
		return
	}
	if !h.updateRoutingConfig(c, func(routing *config.RoutingConfig) {
		routing.Strategy = normalized
	}) {
		return
	}
}

func (h SettingsEndpoints) GetRoutingFillFirstRange(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"fill-first-range": normalizeFillFirstRange(cfg.Routing.FillFirstRange)})
}

func (h SettingsEndpoints) PutRoutingFillFirstRange(c *gin.Context) {
	var body struct {
		Value *int `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	if !h.updateRoutingConfig(c, func(routing *config.RoutingConfig) {
		routing.FillFirstRange = normalizeFillFirstRange(*body.Value)
	}) {
		return
	}
}

func (h SettingsEndpoints) GetRoutingFillFirstPerAuthRPM(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"fill-first-per-auth-rpm": normalizeFillFirstPerAuthRPM(cfg.Routing.FillFirstPerAuthRPM)})
}

func (h SettingsEndpoints) PutRoutingFillFirstPerAuthRPM(c *gin.Context) {
	var body struct {
		Value *int `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	if !h.updateRoutingConfig(c, func(routing *config.RoutingConfig) {
		routing.FillFirstPerAuthRPM = normalizeFillFirstPerAuthRPM(*body.Value)
	}) {
		return
	}
}

func (h SettingsEndpoints) GetRoutingPerAuthRequestLimit(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"per-auth-request-limit": normalizePerAuthRequestLimit(cfg.Routing.PerAuthRequestLimit)})
}

func (h SettingsEndpoints) PutRoutingPerAuthRequestLimit(c *gin.Context) {
	var body struct {
		Value *int `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	if !h.updateRoutingConfig(c, func(routing *config.RoutingConfig) {
		routing.PerAuthRequestLimit = normalizePerAuthRequestLimit(*body.Value)
	}) {
		return
	}
}

func (h SettingsEndpoints) GetRoutingPerAuthRequestWindowMinutes(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"per-auth-request-window-minutes": normalizePerAuthRequestWindowMinutes(cfg.Routing.PerAuthRequestWindowMinutes)})
}

func (h SettingsEndpoints) PutRoutingPerAuthRequestWindowMinutes(c *gin.Context) {
	var body struct {
		Value *int `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	if !h.updateRoutingConfig(c, func(routing *config.RoutingConfig) {
		routing.PerAuthRequestWindowMinutes = normalizePerAuthRequestWindowMinutes(*body.Value)
	}) {
		return
	}
}

func (h SettingsEndpoints) GetRoutingPriorityOverrides(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"priority-overrides": cfg.Routing.PriorityOverrides, "features": gin.H{"credential_request_limits": true, "codex_identity_policy": true, "session_affinity_capacity_spillover": true, "service_tier_policy": true}})
}

func (h SettingsEndpoints) PutRoutingPriorityOverrides(c *gin.Context) {
	var body struct {
		Value *[]config.RoutingPriorityOverride `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	if !h.updateRoutingConfig(c, func(routing *config.RoutingConfig) {
		routing.PriorityOverrides = *body.Value
	}) {
		return
	}
}

// Proxy URL
func (h SettingsEndpoints) GetProxyURL(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	proxyURL := proxyutil.MaskProxyURL(cfg.ProxyURL)
	c.JSON(200, gin.H{"proxy-url": proxyURL})
}
func (h SettingsEndpoints) PutProxyURL(c *gin.Context) {
	var body struct {
		Value *string `json:"value"`
	}
	if errBind := c.ShouldBindJSON(&body); errBind != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.change(c, func(candidate *config.Config) bool {
		value := strings.TrimSpace(*body.Value)
		if isMaskedProxyURL(value) && !replaceMaskedProxyRequested(c) {
			if !proxyutil.MaskedProxyURLMatches(value, candidate.ProxyURL) {
				c.JSON(http.StatusBadRequest, gin.H{"error": "value must contain the complete proxy credential"})
				return false
			}
			value = candidate.ProxyURL
		}
		candidate.ProxyURL = value
		return true
	})
}

func (h SettingsEndpoints) DeleteProxyURL(c *gin.Context) {
	h.set(c, func(candidate *config.Config) { candidate.ProxyURL = "" })
}
