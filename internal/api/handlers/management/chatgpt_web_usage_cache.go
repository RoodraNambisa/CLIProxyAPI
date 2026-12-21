package management

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"github.com/gin-gonic/gin"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/systemmetrics"
)

type chatGPTWebUsageCacheSnapshotter interface {
	UsageCacheSnapshot() helps.ChatGPTWebUsageCacheSnapshot
}

type chatGPTWebUsageCacheRequest struct {
	EstimateTokenUsage json.RawMessage `json:"estimate-token-usage"`
	UsageCache         json.RawMessage `json:"usage-cache"`
	ImageUsage         json.RawMessage `json:"image-usage"`
}

type chatGPTWebUsageCacheSettingsRequest struct {
	Enabled                  json.RawMessage `json:"enabled"`
	DiskThresholdMB          json.RawMessage `json:"disk-threshold-mb"`
	MaxDiskSizeMB            json.RawMessage `json:"max-disk-size-mb"`
	ResourceGuardEnabled     json.RawMessage `json:"resource-guard-enabled"`
	MinAvailableDiskMB       json.RawMessage `json:"min-available-disk-mb"`
	MaxFilesystemUsedPercent json.RawMessage `json:"max-filesystem-used-percent"`
	OrphanRetentionMinutes   json.RawMessage `json:"orphan-retention-minutes"`
	Path                     json.RawMessage `json:"path"`
}

type chatGPTWebImageUsageRequest struct {
	EstimationProfile json.RawMessage `json:"estimation-profile"`
	ModelProfiles     json.RawMessage `json:"model-profiles"`
	AutoOutputQuality json.RawMessage `json:"auto-output-quality"`
	FallbackUsage     json.RawMessage `json:"fallback-usage"`
}

type chatGPTWebImageFallbackUsageRequest struct {
	Enabled           json.RawMessage `json:"enabled"`
	InputTextTokens   json.RawMessage `json:"input-text-tokens"`
	InputImageTokens  json.RawMessage `json:"input-image-tokens"`
	OutputTextTokens  json.RawMessage `json:"output-text-tokens"`
	OutputImageTokens json.RawMessage `json:"output-image-tokens"`
}

type chatGPTWebImageUsageResponse struct {
	EstimationProfile      string                                            `json:"estimation-profile"`
	ModelProfiles          map[string]string                                 `json:"model-profiles"`
	EffectiveModelProfiles map[string]string                                 `json:"effective-model-profiles"`
	AutoOutputQuality      string                                            `json:"auto-output-quality"`
	FallbackUsage          config.ResolvedChatGPTWebImageFallbackUsageConfig `json:"fallback-usage"`
}

type chatGPTWebUsageCacheResponse struct {
	ImageOutputEstimator string                                    `json:"image-output-estimator"`
	EstimateTokenUsage   bool                                      `json:"estimate-token-usage"`
	UsageCache           config.ResolvedChatGPTWebUsageCacheConfig `json:"usage-cache"`
	ImageUsage           chatGPTWebImageUsageResponse              `json:"image-usage"`
	Stats                helps.ChatGPTWebUsageCacheSnapshot        `json:"stats"`
	Filesystem           systemmetrics.FilesystemSnapshot          `json:"filesystem"`
}

// GetChatGPTWebUsageCache returns effective accounting settings and runtime storage statistics.
func (h *Handler) GetChatGPTWebUsageCache(c *gin.Context) {
	if h == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	response := chatGPTWebUsageCacheResponse{
		ImageOutputEstimator: helps.ChatGPTWebImageUsageEstimator,
		EstimateTokenUsage:   cfg.ChatGPTWeb.TokenUsageEstimationEnabled(),
		UsageCache:           cfg.ChatGPTWeb.UsageCache.Resolved(),
		ImageUsage: chatGPTWebImageUsageResponse{
			EstimationProfile:      cfg.ChatGPTWeb.ImageUsage.ResolvedEstimationProfile(),
			ModelProfiles:          cfg.ChatGPTWeb.ImageUsage.ResolvedModelProfiles(),
			EffectiveModelProfiles: cfg.ChatGPTWeb.ImageUsage.EffectiveModelProfiles(cfg.Images),
			AutoOutputQuality:      cfg.ChatGPTWeb.ImageUsage.ResolvedAutoOutputQuality(),
			FallbackUsage:          cfg.ChatGPTWeb.ImageUsage.FallbackUsage.Resolved(),
		},
	}
	if response.ImageUsage.ModelProfiles == nil {
		response.ImageUsage.ModelProfiles = map[string]string{}
	}
	manager := h.coreAuthRuntimeManager()
	if manager != nil {
		if registered, ok := manager.Executor(chatgptwebauth.Provider); ok {
			if snapshotter, okSnapshotter := registered.(chatGPTWebUsageCacheSnapshotter); okSnapshotter {
				response.Stats = snapshotter.UsageCacheSnapshot()
			}
		}
	}
	response.Filesystem = systemmetrics.CollectFilesystem(
		chatGPTWebUsageCacheFilesystemPath(response.UsageCache.Path),
	)
	c.JSON(http.StatusOK, response)
}

// PutChatGPTWebUsageCache replaces all Web accounting settings.
func (h *Handler) PutChatGPTWebUsageCache(c *gin.Context) {
	h.updateChatGPTWebUsageCache(c, true)
}

// PatchChatGPTWebUsageCache updates supplied Web accounting settings.
func (h *Handler) PatchChatGPTWebUsageCache(c *gin.Context) {
	h.updateChatGPTWebUsageCache(c, false)
}

func (h *Handler) updateChatGPTWebUsageCache(c *gin.Context, replace bool) {
	request, errDecode := decodeChatGPTWebUsageCacheRequest(c)
	if errDecode != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errDecode.Error()})
		return
	}
	if replace && !request.complete() {
		c.JSON(http.StatusBadRequest, gin.H{"error": "all ChatGPT Web usage fields are required"})
		return
	}
	if h == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}

	h.settings.mu.Lock()
	if h.settings.draft == nil {
		h.settings.mu.Unlock()
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	previous := h.settings.draft.ChatGPTWeb
	candidate := previous
	if replace {
		orphanRetentionMinutes := candidate.UsageCache.OrphanRetentionMinutes
		candidate.EstimateTokenUsage = nil
		candidate.UsageCache = config.ChatGPTWebUsageCacheConfig{}
		candidate.UsageCache.OrphanRetentionMinutes = orphanRetentionMinutes
		candidate.ImageUsage = config.ChatGPTWebImageUsageConfig{
			EstimationProfile: previous.ImageUsage.EstimationProfile,
			ModelProfiles:     previous.ImageUsage.ModelProfiles,
		}
	}
	if errApply := request.apply(&candidate, replace); errApply != nil {
		h.settings.mu.Unlock()
		c.JSON(http.StatusBadRequest, gin.H{"error": errApply.Error()})
		return
	}
	if errValidate := candidate.Validate(); errValidate != nil {
		h.settings.mu.Unlock()
		c.JSON(http.StatusBadRequest, gin.H{"error": errValidate.Error()})
		return
	}
	if errProfiles := candidate.ImageUsage.ValidateModelProfiles(h.settings.draft.Images); errProfiles != nil {
		h.settings.mu.Unlock()
		c.JSON(http.StatusBadRequest, gin.H{"error": errProfiles.Error()})
		return
	}
	candidate.ImageUsage.ModelProfiles = candidate.ImageUsage.ResolvedModelProfiles()
	h.settings.draft.ChatGPTWeb = candidate
	if !h.persistLocked(c) {
		if h.settings.draft != nil {
			h.settings.draft.ChatGPTWeb = previous
		}
		h.settings.mu.Unlock()
		return
	}
	manager := h.coreAuthRuntimeManager()
	appliedConfig := h.settings.published.Load()
	h.settings.mu.Unlock()
	if manager != nil {
		if registered, ok := manager.Executor(chatgptwebauth.Provider); ok {
			if updater, okUpdater := registered.(chatGPTWebSentinelConfigUpdater); okUpdater {
				updater.UpdateConfig(appliedConfig)
			}
		}
	}
}

func decodeChatGPTWebUsageCacheRequest(c *gin.Context) (chatGPTWebUsageCacheRequest, error) {
	var raw json.RawMessage
	decoder := json.NewDecoder(c.Request.Body)
	if errDecode := decoder.Decode(&raw); errDecode != nil {
		return chatGPTWebUsageCacheRequest{}, fmt.Errorf("invalid body: %w", errDecode)
	}
	if errTrailing := decoder.Decode(&struct{}{}); errTrailing != io.EOF {
		return chatGPTWebUsageCacheRequest{}, fmt.Errorf("invalid body")
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return chatGPTWebUsageCacheRequest{}, fmt.Errorf("invalid body: object required")
	}
	var request chatGPTWebUsageCacheRequest
	strict := json.NewDecoder(bytes.NewReader(trimmed))
	strict.DisallowUnknownFields()
	if errDecode := strict.Decode(&request); errDecode != nil {
		return request, fmt.Errorf("invalid body: %w", errDecode)
	}
	return request, nil
}

func (request chatGPTWebUsageCacheRequest) complete() bool {
	if len(request.EstimateTokenUsage) == 0 || len(request.UsageCache) == 0 || len(request.ImageUsage) == 0 {
		return false
	}
	usageCache, errCache := decodeChatGPTWebUsageCacheSettings(request.UsageCache)
	imageUsage, errImage := decodeChatGPTWebImageUsage(request.ImageUsage)
	return errCache == nil && errImage == nil && usageCache.complete() && imageUsage.complete()
}

func (request chatGPTWebUsageCacheRequest) apply(candidate *config.ChatGPTWebConfig, replace bool) error {
	if candidate == nil {
		return fmt.Errorf("configuration unavailable")
	}
	if len(request.EstimateTokenUsage) > 0 {
		value, errValue := decodeSentinelBool(request.EstimateTokenUsage)
		if errValue != nil {
			return fmt.Errorf("invalid estimate-token-usage")
		}
		candidate.EstimateTokenUsage = &value
	}
	if len(request.UsageCache) > 0 {
		decoded, errCache := decodeChatGPTWebUsageCacheSettings(request.UsageCache)
		if errCache != nil {
			return errCache
		}
		if replace && !decoded.complete() {
			return fmt.Errorf("all usage-cache fields are required")
		}
		if errApply := decoded.apply(&candidate.UsageCache); errApply != nil {
			return errApply
		}
	}
	if len(request.ImageUsage) > 0 {
		decoded, errImage := decodeChatGPTWebImageUsage(request.ImageUsage)
		if errImage != nil {
			return errImage
		}
		if replace && !decoded.complete() {
			return fmt.Errorf("all image-usage fields are required")
		}
		if len(decoded.EstimationProfile) > 0 {
			if bytes.Equal(bytes.TrimSpace(decoded.EstimationProfile), []byte("null")) || json.Unmarshal(decoded.EstimationProfile, &candidate.ImageUsage.EstimationProfile) != nil || candidate.ImageUsage.EstimationProfile == "" {
				return fmt.Errorf("invalid image-usage.estimation-profile")
			}
		}
		if len(decoded.ModelProfiles) > 0 {
			var profiles map[string]string
			if bytes.Equal(bytes.TrimSpace(decoded.ModelProfiles), []byte("null")) || json.Unmarshal(decoded.ModelProfiles, &profiles) != nil {
				return fmt.Errorf("invalid image-usage.model-profiles")
			}
			candidate.ImageUsage.ModelProfiles = profiles
		}
		if len(decoded.AutoOutputQuality) > 0 {
			var value string
			if errValue := json.Unmarshal(decoded.AutoOutputQuality, &value); errValue != nil {
				return fmt.Errorf("invalid auto-output-quality")
			}
			candidate.ImageUsage.AutoOutputQuality = value
		}
		if len(decoded.FallbackUsage) > 0 {
			fallback, errFallback := decodeChatGPTWebImageFallbackUsage(decoded.FallbackUsage)
			if errFallback != nil {
				return errFallback
			}
			if replace && !fallback.complete() {
				return fmt.Errorf("all fallback-usage fields are required")
			}
			if errApply := fallback.apply(&candidate.ImageUsage.FallbackUsage); errApply != nil {
				return errApply
			}
		}
	}
	return nil
}

func decodeChatGPTWebUsageCacheSettings(raw json.RawMessage) (chatGPTWebUsageCacheSettingsRequest, error) {
	var request chatGPTWebUsageCacheSettingsRequest
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return request, fmt.Errorf("usage-cache must be an object")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if errDecode := decoder.Decode(&request); errDecode != nil {
		return request, fmt.Errorf("invalid usage-cache: %w", errDecode)
	}
	return request, nil
}

func (request chatGPTWebUsageCacheSettingsRequest) complete() bool {
	return len(request.Enabled) > 0 &&
		len(request.DiskThresholdMB) > 0 &&
		len(request.MaxDiskSizeMB) > 0 &&
		len(request.Path) > 0
}

func (request chatGPTWebUsageCacheSettingsRequest) apply(candidate *config.ChatGPTWebUsageCacheConfig) error {
	if len(request.Enabled) > 0 {
		value, errValue := decodeSentinelBool(request.Enabled)
		if errValue != nil {
			return fmt.Errorf("invalid usage-cache.enabled")
		}
		candidate.Enabled = &value
	}
	if len(request.ResourceGuardEnabled) > 0 {
		value, errValue := decodeSentinelBool(request.ResourceGuardEnabled)
		if errValue != nil {
			return fmt.Errorf("invalid usage-cache.resource-guard-enabled")
		}
		candidate.ResourceGuardEnabled = &value
	}
	decodeInt64 := func(name string, raw json.RawMessage, target **int64) error {
		if len(raw) == 0 {
			return nil
		}
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return fmt.Errorf("invalid %s", name)
		}
		var value int64
		if errValue := json.Unmarshal(raw, &value); errValue != nil {
			return fmt.Errorf("invalid %s", name)
		}
		*target = &value
		return nil
	}
	if errThreshold := decodeInt64("usage-cache.disk-threshold-mb", request.DiskThresholdMB, &candidate.DiskThresholdMB); errThreshold != nil {
		return errThreshold
	}
	if errMax := decodeInt64("usage-cache.max-disk-size-mb", request.MaxDiskSizeMB, &candidate.MaxDiskSizeMB); errMax != nil {
		return errMax
	}
	if errMinAvailable := decodeInt64("usage-cache.min-available-disk-mb", request.MinAvailableDiskMB, &candidate.MinAvailableDiskMB); errMinAvailable != nil {
		return errMinAvailable
	}
	if len(request.MaxFilesystemUsedPercent) > 0 {
		if bytes.Equal(bytes.TrimSpace(request.MaxFilesystemUsedPercent), []byte("null")) {
			return fmt.Errorf("invalid usage-cache.max-filesystem-used-percent")
		}
		var value int
		if errValue := json.Unmarshal(request.MaxFilesystemUsedPercent, &value); errValue != nil {
			return fmt.Errorf("invalid usage-cache.max-filesystem-used-percent")
		}
		candidate.MaxFilesystemUsedPercent = &value
	}
	if len(request.OrphanRetentionMinutes) > 0 {
		if bytes.Equal(bytes.TrimSpace(request.OrphanRetentionMinutes), []byte("null")) {
			return fmt.Errorf("invalid usage-cache.orphan-retention-minutes")
		}
		var value int
		if errValue := json.Unmarshal(request.OrphanRetentionMinutes, &value); errValue != nil {
			return fmt.Errorf("invalid usage-cache.orphan-retention-minutes")
		}
		candidate.OrphanRetentionMinutes = &value
	}
	if len(request.Path) > 0 {
		if bytes.Equal(bytes.TrimSpace(request.Path), []byte("null")) {
			return fmt.Errorf("invalid usage-cache.path")
		}
		if errValue := json.Unmarshal(request.Path, &candidate.Path); errValue != nil {
			return fmt.Errorf("invalid usage-cache.path")
		}
	}
	return nil
}

func decodeChatGPTWebImageUsage(raw json.RawMessage) (chatGPTWebImageUsageRequest, error) {
	var request chatGPTWebImageUsageRequest
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return request, fmt.Errorf("image-usage must be an object")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if errDecode := decoder.Decode(&request); errDecode != nil {
		return request, fmt.Errorf("invalid image-usage: %w", errDecode)
	}
	return request, nil
}

func (request chatGPTWebImageUsageRequest) complete() bool {
	return len(request.AutoOutputQuality) > 0
}

func decodeChatGPTWebImageFallbackUsage(raw json.RawMessage) (chatGPTWebImageFallbackUsageRequest, error) {
	var request chatGPTWebImageFallbackUsageRequest
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return request, fmt.Errorf("fallback-usage must be an object")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if errDecode := decoder.Decode(&request); errDecode != nil {
		return request, fmt.Errorf("invalid fallback-usage: %w", errDecode)
	}
	return request, nil
}

func (request chatGPTWebImageFallbackUsageRequest) complete() bool {
	return len(request.Enabled) > 0 &&
		len(request.InputTextTokens) > 0 &&
		len(request.InputImageTokens) > 0 &&
		len(request.OutputTextTokens) > 0 &&
		len(request.OutputImageTokens) > 0
}

func (request chatGPTWebImageFallbackUsageRequest) apply(candidate *config.ChatGPTWebImageFallbackUsageConfig) error {
	if candidate == nil {
		return fmt.Errorf("configuration unavailable")
	}
	if len(request.Enabled) > 0 {
		value, errValue := decodeSentinelBool(request.Enabled)
		if errValue != nil {
			return fmt.Errorf("invalid fallback-usage.enabled")
		}
		candidate.Enabled = &value
	}
	decodeInt64 := func(name string, raw json.RawMessage, target **int64) error {
		if len(raw) == 0 {
			return nil
		}
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return fmt.Errorf("invalid %s", name)
		}
		var value int64
		if errValue := json.Unmarshal(raw, &value); errValue != nil {
			return fmt.Errorf("invalid %s", name)
		}
		*target = &value
		return nil
	}
	if errValue := decodeInt64("fallback-usage.input-text-tokens", request.InputTextTokens, &candidate.InputTextTokens); errValue != nil {
		return errValue
	}
	if errValue := decodeInt64("fallback-usage.input-image-tokens", request.InputImageTokens, &candidate.InputImageTokens); errValue != nil {
		return errValue
	}
	if errValue := decodeInt64("fallback-usage.output-text-tokens", request.OutputTextTokens, &candidate.OutputTextTokens); errValue != nil {
		return errValue
	}
	return decodeInt64("fallback-usage.output-image-tokens", request.OutputImageTokens, &candidate.OutputImageTokens)
}
