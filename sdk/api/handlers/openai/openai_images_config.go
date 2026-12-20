package openai

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"github.com/tidwall/sjson"
)

func (h *OpenAIImagesAPIHandler) imagesCodexModel() string {
	if h != nil && h.Cfg != nil {
		if model := strings.TrimSpace(h.Cfg.Images.CodexModel); model != "" {
			return model
		}
	}
	return defaultImagesCodexModel
}

func (h *OpenAIImagesAPIHandler) imagesImageModel() string {
	return h.imageModelsConfig().ResolvedImageModel()
}

func (h *OpenAIImagesAPIHandler) imagesNAggregationEnabled() bool {
	if h != nil && h.Cfg != nil && h.Cfg.Images.EnableNAggregation != nil {
		return *h.Cfg.Images.EnableNAggregation
	}
	return false
}

func (h *OpenAIImagesAPIHandler) imagesOverrideResponseFormatURLEnabled() bool {
	if h != nil && h.Cfg != nil {
		if h.Cfg.Images.OverrideResponseFormatURL != nil {
			return *h.Cfg.Images.OverrideResponseFormatURL
		}
		return h.Cfg.Images.OverrideUnsupportedParams
	}
	return false
}

func (h *OpenAIImagesAPIHandler) imagesResponseFormatURLDataURLEnabled() bool {
	if h != nil && h.Cfg != nil && h.Cfg.Images.ResponseFormatURLDataURL != nil {
		return *h.Cfg.Images.ResponseFormatURLDataURL
	}
	return false
}

func (h *OpenAIImagesAPIHandler) imagesOverrideTransparentBackgroundEnabled() bool {
	if h != nil && h.Cfg != nil {
		if h.Cfg.Images.OverrideTransparentBackground != nil {
			return *h.Cfg.Images.OverrideTransparentBackground
		}
		return h.Cfg.Images.OverrideUnsupportedParams
	}
	return false
}

func (h *OpenAIImagesAPIHandler) imagesOverrideInputFidelityEnabled() bool {
	if h != nil && h.Cfg != nil {
		if h.Cfg.Images.OverrideInputFidelity != nil {
			return *h.Cfg.Images.OverrideInputFidelity
		}
		return h.Cfg.Images.OverrideUnsupportedParams
	}
	return false
}

func (h *OpenAIImagesAPIHandler) chatGPTWebIgnoreUnsupportedImageParams() bool {
	return h != nil && h.Cfg != nil && h.Cfg.Images.ChatGPTWeb.IgnoreUnsupportedParams
}

func (h *OpenAIImagesAPIHandler) chatGPTWebImageConfigSnapshot() coreexecutor.ChatGPTWebImageConfigSnapshot {
	resolved := sdkconfig.ChatGPTWebImageConfig{}.Resolved()
	if h != nil && h.Cfg != nil {
		resolved = h.Cfg.Images.ChatGPTWeb.Resolved()
	}
	usageProfile, usageModels, autoQuality := h.ChatGPTWebImageUsagePolicySnapshot()
	return coreexecutor.ChatGPTWebImageConfigSnapshot{
		UsageEstimationProfile:        usageProfile,
		UsageModelProfiles:            usageModels,
		UsageAutoOutputQuality:        autoQuality,
		ModelOutputFormats:            h.imageModelsConfig().ResolvedChatGPTWebModelOutputFormats(),
		DefaultImageModel:             h.imageModelsConfig().ResolvedChatGPTWebDefaultImageModel(),
		UpstreamModel:                 resolved.UpstreamModel,
		ReasoningMode:                 resolved.ReasoningMode,
		AutoCleanupLibraryOnFull:      resolved.AutoCleanupLibraryOnFull,
		RemoteImageURLEnabled:         resolved.RemoteImageURLEnabled,
		RemoteImageURLDownloadMode:    resolved.RemoteImageURLDownloadMode,
		NormalizeMismatchedImageMIME:  resolved.NormalizeMismatchedImageMIME,
		NormalizeRemoteImageMIME:      resolved.NormalizeRemoteImageMIME,
		AdaptSizeToAspectRatio:        resolved.AdaptSizeToAspectRatio,
		StrictSize:                    resolved.StrictSize,
		GIFAllowAspectRatioMismatch:   resolved.GIFAllowAspectRatioMismatch,
		AspectRatioMaxErrorPercent:    resolved.AspectRatioMaxErrorPercent,
		GIFAspectRatioMaxErrorPercent: &resolved.GIFAspectRatioMaxErrorPercent,
		MaxResizeEdgePixels:           resolved.MaxResizeEdgePixels,
		ResizeToRequestedSize:         resolved.ResizeToRequestedSize,
		ResizeFilter:                  resolved.ResizeFilter,
		MaxImageResponseBytes:         resolved.MaxImageResponseMegabytes << 20,
		MaxN:                          resolved.MaxN,
		NAggregationConcurrency:       resolved.NAggregationConcurrency,
		NAggregationMaxRetries:        resolved.NAggregationMaxRetries,
		NAggregationReturnPartial:     resolved.NAggregationReturnPartial,
	}
}

func imageSSEPendingByteLimit(snapshot coreexecutor.ChatGPTWebImageConfigSnapshot) int {
	responseBytes := imageResponseByteLimit(snapshot)
	return ((responseBytes + 2) / 3 * 4) + imageSSEFrameOverhead
}

func (h *OpenAIImagesAPIHandler) imagesNativeEnabled(op imageOperation) bool {
	return h.nativeImageEndpointConfig(op).Enabled
}

func (h *OpenAIImagesAPIHandler) nativeImageEndpointConfig(op imageOperation) sdkconfig.NativeImageEndpointConfig {
	defaultMessage := "Native image generation is not enabled for model {model}"
	if h == nil || h.Cfg == nil {
		return nativeImageEndpointConfigWithDefaults(sdkconfig.NativeImageEndpointConfig{}, defaultMessage)
	}
	if op.action == imageEditOperation.action {
		defaultMessage = "Native image edit is not enabled for model {model}"
		return nativeImageEndpointConfigWithDefaults(h.Cfg.Images.Native.Edits, defaultMessage)
	}
	return nativeImageEndpointConfigWithDefaults(h.Cfg.Images.Native.Generations, defaultMessage)
}

func nativeImageEndpointConfigWithDefaults(cfg sdkconfig.NativeImageEndpointConfig, defaultMessage string) sdkconfig.NativeImageEndpointConfig {
	if len(cfg.Models) == 0 {
		cfg.Models = sdkconfig.DefaultCodexImageModels()
	}
	if cfg.UnsupportedModelStatusCode < http.StatusBadRequest || cfg.UnsupportedModelStatusCode > 599 {
		cfg.UnsupportedModelStatusCode = http.StatusBadRequest
	}
	cfg.UnsupportedModelMessage = strings.TrimSpace(cfg.UnsupportedModelMessage)
	if cfg.UnsupportedModelMessage == "" {
		cfg.UnsupportedModelMessage = defaultMessage
	}
	return cfg
}

func nativeImagesAlt(op imageOperation) string {
	if op.action == imageEditOperation.action {
		return nativeImagesEdits
	}
	return nativeImagesGenerations
}

func nativeImageModelAllowed(models []string, model string) bool {
	model = strings.TrimSpace(model)
	if model == "" {
		return false
	}
	modelKey := nativeImageModelKey(model)
	for _, allowed := range models {
		allowed = strings.TrimSpace(allowed)
		if allowed == "" {
			continue
		}
		if strings.EqualFold(allowed, model) || nativeImageModelKey(allowed) == modelKey {
			return true
		}
	}
	return false
}

func nativeImageModelKey(model string) string {
	model = strings.ToLower(strings.TrimSpace(model))
	if idx := strings.LastIndex(model, "/"); idx >= 0 && idx+1 < len(model) {
		return model[idx+1:]
	}
	return model
}

func nativeImageUnsupportedModelMessage(template string, model string) string {
	template = strings.TrimSpace(template)
	if template == "" {
		template = "Native image request is not enabled for model {model}"
	}
	return strings.ReplaceAll(template, "{model}", strings.TrimSpace(model))
}

func applyNativeImageParamRules(rawJSON []byte, rules []string) []byte {
	out := rawJSON
	for _, rule := range rules {
		rule = strings.TrimSpace(rule)
		if rule == "" {
			continue
		}
		path, value, hasValue := strings.Cut(rule, "=")
		path = strings.TrimSpace(path)
		if path == "" {
			continue
		}
		if !hasValue {
			updated, err := sjson.DeleteBytes(out, path)
			if err == nil {
				out = updated
			}
			continue
		}
		value = strings.TrimSpace(value)
		if rawValue, ok := nativeImageRuleJSONValue(value); ok {
			updated, err := sjson.SetRawBytes(out, path, rawValue)
			if err == nil {
				out = updated
			}
			continue
		}
		updated, err := sjson.SetBytes(out, path, value)
		if err == nil {
			out = updated
		}
	}
	return out
}

func nativeImageRuleJSONValue(value string) ([]byte, bool) {
	if value == "" {
		return nil, false
	}
	raw := []byte(value)
	if !json.Valid(raw) {
		return nil, false
	}
	return raw, true
}

func imageStreamFlushInterval(cfg *sdkconfig.SDKConfig) *time.Duration {
	if cfg == nil || !imageStreamFlushEnabled(cfg) {
		return nil
	}
	ms := cfg.Images.StreamFlushIntervalMS
	if ms <= 0 {
		ms = cfg.Streaming.StreamFlushIntervalMS
	}
	if ms <= 0 {
		return nil
	}
	interval := time.Duration(ms) * time.Millisecond
	return &interval
}

func imageStreamFlushMinBytes(cfg *sdkconfig.SDKConfig) int {
	if cfg == nil || !imageStreamFlushEnabled(cfg) {
		return 0
	}
	if cfg.Images.StreamFlushMinBytes > 0 {
		return cfg.Images.StreamFlushMinBytes
	}
	if cfg.Streaming.StreamFlushMinBytes > 0 {
		return cfg.Streaming.StreamFlushMinBytes
	}
	return 0
}

func imageStreamFlushEnabled(cfg *sdkconfig.SDKConfig) bool {
	if cfg == nil || cfg.Images.EnableStreamFlush == nil {
		return true
	}
	return *cfg.Images.EnableStreamFlush
}

func responseStreamFlushInterval(cfg *sdkconfig.SDKConfig) *time.Duration {
	interval := handlers.StreamingFlushInterval(cfg)
	if interval <= 0 {
		return nil
	}
	return &interval
}

func responseStreamFlushMinBytes(cfg *sdkconfig.SDKConfig) int {
	return handlers.StreamingFlushMinBytes(cfg)
}

func (h *OpenAIImagesAPIHandler) imagesUnsupportedStatusCode() int {
	if h != nil && h.Cfg != nil {
		if code := h.Cfg.Images.UnsupportedStatusCode; code >= http.StatusBadRequest && code <= 599 {
			return code
		}
	}
	return http.StatusBadRequest
}

func (h *OpenAIImagesAPIHandler) writeImagesRequestError(c *gin.Context, err error) {
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		h.writeImagesError(c, http.StatusRequestEntityTooLarge, err)
		return
	}
	var unsupported imageUnsupportedError
	if errors.As(err, &unsupported) {
		h.writeImagesError(c, h.imagesUnsupportedStatusCode(), err)
		return
	}
	h.writeImagesError(c, http.StatusBadRequest, err)
}

func (h *OpenAIImagesAPIHandler) writeImagesError(c *gin.Context, status int, err error) {
	if timeout := h.ImageRequestTimeoutResponseForGin(c); timeout != nil {
		h.WriteErrorResponse(c, timeout)
		return
	}
	h.WriteErrorResponse(c, &interfaces.ErrorMessage{StatusCode: status, Error: err})
}

func unsupportedImageErrorf(format string, args ...any) error {
	return imageUnsupportedError{err: fmt.Errorf(format, args...)}
}
