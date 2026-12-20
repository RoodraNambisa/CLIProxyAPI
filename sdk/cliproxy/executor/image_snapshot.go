package executor

import (
	"maps"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

// NewChatGPTWebImageConfigSnapshot resolves the same request policy for
// Images, Responses and SDK execution. No caller-owned map is retained.
func NewChatGPTWebImageConfigSnapshot(images config.ImagesConfig, usageProfile string, usageModels map[string]string, autoQuality string) ChatGPTWebImageConfigSnapshot {
	resolved := images.ChatGPTWeb.Resolved()
	return ChatGPTWebImageConfigSnapshot{
		UsageEstimationProfile:        usageProfile,
		UsageModelProfiles:            maps.Clone(usageModels),
		UsageAutoOutputQuality:        autoQuality,
		ModelOutputFormats:            images.ResolvedChatGPTWebModelOutputFormats(),
		DefaultImageModel:             images.ResolvedChatGPTWebDefaultImageModel(),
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
