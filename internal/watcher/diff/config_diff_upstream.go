package diff

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func appendUpstreamChanges(dst []string, old, next *config.Config) []string {
	if !reflect.DeepEqual(old.XAI, next.XAI) {
		dst = append(dst, "xai: upstream address, global headers, request defaults or identity policy changed")
	}
	if !reflect.DeepEqual(old.Codex.TimeContext, next.Codex.TimeContext) {
		dst = append(dst, "codex.time-context changed")
	}
	if !reflect.DeepEqual(old.ProxyRegion, next.ProxyRegion) {
		dst = append(dst, "global proxy region changed")
	}
	if !reflect.DeepEqual(old.EffectiveProxyIP(), next.EffectiveProxyIP()) {
		dst = append(dst, "proxy-ip metadata settings changed")
	}
	dst = appendCodexChanges(dst, &old.Codex, &next.Codex)
	return appendScalar(dst, "codex-fingerprint.session-identity-pool-size: %d -> %d",
		old.CodexFingerprint.ResolvedSessionIdentityPoolSize(), next.CodexFingerprint.ResolvedSessionIdentityPoolSize())
}

func appendCodexChanges(dst []string, old, next *config.CodexConfig) []string {
	dst = appendScalar(dst, "codex.identity-confuse: %t -> %t", old.IdentityConfuse, next.IdentityConfuse)
	if old.BaseURL != next.BaseURL {
		dst = append(dst, "codex.base-url: updated")
	}
	dst = appendScalar(dst, "codex.upstream-request-compression: %s -> %s",
		old.UpstreamRequestCompression, next.UpstreamRequestCompression)
	if !reflect.DeepEqual(old.ServiceTierRules, next.ServiceTierRules) {
		dst = append(dst, "codex.service-tier-rules: updated")
	}
	dst = appendScalar(dst, "codex.allow-client-service-tier: %t -> %t", old.AllowClientServiceTier, next.AllowClientServiceTier)
	dst = appendScalar(dst, "codex.live-enabled: %t -> %t", old.LiveEnabled, next.LiveEnabled)
	if !reflect.DeepEqual(old.LiveMediaRelay, next.LiveMediaRelay) {
		dst = append(dst, "codex.live-media-relay: updated")
	}
	dst = appendScalar(dst, "codex.optimize-multi-agent-v2: %t -> %t", old.OptimizeMultiAgentV2, next.OptimizeMultiAgentV2)
	dst = appendScalar(dst, "codex.passthrough-prompt-cache-key: %t -> %t", old.PassthroughPromptCacheKey, next.PassthroughPromptCacheKey)
	dst = appendScalar(dst, "codex.response-steering: %t -> %t", old.ResponseSteering, next.ResponseSteering)
	dst = appendScalar(dst, "codex.stream-bootstrap-timeout: %q -> %q", old.StreamBootstrapTimeout, next.StreamBootstrapTimeout)
	dst = appendScalar(dst, "codex.stream-bootstrap-buffering: %t -> %t", old.StreamBootstrapBuffering, next.StreamBootstrapBuffering)
	dst = appendScalar(dst, "codex.estimate-claude-input-tokens: %t -> %t", old.EstimateClaudeInputTokens, next.EstimateClaudeInputTokens)
	if !reflect.DeepEqual(old.QuotaAutoDisable, next.QuotaAutoDisable) {
		dst = append(dst, "codex.quota-auto-disable: updated")
	}
	dst = appendScalar(dst, "codex.observe-quota: %t -> %t", old.ObserveQuota, next.ObserveQuota)
	dst = appendScalar(dst, "codex.orphan-delegation-compatibility: %t -> %t",
		old.OrphanDelegationCompatibility, next.OrphanDelegationCompatibility)
	dst = appendScalar(dst, "codex.spoof-session-identity: %t -> %t", old.SpoofSessionIdentity, next.SpoofSessionIdentity)
	dst = appendScalar(dst, "codex.turn-state-policy: %s -> %s", old.ResolvedTurnStatePolicy(), next.ResolvedTurnStatePolicy())
	dst = appendScalar(dst, "codex.enforce-software-identity: %t -> %t",
		old.ResolvedEnforceSoftwareIdentity(), next.ResolvedEnforceSoftwareIdentity())
	return dst
}

func appendChatGPTWebChanges(dst []string, oldCfg, newCfg *config.Config) []string {
	old, next := &oldCfg.ChatGPTWeb, &newCfg.ChatGPTWeb
	dst = appendScalar(dst, "chatgpt-web.tls-trust-anchors-enabled: %t -> %t", old.TrustAnchorsEnabled(), next.TrustAnchorsEnabled())
	dst = appendScalar(dst, "chatgpt-web.estimate-token-usage: %t -> %t",
		old.TokenUsageEstimationEnabled(), next.TokenUsageEstimationEnabled())
	if !reflect.DeepEqual(old.Sentinel.GoVMCompatibility.Resolved(), next.Sentinel.GoVMCompatibility.Resolved()) {
		dst = append(dst, "chatgpt-web.sentinel.go-vm-compatibility: updated (property values omitted)")
	}
	if old.Sentinel.Resolved().Mode != next.Sentinel.Resolved().Mode || !reflect.DeepEqual(old.Sentinel.Remote, next.Sentinel.Remote) {
		dst = append(dst, "chatgpt-web.sentinel.remote: updated (addresses and keys omitted)")
	}
	if !reflect.DeepEqual(oldCfg.SentinelSolver, newCfg.SentinelSolver) {
		dst = append(dst, "sentinel-solver: updated (keys and property values omitted)")
	}
	dst = appendWebUsageChanges(dst, old, next)
	return appendLoginProxyChanges(dst, old.LoginProxy.Resolved(), next.LoginProxy.Resolved())
}

func appendWebUsageChanges(dst []string, old, next *config.ChatGPTWebConfig) []string {
	oldCache := old.UsageCache.Resolved()
	newCache := next.UsageCache.Resolved()
	dst = appendScalar(dst, "chatgpt-web.usage-cache.enabled: %t -> %t", oldCache.Enabled, newCache.Enabled)
	dst = appendScalar(dst, "chatgpt-web.usage-cache.disk-threshold-mb: %d -> %d", oldCache.DiskThresholdMB, newCache.DiskThresholdMB)
	dst = appendScalar(dst, "chatgpt-web.usage-cache.max-disk-size-mb: %d -> %d", oldCache.MaxDiskSizeMB, newCache.MaxDiskSizeMB)
	dst = appendScalar(dst, "chatgpt-web.usage-cache.path: %q -> %q", oldCache.Path, newCache.Path)
	dst = appendScalar(dst, "chatgpt-web.image-usage.auto-output-quality: %s -> %s",
		old.ImageUsage.ResolvedAutoOutputQuality(), next.ImageUsage.ResolvedAutoOutputQuality())
	dst = appendScalar(dst, "chatgpt-web.image-usage.estimation-profile: %s -> %s",
		old.ImageUsage.ResolvedEstimationProfile(), next.ImageUsage.ResolvedEstimationProfile())
	if !reflect.DeepEqual(old.ImageUsage.ModelProfiles, next.ImageUsage.ModelProfiles) {
		dst = append(dst, "chatgpt-web.image-usage.model-profiles: updated")
	}
	oldFallback := old.ImageUsage.FallbackUsage.Resolved()
	newFallback := next.ImageUsage.FallbackUsage.Resolved()
	dst = appendScalar(dst, "chatgpt-web.image-usage.fallback-usage.enabled: %t -> %t", oldFallback.Enabled, newFallback.Enabled)
	dst = appendScalar(dst, "chatgpt-web.image-usage.fallback-usage.input-text-tokens: %d -> %d",
		oldFallback.InputTextTokens, newFallback.InputTextTokens)
	dst = appendScalar(dst, "chatgpt-web.image-usage.fallback-usage.input-image-tokens: %d -> %d",
		oldFallback.InputImageTokens, newFallback.InputImageTokens)
	dst = appendScalar(dst, "chatgpt-web.image-usage.fallback-usage.output-text-tokens: %d -> %d",
		oldFallback.OutputTextTokens, newFallback.OutputTextTokens)
	dst = appendScalar(dst, "chatgpt-web.image-usage.fallback-usage.output-image-tokens: %d -> %d",
		oldFallback.OutputImageTokens, newFallback.OutputImageTokens)
	return dst
}

func appendLoginProxyChanges(dst []string, old, next config.ResolvedChatGPTWebLoginProxyConfig) []string {
	dst = appendScalar(dst, "chatgpt-web.login-proxy.enabled: %t -> %t", old.Enabled, next.Enabled)
	if (old.URLTemplate != "") != (next.URLTemplate != "") {
		dst = append(dst, fmt.Sprintf("chatgpt-web.login-proxy.url-template-configured: %t -> %t", old.URLTemplate != "", next.URLTemplate != ""))
	} else if old.URLTemplate != next.URLTemplate {
		dst = append(dst, "chatgpt-web.login-proxy.url-template: changed")
	}
	if old.PlaceholderCharset != next.PlaceholderCharset {
		dst = append(dst, "chatgpt-web.login-proxy.placeholder-charset: changed")
	}
	dst = appendScalar(dst, "chatgpt-web.login-proxy.rotate-on-retry: %t -> %t", old.RotateOnRetry, next.RotateOnRetry)
	dst = appendScalar(dst, "chatgpt-web.login-proxy.request-attempts: %d -> %d", old.RequestAttempts, next.RequestAttempts)
	dst = appendScalar(dst, "chatgpt-web.login-proxy.flow-attempts: %d -> %d", old.FlowAttempts, next.FlowAttempts)
	dst = appendScalar(dst, "chatgpt-web.login-proxy.retry-delay-milliseconds: %d -> %d",
		old.RetryDelayMilliseconds, next.RetryDelayMilliseconds)
	dst = appendScalar(dst, "chatgpt-web.login-proxy.acquisition-timeout-seconds: %d -> %d",
		old.AcquisitionTimeoutSeconds, next.AcquisitionTimeoutSeconds)
	return dst
}

func appendImageChanges(dst []string, old, next *config.ImagesConfig) []string {
	oldWeb, newWeb := old.ChatGPTWeb.Resolved(), next.ChatGPTWeb.Resolved()
	dst = appendScalar(dst, "images.chatgpt-web.upstream-model: %s -> %s", oldWeb.UpstreamModel, newWeb.UpstreamModel)
	dst = appendScalar(dst, "images.chatgpt-web.reasoning-mode: %s -> %s", oldWeb.ReasoningMode, newWeb.ReasoningMode)
	oldModels, newModels := old.ResolvedImageModels(), next.ResolvedImageModels()
	if strings.Join(oldModels, "\x00") != strings.Join(newModels, "\x00") {
		dst = append(dst, fmt.Sprintf("images.image-models: %v -> %v", oldModels, newModels))
	}
	oldWebModels, newWebModels := old.ResolvedChatGPTWebImageModels(), next.ResolvedChatGPTWebImageModels()
	if strings.Join(oldWebModels, "\x00") != strings.Join(newWebModels, "\x00") {
		dst = append(dst, fmt.Sprintf("images.chatgpt-web.image-models: %v -> %v", oldWebModels, newWebModels))
	}
	dst = appendScalar(dst, "images.chatgpt-web.ignore-unsupported-params: %t -> %t",
		old.ChatGPTWeb.IgnoreUnsupportedParams, next.ChatGPTWeb.IgnoreUnsupportedParams)
	if !reflect.DeepEqual(old.ChatGPTWeb.ModelOutputFormats, next.ChatGPTWeb.ModelOutputFormats) {
		dst = append(dst, "images.chatgpt-web.model-output-formats: updated")
	}
	dst = appendScalar(dst, "images.chatgpt-web.n-aggregation-max-retries: %d -> %d",
		oldWeb.NAggregationMaxRetries, newWeb.NAggregationMaxRetries)
	dst = appendScalar(dst, "images.chatgpt-web.n-aggregation-return-partial: %t -> %t",
		oldWeb.NAggregationReturnPartial, newWeb.NAggregationReturnPartial)
	dst = appendScalar(dst, "images.chatgpt-web.n-aggregation-concurrency: %d -> %d",
		oldWeb.NAggregationConcurrency, newWeb.NAggregationConcurrency)
	dst = appendScalar(dst, "images.chatgpt-web.normalize-mismatched-image-mime: %t -> %t",
		oldWeb.NormalizeMismatchedImageMIME, newWeb.NormalizeMismatchedImageMIME)
	dst = appendScalar(dst, "images.chatgpt-web.normalize-remote-image-mime: %t -> %t",
		oldWeb.NormalizeRemoteImageMIME, newWeb.NormalizeRemoteImageMIME)
	dst = appendScalar(dst, "images.chatgpt-web.gif-aspect-ratio-max-error-percent: %g -> %g",
		oldWeb.GIFAspectRatioMaxErrorPercent, newWeb.GIFAspectRatioMaxErrorPercent)
	dst = appendScalar(dst, "images.chatgpt-web.gif-allow-aspect-ratio-mismatch: %t -> %t",
		oldWeb.GIFAllowAspectRatioMismatch, newWeb.GIFAllowAspectRatioMismatch)
	dst = appendScalar(dst, "images.chatgpt-web.sanitize-error-responses: %t -> %t",
		oldWeb.SanitizeErrorResponses, newWeb.SanitizeErrorResponses)
	dst = appendScalar(dst, "images.chatgpt-web.auto-cleanup-library-on-full: %t -> %t",
		oldWeb.AutoCleanupLibraryOnFull, newWeb.AutoCleanupLibraryOnFull)
	dst = appendScalar(dst, "images.chatgpt-web.poll-stall-breaker-enabled: %t -> %t",
		oldWeb.PollStallBreakerEnabled, newWeb.PollStallBreakerEnabled)
	dst = appendScalar(dst, "images.codex-request-timeout-seconds: %d -> %d",
		old.CodexRequestTimeoutSeconds, next.CodexRequestTimeoutSeconds)
	dst = appendScalar(dst, "images.chatgpt-web.bootstrap-timeout-seconds: %d -> %d",
		old.ChatGPTWeb.BootstrapTimeoutSeconds, next.ChatGPTWeb.BootstrapTimeoutSeconds)
	dst = appendScalar(dst, "images.chatgpt-web.bootstrap-retries: %d -> %d",
		old.ChatGPTWeb.BootstrapRetries, next.ChatGPTWeb.BootstrapRetries)
	dst = appendScalar(dst, "images.chatgpt-web.request-timeout-seconds: %d -> %d",
		old.ChatGPTWeb.RequestTimeoutSeconds, next.ChatGPTWeb.RequestTimeoutSeconds)
	dst = appendScalar(dst, "images.chatgpt-web.poll-stall-seconds: %d -> %d", oldWeb.PollStallSeconds, newWeb.PollStallSeconds)
	return dst
}
