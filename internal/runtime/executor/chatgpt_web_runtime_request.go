package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
)

func (e *ChatGPTWebExecutor) prepareRuntimeRequest(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, stream bool) (prepared *chatGPTWebPreparedRequest, err error) {
	defer func() {
		if err != nil || prepared == nil || prepared.request.Image == nil {
			return
		}
		policy := config.ChatGPTWebImageConfig{
			UpstreamModel: prepared.imageConfigSnapshot.UpstreamModel,
			ReasoningMode: prepared.imageConfigSnapshot.ReasoningMode,
		}
		if invalid := policy.ValidateReasoningMode(); invalid != nil {
			err = statusErr{code: http.StatusBadRequest, msg: invalid.Error(), skipAuthResult: true}
			prepared.discardUsageProjection()
			prepared = nil
			return
		}
		prepared.imageUpstreamModel = policy.ResolvedUpstreamModel()
		if policy.ResolvedReasoningMode() == config.ChatGPTWebImageReasoningInstant {
			prepared.imageUpstreamModel = ""
			if auth != nil {
				prepared.imageUpstreamModel = registry.GetGlobalRegistry().ChatGPTWebInstantModelForClient(auth.ID)
			}
			if prepared.imageUpstreamModel == "" {
				prepared.imageUpstreamModel = config.DefaultChatGPTWebImageInstantModel
			}
		} else if mode := policy.ResolvedReasoningMode(); mode != config.ChatGPTWebImageReasoningAuto {
			if auth != nil {
				prepared.imageUpstreamModel, prepared.imageThinkingEffort = registry.GetGlobalRegistry().ChatGPTWebImageThinkingModel(auth.ID, policy.ResolvedUpstreamModel(), mode)
			}
			if prepared.imageThinkingEffort == "" {
				err = statusErr{code: http.StatusBadRequest, msg: fmt.Sprintf(`{"error":{"type":"invalid_request_error","code":"chatgpt_web_image_reasoning_unsupported","message":"The selected credential's cached model catalog does not support Web image reasoning mode %s for the configured carrier."}}`, mode), skipAuthResult: true, retryOtherAuth: true, localPolicy: "chatgpt_web_image_reasoning_unsupported"}
				prepared.discardUsageProjection()
				prepared = nil
			}
		}
	}()
	if opaque, ok := cliproxyexecutor.ProviderPreparedRequest(opts, e.Identifier()); ok {
		if template, okTemplate := opaque.(*chatGPTWebPreparedRequest); okTemplate {
			effectiveModel := strings.TrimSpace(thinking.ParseSuffix(req.Model).ModelName)
			if template.baseModel == effectiveModel {
				return e.instantiateRuntimeRequest(template, opts)
			}
		}
	}
	template, err := e.prepareRuntimeRequestTemplate(ctx, req, opts, stream)
	if err != nil {
		return nil, err
	}
	return e.instantiateRuntimeRequest(template, opts)
}

func (e *ChatGPTWebExecutor) prepareRuntimeRequestTemplate(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, stream bool) (*chatGPTWebPreparedRequest, error) {
	baseModel := strings.TrimSpace(thinking.ParseSuffix(req.Model).ModelName)
	routeModel := strings.TrimSpace(helps.PayloadRequestedModel(opts, req.Model))
	if routeModel == "" {
		routeModel = baseModel
	}
	originalSource := req.Payload
	if len(opts.OriginalRequest) > 0 {
		originalSource = opts.OriginalRequest
	}
	rawRequestBytes := max(len(req.Payload), len(originalSource))
	if rawRequestBytes > helps.ChatGPTWebMaxRequestBytes {
		return nil, statusErr{
			code:           http.StatusRequestEntityTooLarge,
			msg:            fmt.Sprintf("chatgpt web request exceeds %d bytes", helps.ChatGPTWebMaxRequestBytes),
			skipAuthResult: true,
		}
	}
	if rawRequestBytes > helps.ChatGPTWebMaxTextRequestBytes &&
		!chatGPTWebRawRequestHasImageInputs(req.Payload, opts.SourceFormat) &&
		!chatGPTWebRawRequestHasImageInputs(originalSource, opts.SourceFormat) {
		return nil, statusErr{
			code:           http.StatusRequestEntityTooLarge,
			msg:            fmt.Sprintf("chatgpt web text request exceeds %d bytes", helps.ChatGPTWebMaxTextRequestBytes),
			skipAuthResult: true,
		}
	}
	responseFormat := cliproxyexecutor.ResponseFormatOrSource(opts)
	canonicalBody, err := sdktranslator.TranslateRequestChecked(opts.SourceFormat, sdktranslator.FormatCodex, baseModel, req.Payload, stream)
	if err != nil {
		return nil, err
	}
	canonicalBody, err = thinking.ApplyThinking(canonicalBody, req.Model, opts.SourceFormat.String(), e.Identifier(), e.Identifier())
	if err != nil {
		return nil, err
	}
	cfg := e.configSnapshot()
	sentinelPolicy := chatGPTWebSentinelPolicy(cfg)
	bootstrapPolicy, bootstrapPinned := cliproxyexecutor.ImageBootstrapPolicyFromContext(ctx)
	if !bootstrapPinned && cfg != nil {
		bootstrapPolicy = cliproxyexecutor.ImageBootstrapPolicy{Timeout: time.Duration(cfg.Images.ChatGPTWeb.BootstrapTimeoutSeconds) * time.Second, Retries: cfg.Images.ChatGPTWeb.BootstrapRetries}
	}
	var previous *chatGPTWebPreparedRequest
	if opaque, ok := cliproxyexecutor.ProviderPreparedRequest(opts, e.Identifier()); ok {
		previous, _ = opaque.(*chatGPTWebPreparedRequest)
		if previous != nil {
			sentinelPolicy = previous.sentinelPolicy
			bootstrapPolicy = previous.bootstrapPolicy
		}
	}
	imageConfigSnapshot := resolveWebImageSnapshot(cfg, opts, previous)
	canonicalBody = helps.ApplyPayloadConfigWithRequest(cfg, baseModel, sdktranslator.FormatCodex.String(), opts.SourceFormat.String(), "",
		canonicalBody, originalSource, routeModel, helps.PayloadRequestPath(opts), opts.Headers)
	forcedTool := ""
	if chatGPTWebSearchAlias(routeModel) || chatGPTWebOriginalRequestUsesSearch(opts.OriginalRequest) {
		forcedTool = "search"
	}
	ignoreUnsupportedImageParams := cfg != nil && cfg.Images.ChatGPTWeb.IgnoreUnsupportedParams
	if pinned, ok := opts.Metadata[cliproxyexecutor.ChatGPTWebIgnoreUnsupportedImageParamsMetadataKey].(bool); ok {
		ignoreUnsupportedImageParams = pinned
	}
	parsed, err := helps.ParseChatGPTWebRequestWithOptions(canonicalBody, helps.ChatGPTWebParseOptions{
		ForcedTool:                   forcedTool,
		IgnoreUnsupportedImageParams: ignoreUnsupportedImageParams,
	})
	if err != nil {
		return nil, statusErr{
			code:           http.StatusBadRequest,
			msg:            err.Error(),
			skipAuthResult: true,
			retryOtherAuth: helps.IsChatGPTWebProviderUnsupported(err),
		}
	}
	if imageConfigSnapshot.NormalizeMismatchedImageMIME {
		if err = normalizeChatGPTWebRequestImageMIME(&parsed); err != nil {
			return nil, statusErr{code: http.StatusBadRequest, msg: err.Error(), skipAuthResult: true}
		}
	}
	if parsed.Model == "" {
		parsed.Model = baseModel
	}
	if rawRequestBytes > helps.ChatGPTWebMaxTextRequestBytes && !chatGPTWebRequestHasImageInputs(parsed) {
		return nil, statusErr{
			code:           http.StatusRequestEntityTooLarge,
			msg:            fmt.Sprintf("chatgpt web text request exceeds %d bytes", helps.ChatGPTWebMaxTextRequestBytes),
			skipAuthResult: true,
		}
	}
	if parsed.WebSearch && parsed.Image != nil {
		return nil, statusErr{
			code:           http.StatusBadRequest,
			msg:            "chatgpt web cannot combine web search and image generation in one request",
			skipAuthResult: true,
			retryOtherAuth: true,
		}
	}
	prepared := &chatGPTWebPreparedRequest{
		sentinelPolicy:      sentinelPolicy,
		bootstrapPolicy:     bootstrapPolicy,
		baseModel:           baseModel,
		routeModel:          routeModel,
		responseFormat:      responseFormat,
		request:             parsed,
		maxImageResults:     chatGPTWebMaxImageResults(opts.Metadata),
		imageConfigSnapshot: imageConfigSnapshot,
	}
	if err = prepared.validateImageOptions(ignoreUnsupportedImageParams); err != nil {
		return nil, err
	}
	prepared.configureUsageProjection(cfg)
	prepared.originalPayload = helps.SlimRequestBodyForTranslation(originalSource)
	prepared.canonicalBody = helps.SlimRequestBodyForTranslation(canonicalBody)
	return prepared, nil
}

// Explicit request policy takes precedence over a prepared retry. Resolve
// runtime defaults only when neither source already owns a snapshot.
func resolveWebImageSnapshot(cfg *config.Config, opts cliproxyexecutor.Options, previous *chatGPTWebPreparedRequest) cliproxyexecutor.ChatGPTWebImageConfigSnapshot {
	if pinned, ok := opts.Metadata[cliproxyexecutor.ChatGPTWebImageConfigSnapshotMetadataKey].(cliproxyexecutor.ChatGPTWebImageConfigSnapshot); ok {
		return pinned.Clone()
	}
	if previous != nil {
		return previous.imageConfigSnapshot.Clone()
	}
	var images config.ImagesConfig
	var usage config.ChatGPTWebImageUsageConfig
	if cfg != nil {
		images = cfg.Images
		usage = cfg.ChatGPTWeb.ImageUsage
	}
	return cliproxyexecutor.NewChatGPTWebImageConfigSnapshot(images, usage.ResolvedEstimationProfile(), usage.ResolvedModelProfiles(), usage.ResolvedAutoOutputQuality())
}

func (prepared *chatGPTWebPreparedRequest) validateImageOptions(ignoreUnsupportedImageParams bool) error {
	parsed := &prepared.request
	imageConfigSnapshot := prepared.imageConfigSnapshot
	if parsed.Image != nil && imageConfigSnapshot.AdaptSizeToAspectRatio {
		match, disposition := helps.ResolveChatGPTWebImageSize(parsed.Image.Size, imageConfigSnapshot.MaxResizeEdgePixels)
		switch disposition {
		case helps.ChatGPTWebImageSizeMatched:
			prepared.imageSizeMatch = &match
			parsed.Image.Size = ""
		case helps.ChatGPTWebImageSizeUnspecified:
			parsed.Image.Size = ""
		case helps.ChatGPTWebImageSizeIgnored, helps.ChatGPTWebImageSizeInvalid:
			if imageConfigSnapshot.StrictSize {
				return statusErr{
					code:           http.StatusBadRequest,
					msg:            string(helps.ChatGPTWebStrictImageSizeErrorPayload(parsed.Image.Size, imageConfigSnapshot.MaxResizeEdgePixels)),
					skipAuthResult: true,
				}
			}
			if disposition == helps.ChatGPTWebImageSizeIgnored {
				parsed.Image.Size = ""
			}
		}
	}
	if parsed.Image != nil {
		requestedCount := parsed.Image.N
		if maxResults := prepared.maxImageResults; maxResults > requestedCount {
			requestedCount = maxResults
		}
		maxN := imageConfigSnapshot.MaxN
		if maxN <= 0 {
			maxN = config.DefaultChatGPTWebMaxN
		}
		if requestedCount > maxN {
			return statusErr{
				code:           http.StatusBadRequest,
				msg:            string(helps.ChatGPTWebImageNErrorPayload(requestedCount, maxN)),
				skipAuthResult: true,
			}
		}
	}
	if ignoreUnsupportedImageParams {
		ignoreUnsupportedChatGPTWebImageParams(parsed.Image)
	}
	toolModel := ""
	if parsed.Image != nil {
		if parsed.Image.ExplicitModel {
			toolModel = parsed.Image.Model
		}
		if errFormat := helps.ValidateChatGPTWebImageOutputFormat(imageConfigSnapshot, prepared.routeModel, prepared.baseModel, toolModel, parsed.Image.OutputFormat); errFormat != nil {
			return errFormat
		}
	}
	if err := validateChatGPTWebImageRequest(parsed.Image, imageConfigSnapshot.RemoteImageURLEnabled); err != nil {
		return err
	}
	if !chatGPTWebImageRequestHasRemoteReference(parsed.Image) {
		if err := prepareChatGPTWebImageMask(parsed.Image); err != nil {
			return err
		}
	}
	if parsed.Image == nil {
		return validateChatGPTWebMessageImageInputs(parsed.Messages, imageConfigSnapshot.RemoteImageURLEnabled)
	}
	alias := helps.ResolveChatGPTWebImageAlias(imageConfigSnapshot, prepared.routeModel, prepared.baseModel, toolModel)
	policy := config.ChatGPTWebImageUsageConfig{EstimationProfile: imageConfigSnapshot.UsageEstimationProfile, ModelProfiles: imageConfigSnapshot.UsageModelProfiles}
	prepared.imageUsageProfile = policy.ProfileForModel(alias)
	return nil
}

func (prepared *chatGPTWebPreparedRequest) configureUsageProjection(cfg *config.Config) {
	imageConfigSnapshot := prepared.imageConfigSnapshot
	prepared.imageFallbackUsage = config.ChatGPTWebImageFallbackUsageConfig{}.Resolved()
	if cfg != nil {
		prepared.imageFallbackUsage = cfg.ChatGPTWeb.ImageUsage.FallbackUsage.Resolved()
	}
	if cfg == nil || cfg.ChatGPTWeb.TokenUsageEstimationEnabled() {
		prepared.usageProjectionOn = true
		resolvedCache := config.ResolvedChatGPTWebUsageCacheConfig{
			DiskThresholdMB:          config.DefaultChatGPTWebUsageCacheThresholdMB,
			MaxDiskSizeMB:            config.DefaultChatGPTWebUsageCacheMaxDiskSizeMB,
			ResourceGuardEnabled:     true,
			MinAvailableDiskMB:       config.DefaultChatGPTWebUsageCacheMinAvailableMB,
			MaxFilesystemUsedPercent: config.DefaultChatGPTWebUsageCacheMaxUsedPercent,
		}
		autoOutputQuality := config.DefaultChatGPTWebAutoOutputQuality
		if cfg != nil {
			resolvedCache = cfg.ChatGPTWeb.UsageCache.Resolved()
			autoOutputQuality = cfg.ChatGPTWeb.ImageUsage.ResolvedAutoOutputQuality()
		}
		if imageConfigSnapshot.UsageAutoOutputQuality != "" {
			autoOutputQuality = imageConfigSnapshot.UsageAutoOutputQuality
		}
		prepared.usageProjectionOpts = helps.ChatGPTWebUsageCacheOptions{
			Enabled:                  resolvedCache.Enabled,
			DiskThresholdBytes:       chatGPTWebUsageCacheMegabytesToBytes(resolvedCache.DiskThresholdMB),
			MaxDiskBytes:             chatGPTWebUsageCacheMegabytesToBytes(resolvedCache.MaxDiskSizeMB),
			ResourceGuardEnabled:     resolvedCache.ResourceGuardEnabled,
			MinAvailableDiskBytes:    chatGPTWebUsageCacheMegabytesToBytes(resolvedCache.MinAvailableDiskMB),
			MaxFilesystemUsedPercent: resolvedCache.MaxFilesystemUsedPercent,
			Path:                     resolvedCache.Path,
			OrphanRetention:          time.Duration(resolvedCache.OrphanRetentionMinutes) * time.Minute,
			AutoOutputQuality:        autoOutputQuality,
		}
	}
}

func normalizeChatGPTWebRequestImageMIME(request *helps.ChatGPTWebRequest) error {
	if request == nil {
		return nil
	}
	for messageIndex := range request.Messages {
		for partIndex := range request.Messages[messageIndex].Parts {
			part := &request.Messages[messageIndex].Parts[partIndex]
			if strings.TrimSpace(part.ImageURL) == "" {
				continue
			}
			normalized, err := helps.NormalizeChatGPTWebImageDataURLMIME(part.ImageURL, chatGPTWebMaxImageBytes)
			if err != nil {
				return fmt.Errorf("decode message image: %w", err)
			}
			part.ImageURL = normalized
		}
	}
	if request.Image == nil {
		return nil
	}
	for index := range request.Image.Images {
		normalized, err := helps.NormalizeChatGPTWebImageDataURLMIME(request.Image.Images[index], chatGPTWebMaxImageBytes)
		if err != nil {
			return fmt.Errorf("decode image input %d: %w", index, err)
		}
		request.Image.Images[index] = normalized
	}
	if strings.TrimSpace(request.Image.MaskURL) != "" {
		normalized, err := helps.NormalizeChatGPTWebImageDataURLMIME(request.Image.MaskURL, chatGPTWebMaxImageBytes)
		if err != nil {
			return fmt.Errorf("decode image mask: %w", err)
		}
		request.Image.MaskURL = normalized
	}
	return nil
}

func (e *ChatGPTWebExecutor) instantiateRuntimeRequest(template *chatGPTWebPreparedRequest, opts cliproxyexecutor.Options) (*chatGPTWebPreparedRequest, error) {
	prepared := cloneChatGPTWebPreparedRequest(template)
	if prepared == nil {
		return nil, statusErr{code: http.StatusInternalServerError, msg: "chatgpt web prepared request is unavailable", skipAuthResult: true}
	}
	// Preflight can be reused for a different attempt and transport.
	prepared.terminalMarker = metadataBool(opts.Metadata, cliproxyexecutor.StreamTerminalMarkerMetadataKey)
	prepared.trustUpstreamSSE = prepared.responseFormat == sdktranslator.FormatOpenAIResponse && metadataBool(opts.Metadata, cliproxyexecutor.TrustUpstreamSSEMetadataKey)
	prepared.bodyRelease = cliproxyexecutor.RequestBodyReleaseControllerFromOptions(opts)
	prepared.executionDiagnostics = opts.ExecutionDiagnostics
	prepared.requestUsageOutcome = opts.UsageOutcome
	prepared.imageMemoryLeases = helps.ChatGPTWebImageMemoryLeaseSetFromMetadata(opts.Metadata)
	prepared.imageMemoryLeasesOwned = false
	prepared.phaseObserver = cliproxyexecutor.RequestPhaseObserverFromMetadata(opts.Metadata)
	prepared.imageResultState, _ = opts.Metadata[cliproxyexecutor.ImageGenerationResultStateMetadataKey].(*cliproxyexecutor.ImageGenerationResultState)
	if prepared.usageProjectionOn {
		projection, err := e.usageCache.NewProjection(prepared.routeModel, prepared.request, prepared.usageProjectionOpts)
		if err != nil {
			return nil, chatGPTWebUsageCacheStatusError(err)
		}
		prepared.usageProjection = projection
	}
	return prepared, nil
}

func cloneChatGPTWebPreparedRequest(template *chatGPTWebPreparedRequest) *chatGPTWebPreparedRequest {
	if template == nil {
		return nil
	}
	prepared := *template
	prepared.originalPayload = append([]byte(nil), template.originalPayload...)
	prepared.canonicalBody = append([]byte(nil), template.canonicalBody...)
	prepared.usageProjection = nil
	prepared.bodyRelease = nil
	prepared.imageResultState = nil
	prepared.executionDiagnostics = nil
	prepared.requestUsageOutcome = nil
	prepared.imageMemoryLeases = nil
	prepared.imageMemoryLeasesOwned = false
	prepared.phaseObserver = nil
	prepared.request.Messages = make([]helps.ChatGPTWebMessage, len(template.request.Messages))
	for index := range template.request.Messages {
		prepared.request.Messages[index] = template.request.Messages[index]
		prepared.request.Messages[index].Parts = append([]helps.ChatGPTWebContentPart(nil), template.request.Messages[index].Parts...)
	}
	if template.request.Image != nil {
		imageRequest := *template.request.Image
		imageRequest.Images = append([]string(nil), template.request.Image.Images...)
		prepared.request.Image = &imageRequest
	}
	if template.imageSizeMatch != nil {
		imageSizeMatch := *template.imageSizeMatch
		prepared.imageSizeMatch = &imageSizeMatch
	}
	return &prepared
}

func chatGPTWebUsageCacheMegabytesToBytes(megabytes int64) int64 {
	if megabytes <= 0 {
		return 0
	}
	if megabytes > config.MaxChatGPTWebUsageCacheMegabytes {
		return 1<<63 - 1
	}
	return megabytes << 20
}

func chatGPTWebUsageCacheStatusError(_ error) error {
	payload, _ := json.Marshal(map[string]any{"error": map[string]any{
		"message": "server resource capacity is temporarily exhausted",
		"type":    "server_error",
		"code":    "resource_exhausted",
	}})
	return statusErr{code: http.StatusServiceUnavailable, msg: string(payload), skipAuthResult: true}
}

func (prepared *chatGPTWebPreparedRequest) releaseRequestBody() {
	if prepared == nil {
		return
	}
	if prepared.usageProjection != nil {
		for _, estimateErr := range prepared.usageProjection.PrecomputeInput() {
			log.WithError(estimateErr).Warn("chatgpt web input usage precomputation was incomplete")
		}
	}
	if prepared.bodyRelease != nil {
		prepared.bodyRelease.ReleaseWithPlaceholder(cliproxyexecutor.RequestBodyReleaseStreamPlaceholder(
			prepared.bodyRelease.OriginalSize(), prepared.bodyRelease.LogOnly(),
		))
	}
	if prepared.imageMemoryLeases != nil {
		prepared.imageMemoryLeases.ReleaseInput()
	}
	prepared.request.Messages = nil
	if prepared.request.Image != nil {
		prepared.request.Image.Prompt = ""
		prepared.request.Image.Images = nil
		prepared.request.Image.MaskURL = ""
	}
}

func (prepared *chatGPTWebPreparedRequest) discardUsageProjection() {
	if prepared == nil || prepared.usageProjection == nil {
		return
	}
	prepared.usageProjection.Discard()
	prepared.usageProjection = nil
}

func (e *ChatGPTWebExecutor) completeChatGPTWebUsage(prepared *chatGPTWebPreparedRequest, outputText string, outputImages []helps.ChatGPTWebUsageImage) map[string]any {
	if prepared == nil {
		return nil
	}
	if prepared.usageProjection == nil {
		if prepared.request.Image == nil {
			return nil
		}
		imageUsage := helps.ChatGPTWebImageUsageMap(0, 0, 0, 0)
		fallback := prepared.imageFallbackUsage
		if fallback.Enabled {
			outputCount := int64(len(outputImages))
			imageUsage = helps.ChatGPTWebImageUsageMap(
				fallback.InputTextTokens,
				fallback.InputImageTokens,
				multiplyChatGPTWebUsageTokens(fallback.OutputTextTokens, outputCount),
				multiplyChatGPTWebUsageTokens(fallback.OutputImageTokens, outputCount),
			)
		}
		usage := chatGPTWebUsageOrZero(nil)
		usage["tool_usage"] = map[string]any{"image_gen": imageUsage}
		return usage
	}
	usage, estimateErrors := prepared.usageProjection.Estimate(outputText, outputImages)
	for _, estimateErr := range estimateErrors {
		log.WithError(estimateErr).Warn("chatgpt web usage estimation was incomplete")
	}
	prepared.usageProjection.Complete()
	prepared.usageProjection = nil
	return usage
}

func multiplyChatGPTWebUsageTokens(tokens, count int64) int64 {
	if tokens <= 0 || count <= 0 {
		return 0
	}
	const maxInt64 = int64(^uint64(0) >> 1)
	if tokens > maxInt64/count {
		return maxInt64
	}
	return tokens * count
}

func (e *ChatGPTWebExecutor) completeChatGPTWebUpstreamImageUsage(prepared *chatGPTWebPreparedRequest, toolUsage map[string]any) map[string]any {
	if len(toolUsage) == 0 {
		return nil
	}
	usage := chatGPTWebUsageOrZero(nil)
	if prepared != nil && prepared.usageProjection != nil {
		var estimateErrors []error
		usage, estimateErrors = prepared.usageProjection.Estimate("", nil)
		for _, estimateErr := range estimateErrors {
			log.WithError(estimateErr).Warn("chatgpt web usage estimation was incomplete")
		}
		prepared.usageProjection.Complete()
		prepared.usageProjection = nil
	}
	usage["tool_usage"] = map[string]any{"image_gen": toolUsage}
	return usage
}

func publishChatGPTWebTerminalUsage(ctx context.Context, reporter *helps.UsageReporter, prepared *chatGPTWebPreparedRequest, completed []byte) {
	if reporter == nil {
		return
	}
	if detail, ok := helps.ParseCodexUsage(completed); ok {
		reporter.Publish(ctx, detail)
	} else {
		reporter.EnsurePublished(ctx)
	}
	if prepared == nil || prepared.request.Image == nil {
		return
	}
	if detail, ok := helps.ParseCodexImageToolUsage(completed); ok {
		reporter.PublishAdditionalModel(ctx, prepared.request.Image.Model, detail)
	}
}

func chatGPTWebRequestHasImageInputs(request helps.ChatGPTWebRequest) bool {
	if request.Image != nil && (len(request.Image.Images) > 0 || strings.TrimSpace(request.Image.MaskURL) != "") {
		return true
	}
	for _, message := range request.Messages {
		for _, part := range message.Parts {
			if strings.TrimSpace(part.ImageURL) != "" {
				return true
			}
		}
	}
	return false
}

func chatGPTWebRawRequestHasImageInputs(payload []byte, format sdktranslator.Format) bool {
	if len(payload) == 0 {
		return false
	}
	root := gjson.ParseBytes(payload)
	if !root.IsObject() {
		return false
	}
	if chatGPTWebJSONValuePresent(root.Get("image")) ||
		chatGPTWebJSONValuePresent(root.Get("images")) ||
		chatGPTWebJSONValuePresent(root.Get("mask")) {
		return true
	}
	switch format {
	case sdktranslator.FormatOpenAI:
		return chatGPTWebJSONArrayAny(root.Get("messages"), func(message gjson.Result) bool {
			return chatGPTWebOpenAIContentHasImage(message.Get("content"))
		})
	case sdktranslator.FormatOpenAIResponse, sdktranslator.FormatCodex, sdktranslator.FormatInteractions:
		return chatGPTWebOpenAIResponseInputHasImage(root.Get("input"))
	case sdktranslator.FormatClaude:
		return chatGPTWebJSONArrayAny(root.Get("messages"), func(message gjson.Result) bool {
			return chatGPTWebClaudeContentHasImage(message.Get("content"))
		})
	case sdktranslator.FormatGemini, sdktranslator.FormatAntigravity:
		return chatGPTWebJSONArrayAny(root.Get("contents"), func(content gjson.Result) bool {
			return chatGPTWebJSONArrayAny(content.Get("parts"), func(part gjson.Result) bool {
				return chatGPTWebJSONValuePresent(part.Get("inline_data")) ||
					chatGPTWebJSONValuePresent(part.Get("inlineData")) ||
					chatGPTWebJSONValuePresent(part.Get("file_data")) ||
					chatGPTWebJSONValuePresent(part.Get("fileData"))
			})
		})
	default:
		return false
	}
}

func chatGPTWebJSONValuePresent(result gjson.Result) bool {
	if !result.Exists() || result.Type == gjson.Null {
		return false
	}
	if result.IsArray() {
		present := false
		result.ForEach(func(_, value gjson.Result) bool {
			present = chatGPTWebJSONValuePresent(value)
			return !present
		})
		return present
	}
	raw := strings.TrimSpace(result.Raw)
	return raw != "" && raw != `""` && raw != "{}"
}

func chatGPTWebJSONArrayAny(result gjson.Result, predicate func(gjson.Result) bool) bool {
	if predicate == nil {
		return false
	}
	if !result.IsArray() {
		return predicate(result)
	}
	matched := false
	result.ForEach(func(_, value gjson.Result) bool {
		matched = predicate(value)
		return !matched
	})
	return matched
}

func chatGPTWebOpenAIResponseInputHasImage(input gjson.Result) bool {
	return chatGPTWebJSONArrayAny(input, func(item gjson.Result) bool {
		switch strings.ToLower(strings.TrimSpace(item.Get("type").String())) {
		case "image", "image_url", "input_image":
			return true
		}
		return chatGPTWebOpenAIContentHasImage(item.Get("content"))
	})
}

func chatGPTWebOpenAIContentHasImage(content gjson.Result) bool {
	return chatGPTWebJSONArrayAny(content, func(part gjson.Result) bool {
		switch strings.ToLower(strings.TrimSpace(part.Get("type").String())) {
		case "image", "image_url", "input_image":
			return true
		}
		return chatGPTWebJSONValuePresent(part.Get("image_url")) ||
			chatGPTWebJSONValuePresent(part.Get("image"))
	})
}

func chatGPTWebClaudeContentHasImage(content gjson.Result) bool {
	return chatGPTWebJSONArrayAny(content, func(part gjson.Result) bool {
		return strings.EqualFold(strings.TrimSpace(part.Get("type").String()), "image") ||
			chatGPTWebJSONValuePresent(part.Get("source.data"))
	})
}

func validateChatGPTWebMessageImageInputs(messages []helps.ChatGPTWebMessage, remoteEnabled ...bool) error {
	var references []string
	for _, message := range messages {
		for _, part := range message.Parts {
			if imageURL := strings.TrimSpace(part.ImageURL); imageURL != "" {
				references = append(references, imageURL)
			}
		}
	}
	if len(references) == 0 {
		return nil
	}
	allowRemote := len(remoteEnabled) > 0 && remoteEnabled[0]
	return validateChatGPTWebImageReferences(references, allowRemote)
}

func chatGPTWebMaxImageResults(metadata map[string]any) int {
	if metadata == nil {
		return 0
	}
	maxResults, _ := metadata[cliproxyexecutor.ImageGenerationMaxResultsMetadataKey].(int)
	if maxResults < 0 {
		return 0
	}
	return maxResults
}
