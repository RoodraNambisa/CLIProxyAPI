package openai

import (
	"encoding/json"
	"fmt"
	"mime"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/constant"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"github.com/tidwall/gjson"
)

const (
	defaultImagesCodexModel = "gpt-5.4"
	maxImageUploadBytes     = 50 << 20
	maxImageMultipartBytes  = 220 << 20
	imageSSEFrameOverhead   = 8 << 20
	maxImageSSEPendingBytes = (((sdkconfig.DefaultChatGPTWebMaxImageResponseMegabytes << 20) + 2) / 3 * 4) + imageSSEFrameOverhead
	maxImageRequestCount    = 10
	nativeImagesHandlerType = "openai-image"
	nativeImagesGenerations = "images/generations"
	nativeImagesEdits       = "images/edits"
)

type imageOperation struct {
	action         string
	partialEvent   string
	completedEvent string
}

var (
	imageRequestSpoolSlots   = make(chan struct{}, max(1, int(executorhelps.ChatGPTWebImageMemorySnapshot().QueueLimit)))
	imageGenerationOperation = imageOperation{
		action:         "generate",
		partialEvent:   "image_generation.partial_image",
		completedEvent: "image_generation.completed",
	}
	imageEditOperation = imageOperation{
		action:         "edit",
		partialEvent:   "image_edit.partial_image",
		completedEvent: "image_edit.completed",
	}
)

// OpenAIImagesAPIHandler adapts OpenAI Images requests to Codex Responses image tools.
type OpenAIImagesAPIHandler struct {
	*handlers.BaseAPIHandler
}

// NewOpenAIImagesAPIHandler creates a new OpenAI Images compatibility handler.
func NewOpenAIImagesAPIHandler(apiHandlers *handlers.BaseAPIHandler) *OpenAIImagesAPIHandler {
	return &OpenAIImagesAPIHandler{
		BaseAPIHandler: apiHandlers,
	}
}

// HandlerType returns the upstream schema used for the Codex-backed request.
func (h *OpenAIImagesAPIHandler) HandlerType() string {
	return constant.OpenaiResponse
}

func imageResponsesProviders(req openAIImageRequest, ignoreUnsupportedParams bool, imageConfig coreexecutor.ChatGPTWebImageConfigSnapshot) []string {
	compatibilityErr := chatGPTWebImageRequestCompatibilityError(req, ignoreUnsupportedParams, imageConfig)
	if compatibilityErr != nil && !compatibilityErr.providerFiltered {
		return []string{constant.Codex}
	}
	return []string{constant.Codex, constant.ChatGPTWeb}
}

// Models returns the image model exposed by this compatibility layer.
func (h *OpenAIImagesAPIHandler) Models() []map[string]any {
	models := h.configuredImageModels()
	result := make([]map[string]any, 0, len(models))
	for _, model := range models {
		result = append(result, map[string]any{"id": model, "object": "model", "created": 0, "owned_by": "openai"})
	}
	return result
}

// Generations handles POST /v1/images/generations.
func (h *OpenAIImagesAPIHandler) Generations(c *gin.Context) {
	finishBudget := h.BeginImageRequestBudget(c)
	defer finishBudget()
	h.BeginChatGPTWebImageErrorSanitization(c, false)
	finishTrace := beginImageRequestTrace(c)
	defer finishTrace()
	if !h.admitImageRequest(c) {
		return
	}
	defer releaseImageRequestMemory(c)
	finishParse := beginImageRequestPhase(c, coreexecutor.ImagePhaseInputParse)
	defer finishParse()
	rawJSON, err := readOpenAIImageJSONRequestBody(c)
	if err != nil {
		h.writeImagesRequestError(c, fmt.Errorf("invalid request: %w", err))
		return
	}
	req, err := parseImageGenerationRequestBytes(rawJSON)
	if err != nil {
		h.writeImagesRequestError(c, err)
		return
	}
	if err = validateImageRequestCount(&req); err != nil {
		h.writeImagesRequestError(c, err)
		return
	}
	finishParse()
	if h.handleXAIGenerationIfRequested(c, rawJSON) {
		return
	}
	if h.imagesNativeEnabled(imageGenerationOperation) {
		h.handleNativeImagesRequest(c, rawJSON, req, imageGenerationOperation)
		return
	}

	if err := h.validateImageRequest(&req, imageGenerationOperation); err != nil {
		h.writeImagesRequestError(c, err)
		return
	}
	h.handleImagesRequest(c, req, imageGenerationOperation)
}

// Edits handles POST /v1/images/edits.
func (h *OpenAIImagesAPIHandler) Edits(c *gin.Context) {
	finishBudget := h.BeginImageRequestBudget(c)
	defer finishBudget()
	h.BeginChatGPTWebImageErrorSanitization(c, false)
	finishTrace := beginImageRequestTrace(c)
	defer finishTrace()
	if !h.admitImageRequest(c) {
		return
	}
	defer releaseImageRequestMemory(c)
	contentType, _, _ := mime.ParseMediaType(c.GetHeader("Content-Type"))
	if strings.EqualFold(contentType, "multipart/form-data") {
		if h.handleXAIEditIfRequested(c, nil) {
			return
		}
		finishParse := beginImageRequestPhase(c, coreexecutor.ImagePhaseInputParse)
		defer finishParse()
		if h.imagesNativeEnabled(imageEditOperation) {
			req, rawJSON, err := h.parseNativeImageEditRequest(c)
			if err != nil {
				h.writeImagesRequestError(c, err)
				return
			}
			if err = validateImageRequestCount(&req); err != nil {
				h.writeImagesRequestError(c, err)
				return
			}
			finishParse()
			h.handleNativeImagesRequest(c, rawJSON, req, imageEditOperation)
			return
		}
		req, err := parseImageEditRequest(c)
		if err != nil {
			h.writeImagesRequestError(c, err)
			return
		}
		if err := h.validateImageRequest(&req, imageEditOperation); err != nil {
			h.writeImagesRequestError(c, err)
			return
		}
		finishParse()
		h.handleImagesRequest(c, req, imageEditOperation)
		return
	}

	finishParse := beginImageRequestPhase(c, coreexecutor.ImagePhaseInputParse)
	defer finishParse()
	rawJSON, err := readOpenAIImageJSONRequestBody(c)
	if err != nil {
		h.writeImagesRequestError(c, fmt.Errorf("invalid request: %w", err))
		return
	}
	if err = validateImageRequestCountJSON(rawJSON); err != nil {
		h.writeImagesRequestError(c, err)
		return
	}
	if isXAIImagesModel(strings.TrimSpace(gjson.GetBytes(rawJSON, "model").String())) {
		finishParse()
		h.handleXAIEditIfRequested(c, rawJSON)
		return
	}
	req, err := parseJSONImageEditRequest(rawJSON, h.imagesNativeEnabled(imageEditOperation))
	if err != nil {
		h.writeImagesRequestError(c, err)
		return
	}
	if h.imagesNativeEnabled(imageEditOperation) {
		finishParse()
		h.handleNativeImagesRequest(c, rawJSON, req, imageEditOperation)
		return
	}
	if err := h.validateImageRequest(&req, imageEditOperation); err != nil {
		h.writeImagesRequestError(c, err)
		return
	}
	finishParse()
	h.handleImagesRequest(c, req, imageEditOperation)
}

func (h *OpenAIImagesAPIHandler) handleImagesRequest(c *gin.Context, req openAIImageRequest, op imageOperation) {
	h.PinChatGPTWebImageErrorSanitization(c, true)
	ignoreUnsupportedImageParams := h.chatGPTWebIgnoreUnsupportedImageParams()
	imageConfig := h.chatGPTWebImageConfigSnapshot()
	if imageConfig.NormalizeMismatchedImageMIME && nativeImageRequest(c) == nil {
		if err := normalizeChatGPTWebImageRequestMIME(&req); err != nil {
			h.writeImagesRequestError(c, err)
			return
		}
	}
	compatibilityErr := chatGPTWebImageRequestCompatibilityError(req, ignoreUnsupportedImageParams, imageConfig)
	if compatibilityErr != nil && chatGPTWebAllowedWithoutCodex(c) {
		statusCode := h.imagesUnsupportedStatusCode()
		if compatibilityErr.providerFiltered {
			statusCode = http.StatusBadRequest
		}
		h.writeImagesError(c, statusCode, chatGPTWebUnsupportedParameterError(compatibilityErr))
		return
	}
	codexModel := h.imagesCodexModel()
	if nativeImageRequest(c) != nil {
		codexModel = ""
	}
	imageModel := strings.TrimSpace(req.Model)
	if imageModel == "" {
		imageModel = h.imagesImageModel()
	}
	req.Model = imageModel
	payload, err := buildCodexImageResponsesPayload(req, op, codexModel, imageModel, h.imagesOverrideInputFidelityEnabled())
	if err != nil {
		h.writeImagesError(c, http.StatusBadRequest, err)
		return
	}
	rawJSON, err := json.Marshal(payload)
	if err != nil {
		h.writeImagesError(c, http.StatusInternalServerError, err)
		return
	}
	count := imageRequestCount(req)
	responseFormat := strings.ToLower(strings.TrimSpace(req.ResponseFormat))
	providers := h.configuredImageProviders(req, op, ignoreUnsupportedImageParams, imageConfig)
	if count > 1 && !h.imagesNAggregationEnabled() && nativeImageRequest(c) == nil {
		// The legacy switch controls Codex Responses aggregation. Web admission
		// is independently bounded by max-n in the frozen compatibility policy.
		if !imageProvidersContain(providers, constant.ChatGPTWeb) || !handlers.ExecutionProviderAllowedForGin(c, constant.ChatGPTWeb) || h.AuthManager == nil || !h.AuthManager.HasProviderCredentials(constant.ChatGPTWeb) {
			h.writeImagesRequestError(c, unsupportedImageErrorf("n > 1 is not supported"))
			return
		}
		if incompatibility := chatGPTWebImageRequestCompatibilityError(req, ignoreUnsupportedImageParams, imageConfig); incompatibility != nil {
			h.writeImagesError(c, http.StatusBadRequest, chatGPTWebUnsupportedParameterError(incompatibility))
			return
		}
		providers = []string{constant.ChatGPTWeb}
	}
	h.PinChatGPTWebImageErrorSanitization(c, imageProvidersContain(providers, constant.ChatGPTWeb))

	if h.AuthManager != nil {
		admissionCtx, admissionCancel := h.GetContextWithCancel(h, c, c.Request.Context())
		defer admissionCancel(nil)
		admissionCtx, releaseAdmission, errAdmission := h.AuthManager.BeginClientRequest(admissionCtx, rawJSON)
		if errAdmission != nil {
			h.WriteErrorResponse(c, handlers.ExecutionErrorMessage(errAdmission))
			return
		}
		defer releaseAdmission()
		c.Request = c.Request.WithContext(coreauth.InheritClientRequest(c.Request.Context(), admissionCtx))
	}
	if concurrency := h.webImageAggregationConcurrency(c, providers, count, imageConfig); concurrency > 0 {
		batch := webImageBatch{
			h: h, c: c, req: req, raw: rawJSON, imageModel: imageModel, codexModel: codexModel,
			ignoreUnsupported: ignoreUnsupportedImageParams, snapshot: imageConfig, concurrency: concurrency,
		}
		batch.run(count, op, responseFormat)
		return
	}
	if req.Stream {
		h.handleStreamingImagesResponse(c, rawJSON, imageModel, codexModel, op, count, responseFormat, providers, ignoreUnsupportedImageParams, imageConfig)
		return
	}
	h.handleNonStreamingImagesResponse(c, rawJSON, imageModel, codexModel, req, count, responseFormat, providers, ignoreUnsupportedImageParams, imageConfig)
}

func imageProvidersContain(providers []string, provider string) bool {
	for _, candidate := range providers {
		if strings.EqualFold(strings.TrimSpace(candidate), strings.TrimSpace(provider)) {
			return true
		}
	}
	return false
}
