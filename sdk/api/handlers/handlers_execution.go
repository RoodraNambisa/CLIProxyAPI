package handlers

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/constant"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"golang.org/x/net/context"
)

// handlerRequest contains only the caller's execution inputs. Provider
// selection may normalize the route model before building the SDK request.
type handlerRequest struct {
	protocol       string
	model          string
	executionModel string
	body           []byte
	alt            string
}

type handlerOperation uint8

const (
	handlerExecute handlerOperation = iota
	handlerExecuteExplicit
	handlerCount
	handlerStream
)

// ExecuteWithAuthManager executes a non-streaming request via the core auth manager.
// This path is the only supported execution route.
func (h *BaseAPIHandler) ExecuteWithAuthManager(ctx context.Context, handlerType, modelName string, rawJSON []byte, alt string) ([]byte, http.Header, *interfaces.ErrorMessage) {
	input := handlerRequest{protocol: handlerType, model: modelName, body: rawJSON, alt: alt}
	return h.executeBuffered(ctx, nil, input, handlerExecute)
}

// ExecuteWithProviders executes a non-streaming request against an explicit provider set.
// It bypasses model-registry provider lookup while preserving request metadata and error formatting.
func (h *BaseAPIHandler) ExecuteWithProviders(ctx context.Context, providers []string, handlerType, modelName string, rawJSON []byte, alt string) ([]byte, http.Header, *interfaces.ErrorMessage) {
	return h.ExecuteWithProvidersAndExecutionModel(ctx, providers, handlerType, modelName, "", rawJSON, alt)
}

// ExecuteWithProvidersAndExecutionModel executes a non-streaming request against an explicit
// provider set while allowing auth selection and upstream execution to use different model IDs.
func (h *BaseAPIHandler) ExecuteWithProvidersAndExecutionModel(ctx context.Context, providers []string, handlerType, routeModelName, executionModelName string, rawJSON []byte, alt string) ([]byte, http.Header, *interfaces.ErrorMessage) {
	input := handlerRequest{protocol: handlerType, model: routeModelName, executionModel: executionModelName, body: rawJSON, alt: alt}
	return h.executeBuffered(ctx, providers, input, handlerExecuteExplicit)
}

// ExecuteCountWithAuthManager executes a non-streaming request via the core auth manager.
// This path is the only supported execution route.
func (h *BaseAPIHandler) ExecuteCountWithAuthManager(ctx context.Context, handlerType, modelName string, rawJSON []byte, alt string) ([]byte, http.Header, *interfaces.ErrorMessage) {
	input := handlerRequest{protocol: handlerType, model: modelName, body: rawJSON, alt: alt}
	return h.executeBuffered(ctx, nil, input, handlerCount)
}

func validateExplicitRoute(providers []string, model string) (string, *interfaces.ErrorMessage) {
	model = strings.TrimSpace(model)
	if model == "" {
		return "", &interfaces.ErrorMessage{StatusCode: http.StatusBadRequest, Error: fmt.Errorf("model is required")}
	}
	if len(providers) == 0 {
		return "", &interfaces.ErrorMessage{StatusCode: http.StatusBadGateway, Error: fmt.Errorf("no provider configured for model %s", model)}
	}
	return model, nil
}

func (h *BaseAPIHandler) executeBuffered(ctx context.Context, providers []string, input handlerRequest, op handlerOperation) ([]byte, http.Header, *interfaces.ErrorMessage) {
	ctx, _ = ensureErrorResponseSourceTracker(ctx, nil)
	var failure *interfaces.ErrorMessage
	if op == handlerExecuteExplicit {
		input.model, failure = validateExplicitRoute(providers, input.model)
	} else {
		providers, input.model, failure = h.getRequestDetails(ctx, input.model)
		if failure == nil {
			providers = adjustExecutionProvidersForEntryProtocol(input.protocol, providers)
		}
	}
	if failure != nil {
		return nil, nil, failure
	}
	providers, failure = restrictExecutionProviders(ctx, providers)
	if failure != nil {
		return nil, nil, failure
	}
	ctx, providers, failure = h.filterChatGPTWebStrictImageSize(ctx, providers, input.protocol, input.body)
	if failure != nil {
		return nil, nil, failure
	}
	ctx, req, opts := h.prepareExecution(ctx, providers, input, op)
	var resp coreexecutor.Response
	var err error
	if op == handlerCount {
		resp, err = h.AuthManager.ExecuteCount(ctx, providers, req, opts)
	} else {
		resp, err = h.AuthManager.Execute(ctx, providers, req, opts)
		err = coreexecutor.ImageRequestContextError(ctx, err)
	}
	if err != nil {
		return nil, nil, h.initialExecutionFailure(ctx, err, providers, input.model)
	}
	return resp.Payload, ClientUpstreamHeaders(resp.Headers, PassthroughHeadersEnabled(h.Cfg)), nil
}

// An unavailable route after image filtering can have a more specific local
// error. Stream failures after dispatch follow the protocol rewrite path.
func (h *BaseAPIHandler) initialExecutionFailure(ctx context.Context, err error, providers []string, model string) *interfaces.ErrorMessage {
	if strictErr := chatGPTWebStrictImageSizeUnavailableError(ctx, err); strictErr != nil {
		return strictErr
	}
	return h.RewriteExecutionErrorResponseForContext(ctx, executionErrorMessage(err, providers, model))
}

func (h *BaseAPIHandler) prepareExecution(ctx context.Context, providers []string, input handlerRequest, op handlerOperation) (context.Context, coreexecutor.Request, coreexecutor.Options) {
	meta := requestExecutionMetadata(ctx)
	setGenerateMetadata(meta, input.body)
	meta[coreexecutor.RequestedModelMetadataKey] = input.model
	if override := strings.TrimSpace(input.executionModel); override != "" && override != input.model {
		meta[coreexecutor.ExecutionModelOverrideMetadataKey] = override
	}
	if (op == handlerExecuteExplicit || op == handlerStream) && input.protocol == "openai-response" &&
		imageGenerationStreamPassthrough(ctx) && providersSupportImageStreamPassthrough(providers) {
		meta[coreexecutor.ImageGenerationStreamPassthroughMetadataKey] = true
	}
	// WebSocket turns, including HTTP fallback, need validated messages.
	if op == handlerStream && input.protocol == "openai-response" && !coreexecutor.DownstreamWebsocket(ctx) && StreamingTrustUpstreamSSE(h.Cfg) {
		meta[coreexecutor.TrustUpstreamSSEMetadataKey] = true
	}
	ctx, _ = h.attachRequestBodyRelease(ctx, input.body, meta, providersContainChatGPTWeb(providers))
	req := coreexecutor.Request{Model: input.model, Payload: input.body}
	if len(req.Payload) == 0 {
		req.Payload = nil
	}
	opts := coreexecutor.Options{
		Stream: op == handlerStream, Alt: input.alt, OriginalRequest: input.body,
		SourceFormat: sdktranslator.FromString(input.protocol), Metadata: meta,
	}
	return ctx, req, opts
}

// ExecuteStreamWithProviders executes a streaming request against an explicit provider set.
// It bypasses model-registry provider lookup while preserving request metadata and error formatting.
func (h *BaseAPIHandler) ExecuteStreamWithProviders(ctx context.Context, providers []string, handlerType, modelName string, rawJSON []byte, alt string) (<-chan []byte, http.Header, <-chan *interfaces.ErrorMessage) {
	return h.ExecuteStreamWithProvidersAndExecutionModel(ctx, providers, handlerType, modelName, "", rawJSON, alt)
}

// ExecuteStreamWithProvidersAndExecutionModel executes a streaming request against an explicit
// provider set while allowing auth selection and upstream execution to use different model IDs.
func (h *BaseAPIHandler) ExecuteStreamWithProvidersAndExecutionModel(ctx context.Context, providers []string, handlerType, routeModelName, executionModelName string, rawJSON []byte, alt string) (<-chan []byte, http.Header, <-chan *interfaces.ErrorMessage) {
	normalized, failure := validateExplicitRoute(providers, routeModelName)
	if failure != nil {
		return rejectedStream(failure)
	}
	return h.executeStreamWithResolvedProviders(ctx, providers, handlerType, normalized, executionModelName, rawJSON, alt)
}

// ExecuteStreamWithAuthManager executes a streaming request via the core auth manager.
// This path is the only supported execution route.
// The returned http.Header carries upstream response headers captured before streaming begins.
func (h *BaseAPIHandler) ExecuteStreamWithAuthManager(ctx context.Context, handlerType, modelName string, rawJSON []byte, alt string) (<-chan []byte, http.Header, <-chan *interfaces.ErrorMessage) {
	providers, normalizedModel, errMsg := h.getRequestDetails(ctx, modelName)
	if errMsg != nil {
		return rejectedStream(errMsg)
	}
	providers = adjustExecutionProvidersForEntryProtocol(handlerType, providers)
	return h.executeStreamWithResolvedProviders(ctx, providers, handlerType, normalizedModel, "", rawJSON, alt)
}

// Synchronous rejections expose exactly one buffered error and no data stream.
func rejectedStream(failure *interfaces.ErrorMessage) (<-chan []byte, http.Header, <-chan *interfaces.ErrorMessage) {
	failures := make(chan *interfaces.ErrorMessage, 1)
	failures <- failure
	close(failures)
	return nil, nil, failures
}

func providersSupportImageStreamPassthrough(providers []string) bool {
	if len(providers) == 0 {
		return false
	}
	for _, provider := range providers {
		switch strings.ToLower(strings.TrimSpace(provider)) {
		case constant.Codex, constant.ChatGPTWeb:
		default:
			return false
		}
	}
	return true
}

// StartNonStreamingKeepAlive emits blank lines every 5 seconds while waiting for a non-streaming response.
// It returns a stop function that must be called before writing the final response.
func (h *BaseAPIHandler) StartNonStreamingKeepAlive(c *gin.Context, ctx context.Context, models ...string) func() {
	if h == nil || c == nil {
		return func() {}
	}
	if len(models) > 0 && h.AuthManager.ResponseGuardMayEnforce(ctx) {
		providers, _, errDetails := h.getRequestDetails(ctx, models[0])
		if errDetails == nil {
			for _, provider := range providers {
				if provider == "codex" {
					return func() {}
				}
			}
		}
	}
	interval := NonStreamingKeepAliveInterval(h.Cfg)
	if interval <= 0 {
		return func() {}
	}
	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		return func() {}
	}
	if ctx == nil {
		ctx = context.Background()
	}

	stopChan := make(chan struct{})
	var stopOnce sync.Once
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stopChan:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				_, _ = c.Writer.Write([]byte("\n"))
				flusher.Flush()
			}
		}
	}()

	return func() {
		stopOnce.Do(func() {
			close(stopChan)
		})
		wg.Wait()
	}
}
