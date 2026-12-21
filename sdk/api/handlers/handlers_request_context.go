package handlers

import (
	"bytes"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"golang.org/x/net/context"
)

const idempotencyKeyMetadataKey = "idempotency_key"

type pinnedAuthContextKey struct{}
type selectedAuthCallbackContextKey struct{}
type executionSessionContextKey struct{}
type imageGenerationStreamPassthroughContextKey struct{}
type imageGenerationStreamPassthroughStateContextKey struct{}
type imageGenerationMaxResultsContextKey struct{}
type chatGPTWebImageRequestCountContextKey struct{}
type chatGPTWebIgnoreUnsupportedImageParamsContextKey struct{}
type chatGPTWebImageConfigSnapshotContextKey struct{}
type chatGPTWebStrictImageSizeErrorContextKey struct{}
type interactionsAPIMetadataContextKey struct{}

type interactionsAPIMetadata struct {
	version  string
	revision string
}

// WithPinnedAuthID returns a child context that requests execution on a specific auth ID.
func WithPinnedAuthID(ctx context.Context, authID string) context.Context {
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, pinnedAuthContextKey{}, authID)
}

// WithImageGenerationStreamPassthrough marks a Responses stream as safe to
// forward image_generation frames without expensive repair/validation passes.
func WithImageGenerationStreamPassthrough(ctx context.Context, enabled bool) context.Context {
	if !enabled {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, imageGenerationStreamPassthroughContextKey{}, true)
}

func imageGenerationStreamPassthrough(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	enabled, _ := ctx.Value(imageGenerationStreamPassthroughContextKey{}).(bool)
	return enabled
}

// WithImageGenerationStreamPassthroughState makes the effective provider-side
// passthrough decision available to the streaming response handler.
func WithImageGenerationStreamPassthroughState(ctx context.Context, state *coreexecutor.ImageGenerationStreamPassthroughState) context.Context {
	if state == nil {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, imageGenerationStreamPassthroughStateContextKey{}, state)
}

func imageGenerationStreamPassthroughState(ctx context.Context) *coreexecutor.ImageGenerationStreamPassthroughState {
	if ctx == nil {
		return nil
	}
	state, _ := ctx.Value(imageGenerationStreamPassthroughStateContextKey{}).(*coreexecutor.ImageGenerationStreamPassthroughState)
	return state
}

// WithImageGenerationMaxResults limits how many generated images a provider
// should materialize for one compatibility endpoint execution.
func WithImageGenerationMaxResults(ctx context.Context, maxResults int) context.Context {
	if maxResults <= 0 {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, imageGenerationMaxResultsContextKey{}, maxResults)
}

func imageGenerationMaxResults(ctx context.Context) int {
	if ctx == nil {
		return 0
	}
	maxResults, _ := ctx.Value(imageGenerationMaxResultsContextKey{}).(int)
	if maxResults < 0 {
		return 0
	}
	return maxResults
}

// WithChatGPTWebImageRequestCount preserves the logical Images API count while
// n aggregation executes separate single-image provider requests.
func WithChatGPTWebImageRequestCount(ctx context.Context, count int) context.Context {
	if count <= 0 {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, chatGPTWebImageRequestCountContextKey{}, count)
}

func chatGPTWebImageRequestCount(ctx context.Context) int {
	if ctx == nil {
		return 0
	}
	count, _ := ctx.Value(chatGPTWebImageRequestCountContextKey{}).(int)
	if count < 0 {
		return 0
	}
	return count
}

// WithChatGPTWebIgnoreUnsupportedImageParams pins the Images compatibility
// policy for one execution. False is retained so a config reload cannot change
// the policy after provider selection.
func WithChatGPTWebIgnoreUnsupportedImageParams(ctx context.Context, enabled bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, chatGPTWebIgnoreUnsupportedImageParamsContextKey{}, enabled)
}

func chatGPTWebIgnoreUnsupportedImageParams(ctx context.Context) (bool, bool) {
	if ctx == nil {
		return false, false
	}
	enabled, ok := ctx.Value(chatGPTWebIgnoreUnsupportedImageParamsContextKey{}).(bool)
	return enabled, ok
}

// WithChatGPTWebImageConfigSnapshot pins Web image adaptation settings for one execution.
func WithChatGPTWebImageConfigSnapshot(ctx context.Context, snapshot coreexecutor.ChatGPTWebImageConfigSnapshot) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, chatGPTWebImageConfigSnapshotContextKey{}, snapshot.Clone())
}

func chatGPTWebImageConfigSnapshot(ctx context.Context) (coreexecutor.ChatGPTWebImageConfigSnapshot, bool) {
	if ctx == nil {
		return coreexecutor.ChatGPTWebImageConfigSnapshot{}, false
	}
	snapshot, ok := ctx.Value(chatGPTWebImageConfigSnapshotContextKey{}).(coreexecutor.ChatGPTWebImageConfigSnapshot)
	return snapshot, ok
}

// WithSelectedAuthIDCallback returns a child context that receives the selected auth ID.
func WithSelectedAuthIDCallback(ctx context.Context, callback func(string)) context.Context {
	if callback == nil {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, selectedAuthCallbackContextKey{}, callback)
}

// WithExecutionSessionID returns a child context tagged with a long-lived execution session ID.
func WithExecutionSessionID(ctx context.Context, sessionID string) context.Context {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, executionSessionContextKey{}, sessionID)
}

// WithInteractionsAPIMetadata attaches the trusted route version and optional request revision.
func WithInteractionsAPIMetadata(ctx context.Context, version, revision string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, interactionsAPIMetadataContextKey{}, interactionsAPIMetadata{
		version:  strings.TrimSpace(version),
		revision: strings.TrimSpace(revision),
	})
}

func requestExecutionMetadata(ctx context.Context) map[string]any {
	// Idempotency-Key is an optional client-supplied header used to correlate retries.
	// Only include it if the client explicitly provides it.
	key := ""
	requestPath := ""
	meta := make(map[string]any)
	if budget := coreexecutor.ImageRequestBudgetFromContext(ctx); budget != nil {
		meta[coreexecutor.ImageRequestBudgetMetadataKey] = budget
	}
	if ctx != nil {
		if ginCtx, ok := ctx.Value("gin").(*gin.Context); ok && ginCtx != nil && ginCtx.Request != nil {
			key = strings.TrimSpace(ginCtx.GetHeader("Idempotency-Key"))
			requestPath = strings.TrimSpace(ginCtx.FullPath())
			if requestPath == "" && ginCtx.Request.URL != nil {
				requestPath = strings.TrimSpace(ginCtx.Request.URL.Path)
			}
			if leases, exists := ginCtx.Get(executorhelps.ChatGPTWebImageMemoryLeaseSetMetadataKey); exists {
				meta[executorhelps.ChatGPTWebImageMemoryLeaseSetMetadataKey] = leases
			}
			if observer, exists := ginCtx.Get(coreexecutor.RequestPhaseObserverMetadataKey); exists {
				meta[coreexecutor.RequestPhaseObserverMetadataKey] = observer
			}
		}
	}

	if key != "" {
		meta[idempotencyKeyMetadataKey] = key
	}
	if requestPath != "" {
		meta[coreexecutor.RequestPathMetadataKey] = requestPath
	}
	if pinnedAuthID := pinnedAuthIDFromContext(ctx); pinnedAuthID != "" {
		meta[coreexecutor.PinnedAuthMetadataKey] = pinnedAuthID
	}
	if selectedCallback := selectedAuthIDCallbackFromContext(ctx); selectedCallback != nil {
		meta[coreexecutor.SelectedAuthCallbackMetadataKey] = selectedCallback
	}
	if sourceTracker := errorResponseSourceTrackerFromContext(ctx); sourceTracker != nil {
		meta[coreexecutor.SelectedAuthSourceCallbackMetadataKey] = func(source coreexecutor.ErrorResponseSourceSnapshot) {
			sourceTracker.store(source)
		}
	}
	if executionSessionID := executionSessionIDFromContext(ctx); executionSessionID != "" {
		meta[coreexecutor.ExecutionSessionMetadataKey] = executionSessionID
	}
	if state := imageGenerationStreamPassthroughState(ctx); state != nil {
		meta[coreexecutor.ImageGenerationStreamPassthroughStateMetadataKey] = state
	}
	if maxResults := imageGenerationMaxResults(ctx); maxResults > 0 {
		meta[coreexecutor.ImageGenerationMaxResultsMetadataKey] = maxResults
	}
	if enabled, ok := chatGPTWebIgnoreUnsupportedImageParams(ctx); ok {
		meta[coreexecutor.ChatGPTWebIgnoreUnsupportedImageParamsMetadataKey] = enabled
	}
	if snapshot, ok := chatGPTWebImageConfigSnapshot(ctx); ok {
		meta[coreexecutor.ChatGPTWebImageConfigSnapshotMetadataKey] = snapshot
	}
	if request := coreexecutor.CodexNativeImageRequestFromContext(ctx); request != nil {
		meta[coreexecutor.CodexNativeImageRequestMetadataKey] = request
	}
	if ctx != nil {
		if interactions, ok := ctx.Value(interactionsAPIMetadataContextKey{}).(interactionsAPIMetadata); ok {
			if interactions.version != "" {
				meta[coreexecutor.InteractionsAPIVersionMetadataKey] = interactions.version
			}
			if interactions.revision != "" {
				meta[coreexecutor.InteractionsAPIRevisionMetadataKey] = interactions.revision
			}
		}
	}
	return meta
}

func (h *BaseAPIHandler) attachRequestBodyRelease(ctx context.Context, rawJSON []byte, meta map[string]any, force bool) (context.Context, *coreexecutor.RequestBodyReleaseController) {
	if h == nil || len(rawJSON) == 0 {
		return ctx, nil
	}
	cfg := config.RequestBodyReleaseConfig{}
	if h.Cfg != nil {
		cfg = config.NormalizeRequestBodyRelease(h.Cfg.RequestBodyRelease)
	}
	size := int64(len(rawJSON))
	websocket := coreexecutor.DownstreamWebsocket(ctx)
	if !force && (!cfg.Enable || size < cfg.MinBodyBytes) {
		// A smaller turn must not log through the previous turn's controller.
		if websocket && requestBodyReleaseControllerFromContext(ctx) != nil {
			bindGinRequestBodyRelease(ctx, nil)
		}
		return ctx, nil
	}
	logOnly := !force && cfg.LogOnly
	// Gin spans the whole socket. Only HTTP can inherit the middleware's
	// controller, and forced ChatGPT Web release owns its own commit point.
	var ctrl *coreexecutor.RequestBodyReleaseController
	if !force && !websocket {
		ctrl = requestBodyReleaseControllerFromContext(ctx)
	}
	if ctrl == nil || ctrl.LogOnly() != logOnly {
		placeholder := coreexecutor.RequestBodyReleaseTimerPlaceholder(size, cfg.AfterSeconds, logOnly)
		ctrl = coreexecutor.NewRequestBodyReleaseControllerWithMode(size, placeholder, logOnly)
	}
	if meta != nil {
		meta[coreexecutor.BodyReleaseControllerMetadataKey] = ctrl
	}
	bindGinRequestBodyRelease(ctx, ctrl)
	if capture := requestcapture.From(ctx); capture != nil {
		capture.BindRelease(ctrl)
	}
	ctx = coreexecutor.WithRequestBodyReleaseController(ctx, ctrl)
	if request := coreexecutor.CodexNativeImageRequestFromContext(ctx); request != nil && !ctrl.LogOnly() {
		ctrl.RegisterReleaseCallback(func([]byte) { request.Release() })
	}
	// ChatGPT Web releases the body itself after its upstream session is
	// committed and its compact billing projection is safe.
	if cfg.AfterSeconds > 0 && !force {
		ctrl.StartTimer(time.Duration(cfg.AfterSeconds)*time.Second, ctx.Done())
	}
	return ctx, ctrl
}

func providersContainChatGPTWeb(providers []string) bool {
	for _, provider := range providers {
		if strings.EqualFold(strings.TrimSpace(provider), "chatgpt-web") {
			return true
		}
	}
	return false
}

func bindGinRequestBodyRelease(ctx context.Context, ctrl *coreexecutor.RequestBodyReleaseController) {
	if ginCtx, ok := ctx.Value("gin").(*gin.Context); ok && ginCtx != nil {
		ginCtx.Set(coreexecutor.BodyReleaseControllerMetadataKey, ctrl)
		if binder, okBinder := ginCtx.Writer.(interface {
			BindRequestBodyReleaseController(*coreexecutor.RequestBodyReleaseController)
		}); okBinder {
			binder.BindRequestBodyReleaseController(ctrl)
		}
	}
}

func requestBodyReleaseControllerFromContext(ctx context.Context) *coreexecutor.RequestBodyReleaseController {
	if ctrl := coreexecutor.RequestBodyReleaseControllerFromContext(ctx); ctrl != nil {
		return ctrl
	}
	if ctx == nil {
		return nil
	}
	ginCtx, _ := ctx.Value("gin").(*gin.Context)
	if ginCtx == nil {
		return nil
	}
	raw, exists := ginCtx.Get(coreexecutor.BodyReleaseControllerMetadataKey)
	if !exists {
		return nil
	}
	ctrl, _ := raw.(*coreexecutor.RequestBodyReleaseController)
	return ctrl
}

func pinnedAuthIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if c, ok := ctx.Value("gin").(*gin.Context); ok && c != nil {
		if target := c.GetString(sdkaccess.CredentialTargetAuthIDContextKey); target != "" {
			return target
		}
	}
	raw := ctx.Value(pinnedAuthContextKey{})
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v)
	case []byte:
		return strings.TrimSpace(string(v))
	default:
		return ""
	}
}

func selectedAuthIDCallbackFromContext(ctx context.Context) func(string) {
	if ctx == nil {
		return nil
	}
	raw := ctx.Value(selectedAuthCallbackContextKey{})
	if callback, ok := raw.(func(string)); ok && callback != nil {
		return callback
	}
	return nil
}

func executionSessionIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	raw := ctx.Value(executionSessionContextKey{})
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v)
	case []byte:
		return strings.TrimSpace(string(v))
	default:
		return ""
	}
}

// GetContextWithCancel creates a new context with cancellation capabilities.
// It embeds the Gin context and the API handler into the new context for later use.
// The returned cancel function also handles logging the API response if request logging is enabled.
//
// Parameters:
//   - handler: The API handler associated with the request.
//   - c: The Gin context of the current request.
//   - ctx: The parent context (caller values/deadlines are preserved; request context adds cancellation and request ID).
//
// Returns:
//   - context.Context: The new context with cancellation and embedded values.
//   - APIHandlerCancelFunc: A function to cancel the context and log the response.
func (h *BaseAPIHandler) GetContextWithCancel(handler interfaces.APIHandler, c *gin.Context, ctx context.Context) (context.Context, APIHandlerCancelFunc) {
	parentCtx := ctx
	if parentCtx == nil {
		parentCtx = context.Background()
	}

	var requestCtx context.Context
	if c != nil && c.Request != nil {
		requestCtx = c.Request.Context()
	}

	if requestCtx != nil && logging.GetRequestID(parentCtx) == "" {
		if requestID := logging.GetRequestID(requestCtx); requestID != "" {
			parentCtx = logging.WithRequestID(parentCtx, requestID)
		} else if requestID := logging.GetGinRequestID(c); requestID != "" {
			parentCtx = logging.WithRequestID(parentCtx, requestID)
		}
	}
	parentCtx = coreusage.InheritManager(parentCtx, requestCtx)
	parentCtx = coreauth.InheritClientRequest(parentCtx, requestCtx)
	parentCtx = logging.WithRequestCredentialFrom(parentCtx, requestCtx)
	parentCtx = requestcapture.Inherit(parentCtx, requestCtx)
	newCtx, cancel := context.WithCancel(parentCtx)
	cancelCtx := newCtx
	if requestCtx != nil && requestCtx != parentCtx {
		go func() {
			select {
			case <-requestCtx.Done():
				cancel()
			case <-cancelCtx.Done():
			}
		}()
	}
	newCtx = context.WithValue(newCtx, "gin", c)
	if c != nil && c.Request != nil {
		path := c.FullPath()
		if path == "" && c.Request.URL != nil {
			path = c.Request.URL.Path
		}
		identifier := path
		if path != "" && c.Request.Method != "" {
			identifier = c.Request.Method + " " + path
		}
		requestPath := path
		if c.Request.URL != nil {
			requestPath = c.Request.URL.EscapedPath()
		}
		newCtx = coreusage.WithRequestMetadata(newCtx, coreusage.RequestMetadata{
			APIIdentifier: identifier, ClientIP: logging.ResolveClientIP(c),
			Method: c.Request.Method, Path: requestPath,
		})
	}
	newCtx = executorhelps.CaptureCodexMultiAgentPolicyContext(newCtx)
	newCtx = context.WithValue(newCtx, "handler", handler)
	if h != nil && h.AuthManager != nil {
		newCtx = h.AuthManager.WithRoutingPolicySnapshot(newCtx)
	}
	newCtx, _ = ensureErrorResponseSourceTracker(newCtx, c)
	if c != nil {
		if value, exists := c.Get(coreexecutor.ImageBootstrapPolicyMetadataKey); exists {
			if policy, ok := value.(coreexecutor.ImageBootstrapPolicy); ok {
				newCtx = coreexecutor.WithImageBootstrapPolicy(newCtx, policy)
			}
		}
	}
	releaseBudget := func() {}
	if budget := imageRequestBudgetForGin(c); budget != nil {
		newCtx, releaseBudget = budget.Bind(newCtx)
	}
	return newCtx, func(params ...interface{}) {
		defer releaseBudget()
		if h.Cfg.RequestLog && len(params) == 1 {
			if existing, exists := c.Get("API_RESPONSE"); exists {
				if existingBytes, ok := existing.([]byte); ok && len(bytes.TrimSpace(existingBytes)) > 0 {
					switch params[0].(type) {
					case error, string:
						cancel()
						return
					}
				}
			}

			var payload []byte
			switch data := params[0].(type) {
			case []byte:
				payload = data
			case error:
				if data != nil {
					payload = []byte(data.Error())
				}
			case string:
				payload = []byte(data)
			}
			if len(payload) > 0 {
				if existing, exists := c.Get("API_RESPONSE"); exists {
					if existingBytes, ok := existing.([]byte); ok && len(existingBytes) > 0 {
						trimmedPayload := bytes.TrimSpace(payload)
						if len(trimmedPayload) > 0 && bytes.Contains(existingBytes, trimmedPayload) {
							cancel()
							return
						}
					}
				}
				appendAPIResponse(c, payload)
			}
		}

		cancel()
	}
}

// APIHandlerCancelFunc is a function type for canceling an API handler's context.
// It can optionally accept parameters, which are used for logging the response.
type APIHandlerCancelFunc func(params ...interface{})
