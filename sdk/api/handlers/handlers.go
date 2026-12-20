// Package handlers provides core API handler functionality for the CLI Proxy API server.
// It includes common types, client management, load balancing, and error handling
// shared across all API endpoint handlers (OpenAI, Claude, Gemini).
package handlers

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/constant"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"golang.org/x/net/context"
)

// BaseAPIHandler contains the handlers for API endpoints.
// It holds a pool of clients to interact with the backend service and manages
// load balancing, client selection, and configuration.
type BaseAPIHandler struct {
	// AuthManager manages auth lifecycle and execution in the new architecture.
	AuthManager *coreauth.Manager

	// Cfg holds the current application configuration. New request snapshots
	// should use ConfigSnapshot when racing with UpdateClients.
	Cfg   *config.SDKConfig
	cfgMu sync.RWMutex
}

// NewBaseAPIHandlers creates a new API handlers instance.
// It takes a slice of clients and configuration as input.
//
// Parameters:
//   - cliClients: A slice of AI service clients
//   - cfg: The application configuration
//
// Returns:
//   - *BaseAPIHandler: A new API handlers instance
func NewBaseAPIHandlers(cfg *config.SDKConfig, authManager *coreauth.Manager) *BaseAPIHandler {
	return &BaseAPIHandler{
		Cfg:         cfg,
		AuthManager: authManager,
	}
}

// UpdateClients updates the handlers' client list and configuration.
// This method is called when the configuration or authentication tokens change.
//
// Parameters:
//   - clients: The new slice of AI service clients
//   - cfg: The new application configuration
func (h *BaseAPIHandler) UpdateClients(cfg *config.SDKConfig) {
	h.cfgMu.Lock()
	defer h.cfgMu.Unlock()
	h.Cfg = cfg
}

// ConfigSnapshot returns the immutable configuration installed for new requests.
func (h *BaseAPIHandler) ConfigSnapshot() *config.SDKConfig {
	if h == nil {
		return nil
	}
	h.cfgMu.RLock()
	defer h.cfgMu.RUnlock()
	return h.Cfg
}

// GetAlt extracts the 'alt' parameter from the request query string.
// It checks both 'alt' and '$alt' parameters and returns the appropriate value.
//
// Parameters:
//   - c: The Gin context containing the HTTP request
//
// Returns:
//   - string: The alt parameter value, or empty string if it's "sse"
func (h *BaseAPIHandler) GetAlt(c *gin.Context) string {
	var alt string
	var hasAlt bool
	alt, hasAlt = c.GetQuery("alt")
	if !hasAlt {
		alt, _ = c.GetQuery("$alt")
	}
	if alt == "sse" {
		return ""
	}
	return alt
}

func adjustExecutionProvidersForEntryProtocol(entryProtocol string, providers []string) []string {
	entryProtocol = strings.ToLower(strings.TrimSpace(entryProtocol))
	if entryProtocol == constant.Interactions {
		return preferExecutionProvider(providers, constant.GeminiInteractions)
	}
	switch entryProtocol {
	case constant.OpenAI, constant.OpenaiResponse, constant.Claude, constant.Gemini:
		return providers
	default:
		return excludeExecutionProvider(excludeExecutionProvider(providers, constant.GoogleUltra), constant.GeminiInteractions)
	}
}

func preferExecutionProvider(providers []string, preferred string) []string {
	preferred = strings.ToLower(strings.TrimSpace(preferred))
	for i := range providers {
		if strings.ToLower(strings.TrimSpace(providers[i])) != preferred || i == 0 {
			continue
		}
		out := make([]string, 0, len(providers))
		out = append(out, providers[i])
		out = append(out, providers[:i]...)
		out = append(out, providers[i+1:]...)
		return out
	}
	return providers
}

func excludeExecutionProvider(providers []string, excluded string) []string {
	excluded = strings.ToLower(strings.TrimSpace(excluded))
	out := make([]string, 0, len(providers))
	for _, provider := range providers {
		if strings.ToLower(strings.TrimSpace(provider)) != excluded {
			out = append(out, provider)
		}
	}
	return out
}

func allowedProviderSetFromGin(c *gin.Context) (map[string]struct{}, bool) {
	if c == nil {
		return nil, false
	}
	rawMetadata, exists := c.Get("accessMetadata")
	if !exists {
		return nil, false
	}
	metadata, ok := rawMetadata.(map[string]string)
	if !ok {
		return nil, false
	}
	rawProviders := strings.TrimSpace(metadata[sdkaccess.MetadataAllowedProviders])
	if rawProviders == "" {
		return nil, false
	}
	allowed := make(map[string]struct{})
	for _, rawProvider := range strings.Split(rawProviders, ",") {
		provider := strings.ToLower(strings.TrimSpace(rawProvider))
		if provider != "" {
			allowed[provider] = struct{}{}
		}
	}
	if len(allowed) == 0 {
		return nil, false
	}
	return allowed, true
}

// ExecutionProviderAllowedForGin reports the authenticated client provider restriction.
func ExecutionProviderAllowedForGin(c *gin.Context, provider string) bool {
	allowed, restricted := allowedProviderSetFromGin(c)
	if !restricted {
		return true
	}
	_, ok := allowed[strings.ToLower(strings.TrimSpace(provider))]
	return ok
}

func allowedProviderSetFromContext(ctx context.Context) (map[string]struct{}, bool) {
	if ctx == nil {
		return nil, false
	}
	ginContext, _ := ctx.Value("gin").(*gin.Context)
	return allowedProviderSetFromGin(ginContext)
}

func restrictExecutionProviders(ctx context.Context, providers []string) ([]string, *interfaces.ErrorMessage) {
	allowed, restricted := allowedProviderSetFromContext(ctx)
	if !restricted {
		return providers, nil
	}
	filtered := make([]string, 0, len(providers))
	for _, provider := range providers {
		if _, ok := allowed[strings.ToLower(strings.TrimSpace(provider))]; ok {
			filtered = append(filtered, provider)
		}
	}
	if len(filtered) > 0 {
		return filtered, nil
	}
	return nil, providerNotAllowedError()
}

// ChatGPTWebImageUsagePolicySnapshot reads the provider-owned accounting policy once.
func (h *BaseAPIHandler) ChatGPTWebImageUsagePolicySnapshot() (string, map[string]string, string) {
	if h != nil && h.AuthManager != nil {
		if provider, ok := h.AuthManager.Executor("chatgpt-web"); ok {
			if source, ok := provider.(interface {
				ImageUsagePolicySnapshot() (string, map[string]string, string)
			}); ok {
				return source.ImageUsagePolicySnapshot()
			}
		}
	}
	return "by-model", nil, "medium"
}

func (h *BaseAPIHandler) filterChatGPTWebStrictImageSize(
	ctx context.Context,
	providers []string,
	handlerType string,
	rawJSON []byte,
) (context.Context, []string, *interfaces.ErrorMessage) {
	if handlerType != constant.OpenaiResponse || !providersContainChatGPTWeb(providers) {
		return ctx, providers, nil
	}

	snapshot, pinned := chatGPTWebImageConfigSnapshot(ctx)
	if !pinned {
		resolved := config.ChatGPTWebImageConfig{}.Resolved()
		if h != nil && h.Cfg != nil {
			resolved = h.Cfg.Images.ChatGPTWeb.Resolved()
		}
		snapshot = coreexecutor.ChatGPTWebImageConfigSnapshot{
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
		}
		imageModelsConfig := config.ImagesConfig{}
		if h != nil && h.Cfg != nil {
			imageModelsConfig = h.Cfg.Images
		}
		snapshot.ModelOutputFormats = imageModelsConfig.ResolvedChatGPTWebModelOutputFormats()
		snapshot.DefaultImageModel = imageModelsConfig.ResolvedChatGPTWebDefaultImageModel()
		snapshot.UsageEstimationProfile, snapshot.UsageModelProfiles, snapshot.UsageAutoOutputQuality = h.ChatGPTWebImageUsagePolicySnapshot()
		ctx = WithChatGPTWebImageConfigSnapshot(ctx, snapshot)
	}
	size, requestCount, hasImageTool := executorhelps.ChatGPTWebImageControlsFromResponsesPayload(rawJSON)
	if !hasImageTool {
		return ctx, providers, nil
	}
	if count := chatGPTWebImageRequestCount(ctx); count > 0 {
		requestCount = count
	}
	maxN := snapshot.MaxN
	if maxN <= 0 {
		maxN = config.DefaultChatGPTWebMaxN
	}
	var payload []byte
	if requestCount > maxN {
		payload = executorhelps.ChatGPTWebImageNErrorPayload(requestCount, maxN)
	} else if snapshot.StrictSize {
		_, disposition := executorhelps.ResolveChatGPTWebImageSize(size, snapshot.MaxResizeEdgePixels)
		if disposition != executorhelps.ChatGPTWebImageSizeUnspecified && disposition != executorhelps.ChatGPTWebImageSizeMatched {
			payload = executorhelps.ChatGPTWebStrictImageSizeErrorPayload(size, snapshot.MaxResizeEdgePixels)
		}
	}
	if len(payload) == 0 {
		return ctx, providers, nil
	}

	filtered := excludeExecutionProvider(providers, constant.ChatGPTWeb)
	if len(filtered) > 0 {
		return context.WithValue(
			ctx,
			chatGPTWebStrictImageSizeErrorContextKey{},
			payload,
		), filtered, nil
	}
	return ctx, nil, &interfaces.ErrorMessage{
		StatusCode: http.StatusBadRequest,
		Error:      errors.New(string(payload)),
	}
}

func chatGPTWebStrictImageSizeUnavailableError(ctx context.Context, err error) *interfaces.ErrorMessage {
	if ctx == nil || err == nil {
		return nil
	}
	payload, _ := ctx.Value(chatGPTWebStrictImageSizeErrorContextKey{}).([]byte)
	if len(payload) == 0 {
		return nil
	}
	var authErr *coreauth.Error
	if !errors.As(err, &authErr) || authErr == nil {
		return nil
	}
	code := strings.TrimSpace(authErr.Code)
	if code != "auth_not_found" && code != "auth_unavailable" {
		return nil
	}
	return &interfaces.ErrorMessage{
		StatusCode: http.StatusBadRequest,
		Error:      errors.New(string(payload)),
	}
}

// ValidateProviderAccess checks a native endpoint without resolving a Responses model.
func (h *BaseAPIHandler) ValidateProviderAccess(ctx context.Context, provider string) *interfaces.ErrorMessage {
	_, denied := restrictExecutionProviders(ctx, []string{provider})
	return denied
}

// ValidateModelProviderAccess checks a model route without selecting or executing an auth.
func (h *BaseAPIHandler) ValidateModelProviderAccess(ctx context.Context, handlerType, modelName string) *interfaces.ErrorMessage {
	if _, restricted := allowedProviderSetFromContext(ctx); !restricted {
		return nil
	}
	providers, _, errDetails := h.getRequestDetails(ctx, modelName)
	if errDetails != nil {
		return errDetails
	}
	providers = adjustExecutionProvidersForEntryProtocol(handlerType, providers)
	_, errRestricted := restrictExecutionProviders(ctx, providers)
	return errRestricted
}

func providerNotAllowedError() *interfaces.ErrorMessage {
	return &interfaces.ErrorMessage{
		StatusCode: http.StatusForbidden,
		Error:      errors.New(`{"error":{"message":"API key is not allowed to use this provider","type":"permission_error","code":"provider_not_allowed"}}`),
	}
}

// ModelsForProviderAccess returns model metadata from the request's allowed
// providers and credential priorities, preserving unrestricted behavior.
func (h *BaseAPIHandler) ModelsForProviderAccess(c *gin.Context, handlerType string) []map[string]any {
	if catalog, restricted := h.RestrictedModelCatalog(c, handlerType); restricted {
		return catalog.Models
	}
	return registry.GetGlobalRegistry().GetAvailableModels(handlerType)
}

// RestrictedModelCatalog captures derived capabilities together with the
// formatted catalog. The boolean is false when the request is unrestricted.
func (h *BaseAPIHandler) RestrictedModelCatalog(c *gin.Context, handlerType string) (registry.ModelCatalogSnapshot, bool) {
	if c != nil {
		// Catalog contents vary by authenticated key and credential scope. Do not
		// let a browser or reverse proxy reuse another key's model list.
		c.Header("Cache-Control", "private, no-store")
		c.Writer.Header().Add("Vary", "Authorization, X-Api-Key, X-Goog-Api-Key")
		if target := c.GetString(sdkaccess.CredentialTargetAuthIDContextKey); target != "" {
			return registry.GetGlobalRegistry().GetModelCatalogForClient(handlerType, target), true
		}
	}
	allowed, restricted := allowedProviderSetFromGin(c)
	providers := make([]string, 0, len(allowed))
	for provider := range allowed {
		providers = append(providers, provider)
	}
	if h != nil && h.AuthManager != nil && c != nil && c.Request != nil {
		ctx := context.WithValue(c.Request.Context(), "gin", c)
		if clients, scoped := h.AuthManager.ClientAPIKeyCatalogClients(ctx); scoped {
			return registry.GetGlobalRegistry().GetModelCatalogForClients(handlerType, clients, providers), true
		}
	}
	if !restricted {
		return registry.ModelCatalogSnapshot{}, false
	}
	return registry.GetGlobalRegistry().GetModelCatalogForProviders(handlerType, providers), true
}

// FilterModelsByProviderAccess removes models outside the request key's catalog scope.
func (h *BaseAPIHandler) FilterModelsByProviderAccess(c *gin.Context, models []map[string]any) []map[string]any {
	if catalog, scoped := h.RestrictedModelCatalog(c, "openai"); scoped {
		allowed := catalog.Metadata
		filtered := make([]map[string]any, 0, len(models))
		for _, model := range models {
			id, _ := model["id"].(string)
			if strings.TrimSpace(id) == "" {
				id, _ = model["name"].(string)
			}
			if allowed[strings.TrimPrefix(strings.TrimSpace(id), "models/")] != nil {
				filtered = append(filtered, model)
			}
		}
		return filtered
	}
	return models
}

func (h *BaseAPIHandler) getRequestDetails(ctx context.Context, modelName string) (providers []string, normalizedModel string, err *interfaces.ErrorMessage) {
	var target *coreauth.Auth
	if targetID := sdkaccess.CredentialTargetAuthID(ctx); targetID != "" {
		if h != nil && h.AuthManager != nil {
			target, _ = h.AuthManager.GetByID(targetID)
		}
		if target == nil {
			return nil, "", &interfaces.ErrorMessage{StatusCode: http.StatusNotFound, Error: errors.New("target credential not found")}
		}
	}
	resolvedModelName := modelName
	initialSuffix := thinking.ParseSuffix(modelName)
	if initialSuffix.ModelName == "auto" {
		var resolvedBase string
		if target != nil {
			// Auto is a local shortcut; it must resolve within the fixed credential.
			catalog := registry.GetGlobalRegistry().GetModelCatalogForClients("openai", []string{target.ID}, nil)
			var newest *registry.ModelInfo
			for _, info := range catalog.Metadata {
				if info == nil || registry.GetGlobalRegistry().ClientUsesRealtime(target.ID, info.ID) {
					continue
				}
				if newest == nil || info.Created > newest.Created || info.Created == newest.Created && info.ID < newest.ID {
					newest = info
				}
			}
			if newest == nil {
				return nil, "", &interfaces.ErrorMessage{StatusCode: http.StatusBadGateway, Error: errors.New("selected credential has no registered models for auto; specify a model explicitly")}
			}
			resolvedBase = newest.ID
		} else {
			resolvedBase = util.ResolveAutoModel(initialSuffix.ModelName)
		}
		if initialSuffix.HasSuffix {
			resolvedModelName = fmt.Sprintf("%s(%s)", resolvedBase, initialSuffix.RawSuffix)
		} else {
			resolvedModelName = resolvedBase
		}
	} else {
		resolvedModelName = util.ResolveAutoModel(modelName)
	}

	parsed := thinking.ParseSuffix(resolvedModelName)
	baseModel := strings.TrimSpace(parsed.ModelName)

	// Native audio endpoints own both admission and credential selection.
	// Reject a chat request before it can consume a credential or trigger retries.
	catalog := registry.GetGlobalRegistry()
	onlyRealtime, _, _ := catalog.RealtimeRoute(baseModel)
	if target != nil {
		if upstream, _ := catalog.ClientRoute(target.ID, baseModel); upstream != "" {
			onlyRealtime = registry.IsCodexRealtimeModel(upstream)
		}
	}
	if onlyRealtime {
		return nil, "", &interfaces.ErrorMessage{
			StatusCode: http.StatusBadRequest,
			Error:      errors.New("Live and Realtime models require native audio endpoints. Use POST /v1/live for Codex WebRTC, GET /v1/realtime for Realtime WebSocket, or POST /v1/live/sessions for project Live."),
		}
	}

	if h.IsImageOnlyModel(baseModel) {
		return nil, "", &interfaces.ErrorMessage{
			StatusCode: http.StatusBadRequest,
			Error:      fmt.Errorf("model %s is only supported on /v1/images/generations and /v1/images/edits", baseModel),
		}
	}

	// Authenticated diagnostic targeting resolves the provider from the credential,
	// even when the requested model is absent from every local catalog.
	if target != nil {
		return []string{target.ExecutionProvider()}, resolvedModelName, nil
	}

	providers = util.GetProviderName(baseModel)
	// Fallback: if baseModel has no provider but differs from resolvedModelName,
	// try using the full model name. This handles edge cases where custom models
	// may be registered with their full suffixed name (e.g., "my-model(8192)").
	// Evaluated in Story 11.8: This fallback is intentionally preserved to support
	// custom model registrations that include thinking suffixes.
	if len(providers) == 0 && baseModel != resolvedModelName {
		providers = util.GetProviderName(resolvedModelName)
	}

	if len(providers) == 0 {
		// Preserve gateway status so callers can try another channel for this model.
		return nil, "", &interfaces.ErrorMessage{StatusCode: http.StatusBadGateway, Error: fmt.Errorf("unknown provider for model %s", modelName)}
	}

	// The thinking suffix is preserved in the model name itself, so no
	// metadata-based configuration passing is needed.
	return providers, resolvedModelName, nil
}

// IsImageOnlyModel exposes the server's configured image-only model check.
func (h *BaseAPIHandler) IsImageOnlyModel(model string) bool {
	if cfg := h.ConfigSnapshot(); cfg != nil {
		return cfg.Images.IsImageOnlyModel(model)
	}
	var defaults config.ImagesConfig
	return defaults.IsImageOnlyModel(model)
}

// PassthroughHeadersEnabled returns whether upstream response headers should be forwarded to clients.
// Default is false.
func PassthroughHeadersEnabled(cfg *config.SDKConfig) bool {
	return cfg != nil && cfg.PassthroughHeaders
}
