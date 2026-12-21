package executor

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/cache"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func (e *XAIExecutor) prepareResponsesRequest(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, stream bool) (*xaiPreparedRequest, error) {
	return e.prepareResponsesRequestTo(ctx, auth, req, opts, stream, sdktranslator.FormatCodex)
}

func (e *XAIExecutor) prepareResponsesRequestTo(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, stream bool, to sdktranslator.Format, nodes ...string) (*xaiPreparedRequest, error) {
	if plan := helps.XAIPlanFromOptions(opts); plan != nil && plan.Config != e.cfg {
		runner := *e
		runner.cfg = plan.Config
		return runner.prepareResponsesRequestTo(ctx, auth, req, opts, stream, to, nodes...)
	}
	req, caps := helps.BindXAIRequestCapabilities(req, auth, e.cfg, nodes...)
	helps.NoteXAICapabilities(ctx, caps)
	baseModel := thinking.ParseSuffix(req.Model).ModelName
	from := opts.SourceFormat
	responseFormat := cliproxyexecutor.ResponseFormatOrSource(opts)
	multiAgentResponse := helps.CodexPlaintextResponsePolicy(ctx, opts.Headers, e.cfg, responseFormat)
	originalPayloadSource := req.Payload
	if len(opts.OriginalRequest) > 0 {
		originalPayloadSource = opts.OriginalRequest
	}
	originalPayload := bytes.Clone(originalPayloadSource)
	// xAI shares the Responses wire format but cannot consume Codex agent ciphertext.
	originalPayload, errNormalize := helps.NormalizeCodexMultiAgentRequest(ctx, opts.Headers, e.cfg, from, sdktranslator.FromString(e.Identifier()), originalPayload)
	if errNormalize != nil {
		return nil, errNormalize
	}
	requestPayload, errNormalize := helps.NormalizeCodexMultiAgentRequest(ctx, opts.Headers, e.cfg, from, sdktranslator.FromString(e.Identifier()), req.Payload)
	if errNormalize != nil {
		return nil, errNormalize
	}
	originalTranslated := helps.TranslateRequestWithAPIKeyModelCompatibility(from, to, baseModel, originalPayload, stream, helps.APIKeyModelIsCompat(req))
	body := helps.TranslateRequestWithAPIKeyModelCompatibility(from, to, baseModel, bytes.Clone(requestPayload), stream, helps.APIKeyModelIsCompat(req))
	var requestDefaults map[string]any
	if e.cfg != nil {
		requestDefaults = e.cfg.XAI.RequestDefaults
	}
	if !gjson.GetBytes(originalPayload, "include").Exists() {
		body = removeXAIEncryptedReasoningInclude(body)
		originalTranslated = removeXAIEncryptedReasoningInclude(originalTranslated)
		if include := gjson.GetBytes(originalTranslated, "include"); include.IsArray() && len(include.Array()) == 0 {
			originalTranslated, _ = sjson.DeleteBytes(originalTranslated, "include")
		}
		if include := gjson.GetBytes(body, "include"); include.IsArray() && len(include.Array()) == 0 {
			body, _ = sjson.DeleteBytes(body, "include")
		}
	}
	body = helps.ApplyXAIRequestParameters(body, originalPayload, requestDefaults, from.String())
	originalTranslated = helps.ApplyXAIRequestParameters(originalTranslated, originalPayload, nil, from.String())

	var err error
	body, err = caps.ApplyThinking(body, req, opts, from.String(), to.String())
	if err != nil {
		return nil, err
	}

	requestedModel := helps.PayloadRequestedModel(opts, req.Model)
	requestPath := helps.PayloadRequestPath(opts)
	if e.cfg != nil {
		body = helps.InjectXAISearchTools(body, e.cfg.XAI.InjectWebSearch, e.cfg.XAI.InjectXSearch)
	}
	body = helps.ApplyPayloadConfigWithRequest(e.cfg, baseModel, to.String(), from.String(), "", body, originalTranslated, requestedModel, requestPath, opts.Headers)
	body, _ = sjson.SetBytes(body, "model", baseModel)
	body, _ = sjson.SetBytes(body, "stream", stream)
	body, _ = sjson.DeleteBytes(body, "previous_response_id")
	body, _ = sjson.DeleteBytes(body, "prompt_cache_retention")
	body, _ = sjson.DeleteBytes(body, "stream_options")
	beforeToolNormalization := helps.PromoteXAIAdditionalTools(body)
	beforeToolNormalization, webSearchAlias := helps.AliasXAIClientWebSearch(beforeToolNormalization, beforeToolNormalization)
	imagePolicy := "remove"
	if e.cfg != nil && e.cfg.XAI.ImageGenerationToolPolicy != "" {
		imagePolicy = e.cfg.XAI.ImageGenerationToolPolicy
	}
	if helps.XAIHasImageGenerationTool(beforeToolNormalization) {
		if imagePolicy == "error" {
			return nil, statusErr{code: http.StatusBadRequest, skipAuthResult: true, msg: "xai image_generation tool is disabled by policy"}
		}
		if imagePolicy == "allow" && !helps.XAISupportsNativeImageGeneration(baseModel) {
			return nil, statusErr{code: http.StatusBadRequest, skipAuthResult: true, msg: "xai image_generation tool requires a supported Grok 4.6+ model"}
		}
	}
	body = normalizeXAITools(beforeToolNormalization, imagePolicy == "allow")
	body, err = helps.NormalizeXAIAllowedTools(body, beforeToolNormalization)
	if err != nil {
		return nil, statusErr{code: http.StatusBadRequest, skipAuthResult: true, msg: err.Error()}
	}
	body = helps.NormalizeXAIImageToolChoice(body)
	body = normalizeXAIToolChoiceForTools(body)
	body, toolFold, err := helps.FoldXAITools(body, beforeToolNormalization)
	if err != nil {
		return nil, statusErr{code: http.StatusBadRequest, skipAuthResult: true, msg: err.Error()}
	}
	var replayScope xaiReasoningReplayScope
	replayAuthID := ""
	if auth != nil {
		replayAuthID = auth.ID
	}
	replayNamespace := helps.ReasoningReplayNamespace(ctx, e.Identifier(), replayAuthID, auth.RuntimeInstanceID())
	body, replayScope, err = applyXAIReasoningReplayCacheRequired(cache.WithConversations(ctx, e.conversations), replayNamespace, from, req, opts, body)
	if err != nil {
		return nil, err
	}
	body = normalizeXAIInputReasoningItems(body)
	body = sanitizeXAIInputEncryptedContent(body)
	body = normalizeCodexInstructions(body)
	if caps.ThinkingKnown && caps.Thinking == nil {
		body, _ = sjson.DeleteBytes(body, "reasoning.effort")
	}
	body = sanitizeXAIResponsesBody(auth, body, baseModel, req)

	sessionID, errSession := e.resolveComposerSessionID(ctx, req, opts, baseModel)
	if errSession != nil {
		return nil, errSession
	}
	if sessionID != "" {
		body, _ = sjson.SetBytes(body, "prompt_cache_key", sessionID)
	}
	var identity helps.XAIIdentityProjection
	if plan := helps.XAIPlanFromOptions(opts); plan != nil {
		headers := make(http.Header)
		helps.ApplyXAIResourceHeaders(&http.Request{Header: headers}, auth, e.cfg)
		body, identity, err = plan.Project(auth, body, headers, sessionID)
		if err != nil {
			return nil, err
		}
	}

	return &xaiPreparedRequest{
		capabilities:    caps,
		outputPolicy:    helps.NewXAIResponsesOutputPolicy(originalPayload, body, responseFormat, multiAgentResponse, toolFold).WithClientWebSearchAlias(webSearchAlias),
		baseModel:       baseModel,
		from:            from,
		responseFormat:  responseFormat,
		to:              to,
		originalPayload: originalPayload,
		body:            body,
		sessionID:       sessionID,
		replayScope:     replayScope,
		identity:        identity,
	}, nil
}

func (e *XAIExecutor) applyPreparedXAIHeaders(ctx context.Context, auth *cliproxyauth.Auth, headers http.Header, prepared *xaiPreparedRequest, opts cliproxyexecutor.Options) {
	plan := helps.XAIPlanFromOptions(opts)
	if plan != nil {
		helps.ApplyXAIDynamicHeaders(headers, auth, plan.Config, plan.ClientHeaders, plan.Basis)
	}
	if prepared.baseModel != "" {
		headers.Set("x-grok-model-override", prepared.baseModel)
	}
	prepared.identity.ApplyHeaders(headers)
	helps.NoteXAIConfiguredHeaderSources(ctx, e.cfg, auth, headers)
	helps.NoteXAIHeaderSources(ctx, "model-route", "x-grok-model-override")
	if plan != nil && plan.Config.XAI.IdentityEnabled() {
		for _, name := range []string{"x-grok-session-id", "x-grok-conv-id", "x-grok-agent-id", "x-grok-req-id", "x-grok-turn-idx", "x-grok-transient-retry"} {
			if headers.Get(name) != "" {
				source := "identity-policy"
				if plan.Config.XAI.PassthroughClientIdentity && opts.Headers.Get(name) != "" && headers.Get(name) == opts.Headers.Get(name) {
					source = "client-passthrough"
				}
				helps.NoteXAIHeaderSources(ctx, source, name)
			}
		}
	}
	if plan == nil || !plan.Config.XAI.IdentityEnabled() {
		return
	}
	attempt := plan.ApplyAttemptHeader(headers)
	if log.IsLevelEnabled(log.InfoLevel) {
		name, authIndex := "", ""
		if auth != nil {
			authIndex = auth.Index
			name = auth.FileName
			if name == "" {
				name = auth.Label
			}
			if name == "" {
				name = auth.ID
			}
		}
		helps.LogWithRequestID(ctx).WithFields(log.Fields{
			"provider": "xai", "auth_name": filepath.Base(name), "auth_index": authIndex, "model": prepared.baseModel,
			"stage": "identity", "request_attempt": attempt + 1,
			"client_model":            helps.PayloadRequestedModel(opts, prepared.baseModel),
			"upstream_request_digest": helps.XAIIdentityDigest(prepared.identity.Request),
			"identity_source":         prepared.identity.Source, "identity_slot": prepared.identity.Slot + 1,
			"session_digest":   helps.XAIIdentityDigest(prepared.identity.Session),
			"cache_key_digest": helps.XAIIdentityDigest(prepared.identity.CacheKey), "attempt": attempt,
		}).Infof("Grok request identity prepared model=%q client_model=%q identity_source=%s identity_slot=%d retry=%d session_digest=%s cache_key_digest=%s request_digest=%s",
			prepared.baseModel, helps.PayloadRequestedModel(opts, prepared.baseModel), prepared.identity.Source, prepared.identity.Slot+1, attempt,
			helps.XAIIdentityDigest(prepared.identity.Session), helps.XAIIdentityDigest(prepared.identity.CacheKey), helps.XAIIdentityDigest(prepared.identity.Request))
	}
}

func (e *XAIExecutor) applyXAIMediaIdentity(ctx context.Context, auth *cliproxyauth.Auth, headers http.Header, model string, opts cliproxyexecutor.Options) error {
	baseModel := thinking.ParseSuffix(model).ModelName
	if baseModel != "" {
		headers.Set("x-grok-model-override", baseModel)
	}
	if plan := helps.XAIPlanFromOptions(opts); plan != nil && (plan.Config.XAI.IdentityEnabled() || plan.Config.XAI.DynamicHeaders) {
		// Media endpoints accept identity headers but not Responses cache fields.
		_, identity, err := plan.Project(auth, []byte(`{}`), headers, "")
		if err != nil {
			return err
		}
		e.applyPreparedXAIHeaders(ctx, auth, headers, &xaiPreparedRequest{baseModel: baseModel, identity: identity}, opts)
	}
	return nil
}

func (e *XAIExecutor) recordXAIRequest(ctx context.Context, auth *cliproxyauth.Auth, url, method string, headers http.Header, body []byte) {
	var authID, authLabel, authType, authValue string
	if auth != nil {
		authID = auth.ID
		authLabel = auth.Label
		authType, authValue = auth.AccountInfo()
	}
	helps.RecordAPIRequest(ctx, e.cfg, helps.UpstreamRequestLog{
		URL:       url,
		Method:    method,
		Headers:   headers,
		Body:      body,
		Provider:  e.Identifier(),
		AuthID:    authID,
		AuthLabel: authLabel,
		AuthType:  authType,
		AuthValue: authValue,
	})
}

func xaiCreds(auth *cliproxyauth.Auth) (token, baseURL string) {
	if auth == nil {
		return "", ""
	}
	if auth.Attributes != nil {
		token = strings.TrimSpace(auth.Attributes["api_key"])
		baseURL = strings.TrimSpace(auth.Attributes["base_url"])
	}
	if auth.Metadata != nil {
		if token == "" {
			token = xaiMetadataString(auth.Metadata, "access_token")
		}
		if baseURL == "" {
			baseURL = xaiMetadataString(auth.Metadata, "base_url")
		}
	}
	return token, baseURL
}

// xaiChatBaseURL resolves an explicit credential base_url before the global
// default. Compact and websocket transports use XAIAPIOnlyBaseURL because the
// CLI gateway does not support those endpoints.
func xaiChatBaseURL(auth *cliproxyauth.Auth, cfg *config.Config) string {
	return helps.ResolveXAIUpstream(auth, cfg).BaseURL
}

func xaiModelBaseURL(auth *cliproxyauth.Auth, cfg *config.Config, model string) (string, error) {
	upstream, err := helps.ResolveXAIModelUpstream(auth, cfg, model)
	if err != nil {
		return "", statusErr{code: http.StatusBadRequest, msg: err.Error()}
	}
	return upstream.BaseURL, nil
}

// XAIModelsURL preserves the legacy single-source default. Multi-source
// directory refresh uses helps.XAICatalogEndpoints.
func XAIModelsURL(auth *cliproxyauth.Auth, cfg *config.Config) string {
	return strings.TrimRight(xaiChatBaseURL(auth, cfg), "/") + "/models"
}

func applyXAIHeaders(r *http.Request, auth *cliproxyauth.Auth, token string, stream bool, sessionID string, configs ...*config.Config) {
	applyXAIDefaultHeaders(r, token, stream, sessionID)
	var cfg *config.Config
	if len(configs) > 0 {
		cfg = configs[0]
	}
	helps.ApplyXAIResourceHeaders(r, auth, cfg)
}

func applyXAIDefaultHeaders(r *http.Request, token string, stream bool, sessionID string) {
	r.Header.Set("Content-Type", "application/json")
	if strings.TrimSpace(token) != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	if stream {
		r.Header.Set("Accept", "text/event-stream")
	} else {
		r.Header.Set("Accept", "application/json")
	}
	r.Header.Set("Connection", "Keep-Alive")
	if sessionID != "" {
		r.Header.Set("x-grok-conv-id", sessionID)
	}
}

func applyXAICustomHeaders(r *http.Request, auth *cliproxyauth.Auth) {
	var attrs map[string]string
	if auth != nil {
		attrs = auth.Attributes
	}
	util.ApplyCustomHeadersFromAttrs(r, attrs)
}

// applyXAIChatHeaders selects CLI compatibility headers from the actual URL.
func applyXAIChatHeaders(r *http.Request, auth *cliproxyauth.Auth, token string, stream bool, sessionID string, configs ...*config.Config) {
	applyXAIHeaders(r, auth, token, stream, sessionID, configs...)
}

func (e *XAIExecutor) resolveComposerSessionID(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, baseModel string) (string, error) {
	if sessionID := xaiExecutionSessionID(req, opts); sessionID != "" {
		return sessionID, nil
	}
	if !xaiRequiresIsolatedConversation(baseModel) {
		return "", nil
	}
	if sessionID := xaiClaudeCodeSessionID(req.Payload, opts.Headers); sessionID != "" {
		return e.clients.ComposerSessionID(ctx, req, opts, baseModel, sessionID), nil
	}
	return uuid.NewString(), nil
}

func xaiClaudeCodeSessionID(payload []byte, headers http.Header) string {
	if headers != nil {
		if sessionID := strings.TrimSpace(headers.Get("X-Claude-Code-Session-Id")); sessionID != "" {
			return sessionID
		}
	}
	userID := strings.TrimSpace(gjson.GetBytes(payload, "metadata.user_id").String())
	if userID == "" {
		return ""
	}
	if strings.HasPrefix(userID, "{") {
		return strings.TrimSpace(gjson.Get(userID, "session_id").String())
	}
	if index := strings.LastIndex(userID, "_session_"); index >= 0 {
		return strings.TrimSpace(userID[index+len("_session_"):])
	}
	return ""
}

func xaiExecutionSessionID(req cliproxyexecutor.Request, opts cliproxyexecutor.Options) string {
	if value := xaiMetadataString(opts.Metadata, cliproxyexecutor.ExecutionSessionMetadataKey); value != "" {
		return value
	}
	if value := xaiMetadataString(req.Metadata, cliproxyexecutor.ExecutionSessionMetadataKey); value != "" {
		return value
	}
	if promptCacheKey := gjson.GetBytes(req.Payload, "prompt_cache_key"); promptCacheKey.Exists() {
		return strings.TrimSpace(promptCacheKey.String())
	}
	return ""
}

func xaiRequiresIsolatedConversation(model string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(model)), xaiComposerModelPrefix)
}

func xaiImageEndpointPath(opts cliproxyexecutor.Options) string {
	if opts.SourceFormat.String() != xaiImageHandlerType {
		return ""
	}

	path := xaiMetadataString(opts.Metadata, cliproxyexecutor.RequestPathMetadataKey)
	if strings.HasSuffix(path, "/images/edits") {
		return xaiImagesEditsPath
	}
	if strings.HasSuffix(path, "/images/generations") {
		return xaiImagesGenerationsPath
	}
	return xaiDefaultImageEndpointPath
}

func xaiIsVideoRequest(opts cliproxyexecutor.Options) bool {
	return opts.SourceFormat.String() == xaiVideoHandlerType
}

func xaiVideoEndpointPath(opts cliproxyexecutor.Options) string {
	if !xaiIsVideoRequest(opts) {
		return ""
	}
	path := xaiMetadataString(opts.Metadata, cliproxyexecutor.RequestPathMetadataKey)
	if strings.HasSuffix(path, "/videos/edits") {
		return xaiVideosEditsPath
	}
	if strings.HasSuffix(path, "/videos/extensions") {
		return xaiVideosExtensionsPath
	}
	if strings.HasSuffix(path, "/videos/generations") {
		return xaiVideosGenerationsPath
	}
	return ""
}

func xaiMetadataString(meta map[string]any, key string) string {
	if len(meta) == 0 || key == "" {
		return ""
	}
	value, ok := meta[key]
	if !ok || value == nil {
		return ""
	}
	switch typed := value.(type) {
	case string:
		return strings.TrimSpace(typed)
	case fmt.Stringer:
		return strings.TrimSpace(typed.String())
	default:
		return strings.TrimSpace(fmt.Sprint(typed))
	}
}
