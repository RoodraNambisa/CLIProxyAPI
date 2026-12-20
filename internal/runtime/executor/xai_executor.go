package executor

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	xaiauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/xai"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

var (
	xaiDataTag  = []byte("data:")
	xaiEventTag = []byte("event:")
)

type xaiRuntimeExecutionBody struct {
	io.ReadCloser
	release func() bool
}

func (b *xaiRuntimeExecutionBody) Read(p []byte) (int, error) {
	n, errRead := b.ReadCloser.Read(p)
	if errRead != nil && !errors.Is(errRead, io.EOF) && b.release != nil {
		if b.release() {
			return n, errXAIWebsocketSessionTerminated
		}
	}
	return n, errRead
}

func (b *xaiRuntimeExecutionBody) Close() (err error) {
	defer func() {
		if b.release != nil {
			b.release()
		}
	}()
	return b.ReadCloser.Close()
}

const (
	xaiImageHandlerType        = "openai-image"
	xaiVideoHandlerType        = "openai-video"
	xaiCustomToolType          = "custom"
	xaiFunctionToolType        = "function"
	xaiImageGenerationToolType = "image_generation"
	xaiNamespaceToolType       = "namespace"
	xaiToolSearchType          = "tool_search"
	xaiWebSearchToolType       = "web_search"
	// Codex Desktop injects codex_app.automation_update with a large oneOf+$ref
	// schema. xAI's free/build Responses path accepts the HTTP request but never
	// emits SSE when that schema is present, so Desktop hangs on "thinking".
	xaiCodexAppNamespaceName    = "codex_app"
	xaiAutomationUpdateToolName = "automation_update"
	// Permissive placeholder schema: keeps the tool callable without the hang.
	xaiSafeFunctionParameters   = `{"type":"object","properties":{},"additionalProperties":true}`
	xaiImagesGenerationsPath    = "/images/generations"
	xaiImagesEditsPath          = "/images/edits"
	xaiDefaultImageEndpointPath = xaiImagesGenerationsPath
	xaiVideosGenerationsPath    = "/videos/generations"
	xaiVideosEditsPath          = "/videos/edits"
	xaiVideosExtensionsPath     = "/videos/extensions"
	xaiVideosPath               = "/videos"
	xaiIdempotencyKeyMetaKey    = "idempotency_key"
	xaiComposerModelPrefix      = "grok-composer-"
	xaiTokenAuthHeader          = "X-XAI-Token-Auth"
	xaiTokenAuthValue           = "xai-grok-cli"
	xaiClientVersionHeader      = "x-grok-client-version"
	// Keep in sync with the current Grok CLI client version that chat-proxy expects.
	xaiClientVersionValue = helps.XAIClientVersion
)

// XAIExecutor is a stateless executor for xAI Grok's Responses API.
type XAIExecutor struct {
	cfg *config.Config
}

// NewXAIExecutor creates a new xAI executor.
func NewXAIExecutor(cfg *config.Config) *XAIExecutor {
	return &XAIExecutor{cfg: cfg}
}

// PreviewHeaders runs the normal request composer without acquiring credentials
// or issuing network requests. Its identity seed belongs only to this copy.
func (e *XAIExecutor) PreviewHeaders(ctx context.Context, auth *cliproxyauth.Auth, input helps.XAIHeaderPreviewInput, resolved ...cliproxyexecutor.Request) (*helps.XAITransmission, error) {
	auth = auth.Clone()
	if auth.Metadata == nil {
		auth.Metadata = make(map[string]any)
	}
	auth.Metadata[helps.XAIIdentitySeedKey] = base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{0x5a}, 32))
	payload := []byte(input.RequestBody)
	format := sdktranslator.FormatOpenAIResponse
	if input.Protocol == "chat" {
		format = sdktranslator.FormatOpenAI
	}
	if len(payload) == 0 {
		payload = []byte(`{"input":"Preview only"}`)
		if input.Protocol == "chat" {
			payload = []byte(`{"messages":[{"role":"user","content":"Preview only"}]}`)
		}
	}
	req := cliproxyexecutor.Request{Model: input.Model, Payload: payload}
	requestedModel := input.Model
	if len(resolved) > 0 {
		req.Model = resolved[0].Model
		req.Metadata = resolved[0].Metadata
		input.Model = req.Model
	}
	opts := cliproxyexecutor.Options{SourceFormat: format, OriginalRequest: payload, Headers: input.ClientHeaders,
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: "preview-session",
			cliproxyexecutor.RequestedModelMetadataKey:   requestedModel,
		}}
	runner, scoped, err := e.requestExecutor(ctx, req, opts)
	if err != nil {
		return nil, err
	}
	token, _ := xaiCreds(auth)
	var out *http.Request
	stage := "http"
	urlSource := ""
	if input.Purpose == "device-login" || input.Purpose == "token-exchange" {
		endpoint := xaiauth.Issuer
		urlSource = "missing-source"
		if value, ok := auth.Metadata["token_endpoint"].(string); ok && value != "" {
			endpoint = value
			urlSource = "credential-config"
		}
		if input.Purpose == "device-login" {
			endpoint = xaiauth.Issuer
			urlSource = "missing-source"
			if value, ok := auth.Metadata["device_authorization_endpoint"].(string); ok && value != "" {
				endpoint = value
				urlSource = "credential-config"
			}
		}
		out, err = http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader("preview=true"))
		if err != nil {
			return nil, err
		}
		version := runner.cfg.XAI.HeaderDefaults.ClientVersion
		if version == "" {
			version = runner.cfg.XAI.ResolvedClientVersion
		}
		xaiauth.ApplyLoginHeaders(out, version, input.Purpose == "device-login")
		helps.NoteXAIHeaderMap(ctx, "login-protocol", out.Header)
		source := "version-cache"
		if runner.cfg.XAI.HeaderDefaults.ClientVersion != "" {
			source = "global-default"
		}
		helps.NoteXAIHeaderSources(ctx, source, "x-grok-client-version")
	} else if input.Purpose == "models" || input.Purpose == "quota" {
		address := XAIModelsURL(auth, runner.cfg)
		if input.Purpose == "quota" {
			address = "https://cli-chat-proxy.grok.com/v1/billing?format=credits"
		}
		out, err = http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
		if err != nil {
			return nil, err
		}
		out.Header.Set("Accept", "application/json")
		out.Header.Set("Authorization", "Bearer "+token)
		if err = runner.PrepareRequest(out, auth); err != nil {
			return nil, err
		}
	} else {
		route, errRoute := helps.ResolveXAIModelUpstream(auth, runner.cfg, input.Model)
		if errRoute != nil {
			return nil, errRoute
		}
		baseURL := route.BaseURL
		upstreamStream := input.Stream || !runner.usesDirectChat(scoped)
		var prepared *xaiPreparedRequest
		path := "/responses"
		if input.Protocol == "websocket" {
			baseURL, err = helps.XAIModelAPIOnlyBaseURL(auth, runner.cfg, input.Model)
			if err != nil {
				return nil, err
			}
			prepared, err = runner.prepareResponsesRequestTo(ctx, auth, req, scoped, true, sdktranslator.FormatCodex, baseURL)
			stage = "websocket_handshake"
		} else if runner.usesDirectChat(scoped) {
			prepared, err = runner.prepareChatRequest(ctx, auth, req, scoped, input.Stream)
			path = "/chat/completions"
		} else {
			prepared, err = runner.prepareResponsesRequest(ctx, auth, req, scoped, upstreamStream)
		}
		if err != nil {
			return nil, err
		}
		out, err = http.NewRequestWithContext(ctx, http.MethodPost, baseURL+path, bytes.NewReader(prepared.body))
		if err != nil {
			return nil, err
		}
		if stage == "websocket_handshake" {
			out.Header = applyXAIWebsocketRequestHeaders(ctx, out.URL.String(), http.Header{}, auth, token, prepared.sessionID, runner.cfg)
		} else {
			applyXAIChatHeaders(out, auth, token, upstreamStream, prepared.sessionID, runner.cfg)
		}
		runner.applyPreparedXAIHeaders(ctx, auth, out.Header, prepared, scoped)
		if stage == "websocket_handshake" {
			out.URL.Scheme = strings.Replace(out.URL.Scheme, "http", "ws", 1)
			out.Method = http.MethodGet
			out.Body = nil
			out.ContentLength = 0
			return helps.CaptureXAIWebsocketHandshake(ctx, out.URL.String(), out.Header, auth), nil
		}
	}
	helps.NoteXAIPreviewCompression(ctx, out, auth, runner.cfg)
	result := helps.EmitXAITransmission(ctx, out, auth, stage)
	result.URLSource = urlSource
	return result, nil
}

func (*XAIExecutor) DeferAuthRequestCommitUntilUpstream() bool { return true }

// Identifier returns the provider identifier.
func (e *XAIExecutor) Identifier() string {
	return "xai"
}

func (e *XAIExecutor) PrepareProviderRequest(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, operation cliproxyexecutor.RequestOperation) (any, error) {
	if operation == cliproxyexecutor.RequestOperationCount {
		cfg := &config.Config{}
		if e.cfg != nil {
			*cfg = *e.cfg
			cfg.XAI = e.cfg.XAI.Clone()
		}
		cfg.XAI.PassthroughClientIdentity, cfg.XAI.SpoofSessionIdentity = false, false
		cfg.XAI.SessionIdentityConvergence, cfg.XAI.IdentityConfuse = false, false
		return helps.NewXAIRequestPlan(ctx, cfg, req, opts)
	}
	return helps.NewXAIRequestPlan(ctx, e.cfg, req, opts)
}

func (e *XAIExecutor) ShouldPrepareRequestAuth(auth *cliproxyauth.Auth) bool {
	return e.cfg != nil && e.cfg.XAI.NeedsIdentitySeed() && len(helps.XAIIdentitySeed(auth)) == 0
}

func (e *XAIExecutor) PrepareRequestAuth(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	cfg := e.cfg
	if cfg == nil {
		cfg = &config.Config{}
	}
	return (&helps.XAIRequestPlan{Config: cfg}).PrepareRequestAuth(ctx, auth)
}

func (e *XAIExecutor) requestExecutor(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*XAIExecutor, cliproxyexecutor.Options, error) {
	plan := helps.XAIPlanFromOptions(opts)
	if plan == nil {
		var err error
		plan, err = helps.NewXAIRequestPlan(ctx, e.cfg, req, opts)
		if err != nil {
			return nil, opts, err
		}
		opts = cliproxyexecutor.WithProviderPreparedRequest(opts, "xai", plan)
	}
	runner := *e
	runner.cfg = plan.Config
	return &runner, opts, nil
}

// PrepareRequest injects xAI credentials into the outgoing HTTP request.
func (e *XAIExecutor) PrepareRequest(req *http.Request, auth *cliproxyauth.Auth) error {
	if req == nil {
		return nil
	}
	if req.Header == nil {
		req.Header = make(http.Header)
	}
	token, _ := xaiCreds(auth)
	if strings.TrimSpace(token) != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	helps.ApplyXAIResourceHeaders(req, auth, e.cfg)
	return nil
}

// HttpRequest injects xAI credentials into the request and executes it.
func (e *XAIExecutor) HttpRequest(ctx context.Context, auth *cliproxyauth.Auth, req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, fmt.Errorf("xai executor: request is nil")
	}
	if ctx == nil {
		ctx = req.Context()
	}
	httpReq := req.WithContext(ctx)
	if errPrepare := e.PrepareRequest(httpReq, auth); errPrepare != nil {
		return nil, errPrepare
	}
	httpClient := helps.NewProxyAwareHTTPClient(ctx, e.cfg, auth, 0)
	return executeXAIHTTPRequest(httpClient, httpReq, auth, cliproxyexecutor.Options{}, e.cfg)
}

func executeXAIHTTPRequest(httpClient *http.Client, req *http.Request, auth *cliproxyauth.Auth, opts cliproxyexecutor.Options, configurations ...*config.Config) (*http.Response, error) {
	if req == nil {
		return nil, fmt.Errorf("xai executor: request is nil")
	}
	if host := req.Header.Get("Host"); host != "" {
		req.Host = host
	}
	if selectedAuthInstanceRetired(opts) {
		return nil, errXAIWebsocketSessionTerminated
	}
	runtimeCtx, releaseExecution, active := auth.BeginRuntimeExecution(req.Context())
	if !active {
		return nil, errXAIWebsocketSessionTerminated
	}
	upstreamReq := req.WithContext(runtimeCtx)
	var cfg *config.Config
	if len(configurations) > 0 {
		cfg = configurations[0]
	}
	originalReq := upstreamReq
	upstreamReq = helps.PrepareXAICompressedRequest(runtimeCtx, httpClient, upstreamReq, auth, cfg)
	if upstreamReq != originalReq {
		httpClient = helps.XAICompressedHTTPClient(httpClient, originalReq)
		if originalReq.Body != nil {
			if errClose := originalReq.Body.Close(); errClose != nil {
				log.WithError(errClose).Debug("close Grok uncompressed request body")
			}
		}
	}
	httpClient = helps.XAIObserveHTTPClient(runtimeCtx, httpClient, auth)
	resp, errRequest := helps.DoUpstreamHTTPRequest(httpClient, upstreamReq)
	if errRequest != nil || resp == nil || resp.Body == nil {
		if releaseExecution() {
			return nil, errXAIWebsocketSessionTerminated
		}
		return resp, errRequest
	}
	resp.Body = &xaiRuntimeExecutionBody{ReadCloser: resp.Body, release: releaseExecution}
	return resp, nil
}

func (e *XAIExecutor) Execute(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (resp cliproxyexecutor.Response, err error) {
	runner, scoped, errPrepare := e.requestExecutor(ctx, req, opts)
	if errPrepare != nil {
		return resp, errPrepare
	}
	return runner.executeWithPolicy(ctx, auth, req, scoped)
}

func (e *XAIExecutor) executeWithPolicy(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (resp cliproxyexecutor.Response, err error) {
	if selectedAuthInstanceRetired(opts) {
		return resp, errXAIWebsocketSessionTerminated
	}
	if opts.SourceFormat.String() == "openai-speech" {
		return e.executeSpeech(ctx, auth, req, opts)
	}
	if helps.IsXAISpeechModel(req.Model) {
		return resp, statusErr{code: http.StatusBadRequest, skipAuthResult: true, msg: "Grok speech models require /v1/audio/speech"}
	}
	if opts.Alt == "responses/compact" {
		return e.executeCompact(ctx, auth, req, opts)
	}
	if endpointPath := xaiImageEndpointPath(opts); endpointPath != "" {
		return e.executeImages(ctx, auth, req, opts, endpointPath)
	}
	if xaiIsVideoRequest(opts) {
		return e.executeVideos(ctx, auth, req, opts)
	}
	if e.usesDirectChat(opts) {
		return e.executeChat(ctx, auth, req, opts)
	}

	token, _ := xaiCreds(auth)
	baseURL, err := xaiModelBaseURL(auth, e.cfg, req.Model)
	if err != nil {
		return resp, err
	}

	prepared, err := e.prepareResponsesRequest(ctx, auth, req, opts, true)
	if err != nil {
		return resp, err
	}

	reporter := helps.NewExecutorUsageReporter(ctx, e, prepared.baseModel, auth)
	defer reporter.TrackFailure(ctx, &err)
	reporter.SetRequestServiceTierFromPayload(prepared.body)

	url := strings.TrimSuffix(baseURL, "/") + "/responses"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(prepared.body))
	if err != nil {
		return resp, err
	}
	applyXAIChatHeaders(httpReq, auth, token, true, prepared.sessionID, e.cfg)
	httpReq.Header.Set("x-grok-model-override", prepared.baseModel)
	e.applyPreparedXAIHeaders(ctx, auth, httpReq.Header, prepared, opts)
	e.recordXAIRequest(ctx, auth, url, httpReq.Method, httpReq.Header.Clone(), prepared.body)

	httpClient := helps.NewProxyAwareHTTPClient(ctx, e.cfg, auth, 0)
	httpClient = reporter.TrackHTTPClient(httpClient)
	httpResp, err := executeXAIHTTPRequest(httpClient, httpReq, auth, opts, e.cfg)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return resp, err
	}
	defer func() {
		if errClose := httpResp.Body.Close(); errClose != nil {
			log.Errorf("xai executor: close response body error: %v", errClose)
		}
	}()
	helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		data, errRead := io.ReadAll(httpResp.Body)
		if errRead != nil {
			helps.RecordAPIResponseError(ctx, e.cfg, errRead)
			return resp, errRead
		}
		helps.AppendAPIResponseChunk(ctx, e.cfg, data)
		helps.LogWithRequestID(ctx).Debugf("request error, error status: %d, error message: %s", httpResp.StatusCode, helps.SummarizeErrorBody(httpResp.Header.Get("Content-Type"), data))
		clearXAIReasoningReplayOnInvalidSignature(ctx, prepared.replayScope, httpResp.StatusCode, data)
		return resp, xaiStatusErrFromResponse(httpResp.StatusCode, data, httpResp.Header, time.Now())
	}

	data, err := io.ReadAll(httpResp.Body)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return resp, err
	}
	helps.AppendAPIResponseChunk(ctx, e.cfg, data)

	outputItemsByIndex := make(map[int64][]byte)
	var outputItemsFallback [][]byte
	for _, line := range bytes.Split(data, []byte("\n")) {
		if !bytes.HasPrefix(line, xaiDataTag) {
			continue
		}
		eventData := xaiNormalizeResponseDone(xaiNormalizeReasoningSummaryData(bytes.TrimSpace(line[len(xaiDataTag):])))
		reporter.ObserveResponseMetadata(eventData)
		if terminalErr, ok := xaiTerminalStreamError(eventData); ok {
			clearXAIReasoningReplayOnInvalidSignature(ctx, prepared.replayScope, terminalErr.code, eventData)
			return resp, terminalErr
		}
		switch gjson.GetBytes(eventData, "type").String() {
		case "response.output_item.done":
			xaiCollectOutputItemDone(eventData, outputItemsByIndex, &outputItemsFallback)
		case "response.completed":
			if detail, ok := helps.ParseCodexUsage(eventData); ok {
				reporter.Publish(ctx, detail)
			}
			completedData := xaiPatchCompletedOutput(eventData, outputItemsByIndex, outputItemsFallback)
			completedData = xaiNormalizeReasoningSummaryData(completedData)
			cacheXAIReasoningReplayFromCompleted(ctx, prepared.replayScope, completedData)
			var param any
			out := prepared.outputPolicy.TranslateNonStream(ctx, prepared.to, prepared.responseFormat, req.Model, prepared.originalPayload, prepared.body, completedData, &param)
			return cliproxyexecutor.Response{Payload: out, Headers: httpResp.Header.Clone()}, nil
		}
	}

	return resp, statusErr{code: http.StatusRequestTimeout, msg: "xai stream error: stream disconnected before response.completed"}
}

func xaiNormalizeResponseDone(payload []byte) []byte {
	if gjson.GetBytes(payload, "type").String() != "response.done" {
		return payload
	}
	normalized, errSet := sjson.SetBytes(payload, "type", "response.completed")
	if errSet != nil {
		return payload
	}
	return normalized
}

func (e *XAIExecutor) executeCompact(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (resp cliproxyexecutor.Response, err error) {
	prepared, data, headers, errCompact := e.executeCompactRequest(ctx, auth, req, opts)
	if errCompact != nil {
		return resp, errCompact
	}

	var param any
	out := prepared.outputPolicy.TranslateNonStream(ctx, prepared.to, prepared.responseFormat, req.Model, prepared.originalPayload, prepared.body, data, &param)
	return cliproxyexecutor.Response{Payload: out, Headers: headers}, nil
}

func (e *XAIExecutor) executeCompactRequest(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*xaiPreparedRequest, []byte, http.Header, error) {
	token, _ := xaiCreds(auth)
	baseURL, err := helps.XAIModelAPIOnlyBaseURL(auth, e.cfg, req.Model)
	if err != nil {
		return nil, nil, nil, statusErr{code: http.StatusBadRequest, msg: err.Error()}
	}

	prepared, err := e.prepareResponsesRequestTo(ctx, auth, req, opts, false, sdktranslator.FormatOpenAIResponse, baseURL)
	if err != nil {
		return nil, nil, nil, err
	}
	prepared.body, _ = sjson.DeleteBytes(prepared.body, "stream")
	prepared.body, _ = sjson.DeleteBytes(prepared.body, "tools")
	prepared.body = normalizeXAIToolChoiceForTools(prepared.body)
	for _, field := range []string{"max_output_tokens", "temperature", "top_p", "top_k", "stop"} {
		prepared.body, _ = sjson.DeleteBytes(prepared.body, field)
	}
	prepared.body = xaiRemoveInputItemsByType(prepared.body, "compaction_trigger")
	if previous := strings.TrimSpace(gjson.GetBytes(req.Payload, "previous_response_id").String()); previous != "" {
		prepared.body, _ = sjson.SetBytes(prepared.body, "previous_response_id", previous)
	}

	reporter := helps.NewExecutorUsageReporter(ctx, e, prepared.baseModel, auth)
	defer reporter.TrackFailure(ctx, &err)
	reporter.SetRequestServiceTierFromPayload(prepared.body)

	requestURL := strings.TrimSuffix(baseURL, "/") + "/responses/compact"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, requestURL, bytes.NewReader(prepared.body))
	if err != nil {
		return nil, nil, nil, err
	}
	applyXAIChatHeaders(httpReq, auth, token, false, prepared.sessionID, e.cfg)
	httpReq.Header.Set("x-grok-model-override", prepared.baseModel)
	e.applyPreparedXAIHeaders(ctx, auth, httpReq.Header, prepared, opts)
	e.recordXAIRequest(ctx, auth, requestURL, httpReq.Method, httpReq.Header.Clone(), prepared.body)

	httpClient := helps.NewProxyAwareHTTPClient(ctx, e.cfg, auth, 0)
	httpClient = reporter.TrackHTTPClient(httpClient)
	httpResp, err := executeXAIHTTPRequest(httpClient, httpReq, auth, opts, e.cfg)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return nil, nil, nil, err
	}
	defer func() {
		if errClose := httpResp.Body.Close(); errClose != nil {
			log.Errorf("xai executor: close response body error: %v", errClose)
		}
	}()
	helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())

	data, err := io.ReadAll(httpResp.Body)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return nil, nil, nil, err
	}
	helps.AppendAPIResponseChunk(ctx, e.cfg, data)

	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		helps.LogWithRequestID(ctx).Debugf("request error, error status: %d, error message: %s", httpResp.StatusCode, helps.SummarizeErrorBody(httpResp.Header.Get("Content-Type"), data))
		err = xaiStatusErrFromResponse(httpResp.StatusCode, data, httpResp.Header, time.Now())
		return nil, nil, nil, err
	}

	reporter.Publish(ctx, helps.ParseOpenAIUsage(data))
	reporter.EnsurePublished(ctx)
	return prepared, data, httpResp.Header.Clone(), nil
}

func (e *XAIExecutor) executeCompactionTriggerStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	prepared, data, headers, err := e.executeCompactRequest(ctx, auth, req, opts)
	if err != nil {
		return nil, err
	}

	headers = headers.Clone()
	if headers == nil {
		headers = make(http.Header)
	}
	headers.Set("Content-Type", "text/event-stream")

	chunks := xaiBuildCompactionTriggerStreamChunks(prepared, data)
	markerEnabled := metadataBool(opts.Metadata, cliproxyexecutor.StreamTerminalMarkerMetadataKey)
	bufferSize := len(chunks)
	if markerEnabled {
		bufferSize++
	}
	out := make(chan cliproxyexecutor.StreamChunk, bufferSize)
	for _, chunk := range chunks {
		out <- cliproxyexecutor.StreamChunk{Payload: chunk}
	}
	if markerEnabled {
		out <- cliproxyexecutor.SuccessfulStreamTerminalChunk()
	}
	close(out)
	return &cliproxyexecutor.StreamResult{Headers: headers, Chunks: out}, nil
}

func xaiInputHasItemType(body []byte, itemType string) bool {
	input := gjson.GetBytes(body, "input")
	if !input.IsArray() {
		return false
	}
	for _, item := range input.Array() {
		if item.Get("type").String() == itemType {
			return true
		}
	}
	return false
}

func xaiRemoveInputItemsByType(body []byte, itemType string) []byte {
	input := gjson.GetBytes(body, "input")
	if !input.IsArray() {
		return body
	}

	var buf bytes.Buffer
	buf.WriteByte('[')
	kept := 0
	for _, item := range input.Array() {
		if item.Get("type").String() == itemType {
			continue
		}
		if kept > 0 {
			buf.WriteByte(',')
		}
		buf.WriteString(item.Raw)
		kept++
	}
	buf.WriteByte(']')

	updated, err := sjson.SetRawBytes(body, "input", buf.Bytes())
	if err != nil {
		return body
	}
	return updated
}

func xaiBuildCompactionTriggerStreamChunks(prepared *xaiPreparedRequest, compactData []byte) [][]byte {
	responseID := xaiCompactionResponseID(compactData)
	now := time.Now().Unix()
	createdAt := gjson.GetBytes(compactData, "created_at").Int()
	if createdAt == 0 {
		createdAt = now
	}
	completedAt := gjson.GetBytes(compactData, "completed_at").Int()
	if completedAt == 0 {
		completedAt = now
	}

	item := xaiCompactionOutputItem(compactData, responseID)
	output := make([]byte, 0, len(item)+2)
	output = append(output, '[')
	output = append(output, item...)
	output = append(output, ']')

	createdResponse := xaiBuildCompactionBaseResponse(prepared, compactData, responseID, createdAt, "in_progress")
	inProgressResponse := xaiBuildCompactionBaseResponse(prepared, compactData, responseID, createdAt, "in_progress")
	completedResponse := xaiBuildCompactionBaseResponse(prepared, compactData, responseID, createdAt, "completed")
	completedResponse, _ = sjson.SetBytes(completedResponse, "completed_at", completedAt)
	completedResponse, _ = sjson.SetRawBytes(completedResponse, "output", output)
	if usage := gjson.GetBytes(compactData, "usage"); usage.Exists() {
		completedResponse, _ = sjson.SetRawBytes(completedResponse, "usage", []byte(usage.Raw))
	}

	createdPayload := []byte(`{"type":"response.created","sequence_number":0}`)
	createdPayload, _ = sjson.SetRawBytes(createdPayload, "response", createdResponse)
	inProgressPayload := []byte(`{"type":"response.in_progress","sequence_number":1}`)
	inProgressPayload, _ = sjson.SetRawBytes(inProgressPayload, "response", inProgressResponse)
	addedPayload := []byte(`{"type":"response.output_item.added","sequence_number":2,"output_index":0}`)
	addedPayload, _ = sjson.SetRawBytes(addedPayload, "item", item)
	keepalivePayload := []byte(`{"type":"keepalive","sequence_number":3}`)
	donePayload := []byte(`{"type":"response.output_item.done","sequence_number":4,"output_index":0}`)
	donePayload, _ = sjson.SetRawBytes(donePayload, "item", item)
	completedPayload := []byte(`{"type":"response.completed","sequence_number":5}`)
	completedPayload, _ = sjson.SetRawBytes(completedPayload, "response", completedResponse)

	return [][]byte{
		xaiBuildSSEFrame("response.created", createdPayload),
		xaiBuildSSEFrame("response.in_progress", inProgressPayload),
		xaiBuildSSEFrame("response.output_item.added", addedPayload),
		xaiBuildSSEFrame("keepalive", keepalivePayload),
		xaiBuildSSEFrame("response.output_item.done", donePayload),
		xaiBuildSSEFrame("response.completed", completedPayload),
	}
}

func xaiBuildCompactionBaseResponse(prepared *xaiPreparedRequest, compactData []byte, responseID string, createdAt int64, status string) []byte {
	response := []byte(`{"id":"","object":"response","created_at":0,"status":"","background":false,"error":null,"incomplete_details":null,"output":[]}`)
	response, _ = sjson.SetBytes(response, "id", responseID)
	response, _ = sjson.SetBytes(response, "created_at", createdAt)
	response, _ = sjson.SetBytes(response, "status", status)
	if model := gjson.GetBytes(compactData, "model").String(); model != "" {
		response, _ = sjson.SetBytes(response, "model", model)
	} else if prepared != nil && prepared.baseModel != "" {
		response, _ = sjson.SetBytes(response, "model", prepared.baseModel)
	}

	if prepared == nil {
		return response
	}
	for _, field := range []string{
		"instructions",
		"max_output_tokens",
		"max_tool_calls",
		"parallel_tool_calls",
		"previous_response_id",
		"prompt_cache_key",
		"reasoning",
		"text",
		"tool_choice",
		"tools",
		"top_logprobs",
		"top_p",
		"truncation",
		"user",
		"metadata",
	} {
		if value := gjson.GetBytes(prepared.body, field); value.Exists() {
			response, _ = sjson.SetRawBytes(response, field, []byte(value.Raw))
		}
	}
	return response
}

func xaiCompactionOutputItem(compactData []byte, responseID string) []byte {
	itemResult := gjson.GetBytes(compactData, "output.0")
	item := []byte(`{"type":"compaction"}`)
	if itemResult.Exists() && itemResult.Type == gjson.JSON {
		item = []byte(itemResult.Raw)
	}
	if !gjson.GetBytes(item, "type").Exists() {
		item, _ = sjson.SetBytes(item, "type", "compaction")
	}
	if !gjson.GetBytes(item, "id").Exists() {
		item, _ = sjson.SetBytes(item, "id", xaiCompactionItemID(responseID))
	}
	return item
}

func xaiCompactionResponseID(compactData []byte) string {
	if responseID := strings.TrimSpace(gjson.GetBytes(compactData, "id").String()); responseID != "" {
		if strings.HasPrefix(responseID, "resp_") {
			return responseID
		}
		return "resp_" + strings.TrimPrefix(responseID, "cmp_")
	}
	return fmt.Sprintf("resp_xai_compaction_%d", time.Now().UnixNano())
}

func xaiCompactionItemID(responseID string) string {
	if suffix := strings.TrimPrefix(responseID, "resp_"); suffix != "" && suffix != responseID {
		return "cmp_" + suffix
	}
	return "cmp_" + responseID
}

func xaiBuildSSEFrame(eventName string, data []byte) []byte {
	out := make([]byte, 0, len(eventName)+len(data)+16)
	out = append(out, "event: "...)
	out = append(out, eventName...)
	out = append(out, '\n')
	out = append(out, "data: "...)
	out = append(out, data...)
	out = append(out, '\n', '\n')
	return out
}
