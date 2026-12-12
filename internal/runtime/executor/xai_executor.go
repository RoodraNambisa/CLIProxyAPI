package executor

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	xaiauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/xai"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/signature"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
	"github.com/tiktoken-go/tokenizer"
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
	reporter.SetTranslatedReasoningEffort(prepared.body, e.Identifier())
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
	reporter.SetTranslatedReasoningEffort(prepared.body, e.Identifier())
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

func (e *XAIExecutor) executeImages(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, endpointPath string) (resp cliproxyexecutor.Response, err error) {
	req, caps := helps.BindXAIRequestCapabilities(req, auth, e.cfg)
	helps.NoteXAICapabilities(ctx, caps)
	if errValidate := caps.ValidateImages(req.Payload); errValidate != nil {
		return resp, statusErr{code: 400, skipAuthResult: true, msg: errValidate.Error()}
	}
	if !caps.QualityKnown {
		req.Payload, _ = sjson.DeleteBytes(req.Payload, "quality")
	}
	if req.Model != "" {
		req.Payload, _ = sjson.SetBytes(req.Payload, "model", thinking.ParseSuffix(req.Model).ModelName)
	}
	token, _ := xaiCreds(auth)
	baseURL, err := xaiModelBaseURL(auth, e.cfg, req.Model)
	if err != nil {
		return resp, err
	}
	if endpointPath == "" {
		endpointPath = xaiDefaultImageEndpointPath
	}
	reporter := helps.NewExecutorUsageReporter(ctx, e, thinking.ParseSuffix(req.Model).ModelName, auth)
	defer reporter.TrackFailure(ctx, &err)
	reporter.SetRequestServiceTierFromPayload(req.Payload)

	url := strings.TrimSuffix(baseURL, "/") + endpointPath
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(req.Payload))
	if err != nil {
		return resp, err
	}
	applyXAIChatHeaders(httpReq, auth, token, false, "", e.cfg)
	if err = e.applyXAIMediaIdentity(ctx, auth, httpReq.Header, req.Model, opts); err != nil {
		return resp, err
	}
	e.recordXAIRequest(ctx, auth, url, httpReq.Method, httpReq.Header.Clone(), req.Payload)

	httpClient := helps.NewProxyAwareHTTPClient(ctx, e.cfg, auth, 0)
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

	data, err := io.ReadAll(httpResp.Body)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return resp, err
	}
	helps.AppendAPIResponseChunk(ctx, e.cfg, data)

	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		helps.LogWithRequestID(ctx).Debugf("request error, error status: %d, error message: %s", httpResp.StatusCode, helps.SummarizeErrorBody(httpResp.Header.Get("Content-Type"), data))
		return resp, xaiStatusErrFromResponse(httpResp.StatusCode, data, httpResp.Header, time.Now())
	}
	reporter.Publish(ctx, helps.ParseOpenAIUsage(data))
	reporter.EnsurePublished(ctx)

	return cliproxyexecutor.Response{Payload: data, Headers: httpResp.Header.Clone()}, nil
}

func (e *XAIExecutor) executeVideos(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (resp cliproxyexecutor.Response, err error) {
	if req.Model != "" {
		req.Payload, _ = sjson.SetBytes(req.Payload, "model", thinking.ParseSuffix(req.Model).ModelName)
	}
	token, _ := xaiCreds(auth)
	baseURL, err := xaiModelBaseURL(auth, e.cfg, req.Model)
	if err != nil {
		return resp, err
	}
	reporter := helps.NewExecutorUsageReporter(ctx, e, thinking.ParseSuffix(req.Model).ModelName, auth)
	defer reporter.TrackFailure(ctx, &err)
	reporter.SetRequestServiceTierFromPayload(req.Payload)

	method := http.MethodPost
	endpointPath := xaiVideosGenerationsPath
	var body io.Reader = bytes.NewReader(req.Payload)
	loggedBody := req.Payload

	switch path := xaiVideoEndpointPath(opts); path {
	case xaiVideosGenerationsPath, xaiVideosEditsPath, xaiVideosExtensionsPath:
		endpointPath = path
	default:
		if requestID := strings.TrimSpace(gjson.GetBytes(req.Payload, "request_id").String()); requestID != "" {
			method = http.MethodGet
			endpointPath = xaiVideosPath + "/" + url.PathEscape(requestID)
			body = nil
			loggedBody = nil
		}
	}
	requestURL := strings.TrimSuffix(baseURL, "/") + endpointPath
	httpReq, err := http.NewRequestWithContext(ctx, method, requestURL, body)
	if err != nil {
		return resp, err
	}
	applyXAIChatHeaders(httpReq, auth, token, false, "", e.cfg)
	if err = e.applyXAIMediaIdentity(ctx, auth, httpReq.Header, req.Model, opts); err != nil {
		return resp, err
	}
	if method == http.MethodPost {
		key := xaiMetadataString(opts.Metadata, xaiIdempotencyKeyMetaKey)
		if key == "" && opts.Headers != nil {
			key = strings.TrimSpace(opts.Headers.Get("x-idempotency-key"))
		}
		if key != "" {
			httpReq.Header.Set("x-idempotency-key", key)
		}
	}
	e.recordXAIRequest(ctx, auth, requestURL, httpReq.Method, httpReq.Header.Clone(), loggedBody)

	httpClient := helps.NewProxyAwareHTTPClient(ctx, e.cfg, auth, 0)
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

	data, err := io.ReadAll(httpResp.Body)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return resp, err
	}
	helps.AppendAPIResponseChunk(ctx, e.cfg, data)

	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		helps.LogWithRequestID(ctx).Debugf("request error, error status: %d, error message: %s", httpResp.StatusCode, helps.SummarizeErrorBody(httpResp.Header.Get("Content-Type"), data))
		return resp, xaiStatusErrFromResponse(httpResp.StatusCode, data, httpResp.Header, time.Now())
	}
	reporter.Publish(ctx, helps.ParseOpenAIUsage(data))
	reporter.EnsurePublished(ctx)

	return cliproxyexecutor.Response{Payload: data, Headers: httpResp.Header.Clone()}, nil
}

func (e *XAIExecutor) ExecuteStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (_ *cliproxyexecutor.StreamResult, err error) {
	runner, scoped, errPrepare := e.requestExecutor(ctx, req, opts)
	if errPrepare != nil {
		return nil, errPrepare
	}
	return runner.executeStreamWithPolicy(ctx, auth, req, scoped)
}

func (e *XAIExecutor) executeStreamWithPolicy(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (_ *cliproxyexecutor.StreamResult, err error) {
	if selectedAuthInstanceRetired(opts) {
		return nil, errXAIWebsocketSessionTerminated
	}
	if helps.IsXAISpeechModel(req.Model) || opts.SourceFormat.String() == "openai-speech" {
		return nil, statusErr{code: http.StatusBadRequest, skipAuthResult: true, msg: "Grok speech requires a non-streaming /v1/audio/speech request"}
	}
	if opts.Alt == "responses/compact" {
		return nil, statusErr{code: http.StatusBadRequest, msg: "streaming not supported for /responses/compact"}
	}
	if e.usesDirectChat(opts) {
		return e.executeChatStream(ctx, auth, req, opts)
	}
	if xaiInputHasItemType(req.Payload, "compaction_trigger") {
		return e.executeCompactionTriggerStream(ctx, auth, req, opts)
	}

	token, _ := xaiCreds(auth)
	baseURL, err := xaiModelBaseURL(auth, e.cfg, req.Model)
	if err != nil {
		return nil, err
	}

	prepared, err := e.prepareResponsesRequest(ctx, auth, req, opts, true)
	if err != nil {
		return nil, err
	}

	reporter := helps.NewExecutorUsageReporter(ctx, e, prepared.baseModel, auth)
	defer reporter.TrackFailure(ctx, &err)
	reporter.SetTranslatedReasoningEffort(prepared.body, e.Identifier())
	reporter.SetRequestServiceTierFromPayload(prepared.body)

	url := strings.TrimSuffix(baseURL, "/") + "/responses"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(prepared.body))
	if err != nil {
		return nil, err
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
		return nil, err
	}
	helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		data, errRead := io.ReadAll(httpResp.Body)
		if errClose := httpResp.Body.Close(); errClose != nil {
			log.Errorf("xai executor: close response body error: %v", errClose)
		}
		if errRead != nil {
			helps.RecordAPIResponseError(ctx, e.cfg, errRead)
			return nil, errRead
		}
		helps.AppendAPIResponseChunk(ctx, e.cfg, data)
		helps.LogWithRequestID(ctx).Debugf("request error, error status: %d, error message: %s", httpResp.StatusCode, helps.SummarizeErrorBody(httpResp.Header.Get("Content-Type"), data))
		clearXAIReasoningReplayOnInvalidSignature(ctx, prepared.replayScope, httpResp.StatusCode, data)
		return nil, xaiStatusErrFromResponse(httpResp.StatusCode, data, httpResp.Header, time.Now())
	}

	out := make(chan cliproxyexecutor.StreamChunk)
	go func() {
		defer close(out)
		defer func() {
			if errClose := httpResp.Body.Close(); errClose != nil {
				log.Errorf("xai executor: close response body error: %v", errClose)
			}
		}()
		scanner := bufio.NewScanner(httpResp.Body)
		scanner.Buffer(nil, 52_428_800)
		var param any
		outputItemsByIndex := make(map[int64][]byte)
		var outputItemsFallback [][]byte
		var pendingEventLine []byte
		emitTranslatedLine := func(translatedLine []byte) bool {
			chunks := prepared.outputPolicy.TranslateStream(ctx, prepared.to, prepared.responseFormat, req.Model, prepared.originalPayload, prepared.body, translatedLine, &param)
			for i := range chunks {
				select {
				case out <- cliproxyexecutor.StreamChunk{Payload: chunks[i]}:
				case <-ctx.Done():
					reporter.PublishFailure(ctx, ctx.Err())
					return false
				}
			}
			return true
		}
		emitSuccessfulTerminal := func() bool {
			reporter.EnsurePublished(ctx)
			if metadataBool(opts.Metadata, cliproxyexecutor.StreamTerminalMarkerMetadataKey) {
				select {
				case out <- cliproxyexecutor.SuccessfulStreamTerminalChunk():
				case <-ctx.Done():
					return false
				}
			}
			return true
		}
		for scanner.Scan() {
			line := scanner.Bytes()
			helps.AppendAPIResponseChunk(ctx, e.cfg, line)

			if bytes.HasPrefix(line, xaiEventTag) {
				if pendingEventLine != nil && !emitTranslatedLine(xaiNormalizeReasoningSummaryEventLine(pendingEventLine, "")) {
					return
				}
				pendingEventLine = bytes.Clone(line)
				continue
			}

			if bytes.HasPrefix(line, xaiDataTag) {
				eventDataList := xaiNormalizeReasoningSummaryDataEvents(bytes.TrimSpace(line[len(xaiDataTag):]))
				hasPendingEventLine := pendingEventLine != nil
				for i, eventData := range eventDataList {
					normalizedEventName := gjson.GetBytes(eventData, "type").String()
					successfulTerminal := normalizedEventName == "response.completed" || normalizedEventName == "response.done"
					reporter.ObserveResponseMetadata(eventData)
					if terminalErr, ok := xaiTerminalStreamError(eventData); ok {
						clearXAIReasoningReplayOnInvalidSignature(ctx, prepared.replayScope, terminalErr.code, eventData)
						reporter.PublishFailure(ctx, terminalErr)
						if ctx == nil {
							out <- cliproxyexecutor.StreamChunk{Err: terminalErr}
						} else {
							select {
							case out <- cliproxyexecutor.StreamChunk{Err: terminalErr}:
							case <-ctx.Done():
							}
						}
						return
					}
					if successfulTerminal {
						eventData = normalizeCodexCompletion(eventData)
						normalizedEventName = gjson.GetBytes(eventData, "type").String()
					}
					switch normalizedEventName {
					case "response.output_item.done":
						xaiCollectOutputItemDone(eventData, outputItemsByIndex, &outputItemsFallback)
					case "response.completed":
						if detail, ok := helps.ParseCodexUsage(eventData); ok {
							reporter.Observe(detail)
						}
						eventData = xaiPatchCompletedOutput(eventData, outputItemsByIndex, outputItemsFallback)
						eventData = xaiNormalizeReasoningSummaryData(eventData)
						cacheXAIReasoningReplayFromCompleted(ctx, prepared.replayScope, eventData)
						normalizedEventName = gjson.GetBytes(eventData, "type").String()
					}

					if hasPendingEventLine {
						eventLine := []byte("event: " + normalizedEventName)
						if i == 0 {
							eventLine = xaiNormalizeReasoningSummaryEventLine(pendingEventLine, normalizedEventName)
							pendingEventLine = nil
						}
						if !emitTranslatedLine(eventLine) {
							return
						}
					}
					if !emitTranslatedLine(append([]byte("data: "), eventData...)) {
						return
					}
					if successfulTerminal && scanner.Err() == nil {
						_ = emitSuccessfulTerminal()
						return
					}
				}
				continue
			}

			if pendingEventLine != nil {
				if !emitTranslatedLine(xaiNormalizeReasoningSummaryEventLine(pendingEventLine, "")) {
					return
				}
				pendingEventLine = nil
			}
			if !emitTranslatedLine(bytes.Clone(line)) {
				return
			}
		}
		if pendingEventLine != nil {
			if !emitTranslatedLine(xaiNormalizeReasoningSummaryEventLine(pendingEventLine, "")) {
				return
			}
		}
		if errScan := scanner.Err(); errScan != nil {
			helps.RecordAPIResponseError(ctx, e.cfg, errScan)
			reporter.PublishFailure(ctx, errScan)
			select {
			case out <- cliproxyexecutor.StreamChunk{Err: errScan}:
			case <-ctx.Done():
			}
			return
		}
		streamErr := helps.IncompleteStreamError(e.Identifier())
		helps.RecordAPIResponseError(ctx, e.cfg, streamErr)
		reporter.PublishFailure(ctx, streamErr)
		select {
		case out <- cliproxyexecutor.StreamChunk{Err: streamErr}:
		case <-ctx.Done():
		}
	}()
	return &cliproxyexecutor.StreamResult{Headers: httpResp.Header.Clone(), Chunks: out}, nil
}

// CountTokens estimates token count for xAI Responses requests.
func (e *XAIExecutor) CountTokens(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	prepared, err := e.prepareResponsesRequest(ctx, auth, req, opts, false)
	if err != nil {
		return cliproxyexecutor.Response{}, err
	}
	enc, err := tokenizer.Get(tokenizer.Cl100kBase)
	if err != nil {
		return cliproxyexecutor.Response{}, fmt.Errorf("xai executor: tokenizer init failed: %w", err)
	}
	count, err := enc.Count(string(prepared.body))
	if err != nil {
		return cliproxyexecutor.Response{}, fmt.Errorf("xai executor: token counting failed: %w", err)
	}
	usageJSON := fmt.Sprintf(`{"response":{"usage":{"input_tokens":%d,"output_tokens":0,"total_tokens":%d}}}`, count, count)
	translated := sdktranslator.TranslateTokenCount(ctx, prepared.to, prepared.responseFormat, int64(count), []byte(usageJSON))
	return cliproxyexecutor.Response{Payload: translated}, nil
}

// Refresh refreshes xAI OAuth credentials using the stored refresh token.
func (e *XAIExecutor) Refresh(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	log.Debugf("xai executor: refresh called")
	if auth == nil {
		return nil, statusErr{code: http.StatusInternalServerError, msg: "xai executor: auth is nil"}
	}
	refreshToken := xaiMetadataString(auth.Metadata, "refresh_token")
	if refreshToken == "" {
		return auth, nil
	}
	tokenEndpoint := xaiMetadataString(auth.Metadata, "token_endpoint")
	svc := xaiauth.NewXAIAuthWithProxyURL(e.cfg, auth.EffectiveProxyURL())
	td, err := svc.RefreshTokens(ctx, refreshToken, tokenEndpoint)
	if err != nil {
		return nil, err
	}
	if auth.Metadata == nil {
		auth.Metadata = make(map[string]any)
	}
	auth.Metadata["type"] = "xai"
	auth.Metadata["auth_kind"] = "oauth"
	auth.Metadata["access_token"] = td.AccessToken
	if td.RefreshToken != "" {
		auth.Metadata["refresh_token"] = td.RefreshToken
	}
	if td.IDToken != "" {
		auth.Metadata["id_token"] = td.IDToken
	}
	if td.TokenType != "" {
		auth.Metadata["token_type"] = td.TokenType
	}
	if td.ExpiresIn > 0 {
		auth.Metadata["expires_in"] = td.ExpiresIn
	}
	if td.Expire != "" {
		auth.Metadata["expired"] = td.Expire
	}
	if td.Email != "" {
		auth.Metadata["email"] = td.Email
	}
	if td.Subject != "" {
		auth.Metadata["sub"] = td.Subject
	}
	if tokenEndpoint != "" {
		auth.Metadata["token_endpoint"] = tokenEndpoint
	}
	auth.Metadata["last_refresh"] = time.Now().UTC().Format(time.RFC3339)
	if auth.Attributes == nil {
		auth.Attributes = make(map[string]string)
	}
	auth.Attributes["auth_kind"] = "oauth"
	return auth, nil
}

type xaiPreparedRequest struct {
	capabilities    helps.XAIRequestCapabilities
	outputPolicy    helps.XAIResponsesOutputPolicy
	baseModel       string
	from            sdktranslator.Format
	responseFormat  sdktranslator.Format
	to              sdktranslator.Format
	originalPayload []byte
	body            []byte
	sessionID       string
	replayScope     xaiReasoningReplayScope
	identity        helps.XAIIdentityProjection
}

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
	replayNamespace := helps.ReasoningReplayNamespace(ctx, e.Identifier(), replayAuthID)
	body, replayScope, err = applyXAIReasoningReplayCacheRequired(ctx, replayNamespace, from, req, opts, body)
	if err != nil {
		return nil, err
	}
	body = normalizeXAIInputReasoningItems(body)
	body = sanitizeXAIInputEncryptedContent(body)
	body = normalizeCodexInstructions(body)
	if caps.ThinkingKnown && caps.Thinking == nil {
		body, _ = sjson.DeleteBytes(body, "reasoning.effort")
	}
	body = sanitizeXAIResponsesBody(body, baseModel, req)

	sessionID, errSession := xaiResolveComposerSessionID(ctx, req, opts, baseModel)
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

func xaiResolveComposerSessionID(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, baseModel string) (string, error) {
	if sessionID := xaiExecutionSessionID(req, opts); sessionID != "" {
		return sessionID, nil
	}
	if !xaiRequiresIsolatedConversation(baseModel) {
		return "", nil
	}
	if sessionID := xaiClaudeCodeSessionID(req.Payload, opts.Headers); sessionID != "" {
		return helps.CachedSessionID("xai-composer:" + baseModel + ":" + sessionID), nil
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

func sanitizeXAIResponsesBody(body []byte, model string, requests ...cliproxyexecutor.Request) []byte {
	supports := xaiSupportsReasoningEffort(model)
	if len(requests) > 0 {
		if caps, ok := helps.XAIRequestCapabilitySnapshot(requests[0]); ok {
			supports = !caps.ThinkingKnown || (caps.Thinking != nil && len(caps.Thinking.Levels) > 0)
		} else if info, ok := cliproxyauth.ResolvedAPIKeyModelInfo(requests[0]); ok && info != nil {
			supports = info.Thinking != nil && len(info.Thinking.Levels) > 0
		}
	}
	if !supports {
		if gjson.GetBytes(body, "reasoning.effort").Exists() {
			log.Debugf("xai: stripping reasoning.effort for model %s (no thinking levels in model registry)", model)
		}
		body, _ = sjson.DeleteBytes(body, "reasoning.effort")
		if reasoning := gjson.GetBytes(body, "reasoning"); reasoning.Exists() && reasoning.IsObject() && len(reasoning.Map()) == 0 {
			body, _ = sjson.DeleteBytes(body, "reasoning")
		}
	}
	return body
}

func normalizeXAITools(body []byte, keepImageOptions ...bool) []byte {
	keepImage := len(keepImageOptions) > 0 && keepImageOptions[0]
	body = helps.PromoteXAIAdditionalTools(body)
	tools := gjson.GetBytes(body, "tools")
	if !tools.Exists() || !tools.IsArray() {
		return body
	}

	changed := false
	filtered := []byte(`[]`)
	for _, tool := range tools.Array() {
		toolType := tool.Get("type").String()
		if toolType == xaiNamespaceToolType {
			changed = true
			namespaceName := tool.Get("name").String()
			if namespaceTools := tool.Get("tools"); namespaceTools.IsArray() {
				for _, nestedTool := range namespaceTools.Array() {
					nestedRaw, nestedChanged, ok := normalizeXAITool(nestedTool, namespaceName, keepImage)
					if !ok {
						return body
					}
					changed = changed || nestedChanged
					if len(nestedRaw) == 0 {
						continue
					}
					updated, errSet := sjson.SetRawBytes(filtered, "-1", nestedRaw)
					if errSet != nil {
						return body
					}
					filtered = updated
				}
			}
			continue
		}
		raw, toolChanged, ok := normalizeXAITool(tool, "", keepImage)
		if !ok {
			return body
		}
		changed = changed || toolChanged
		if len(raw) == 0 {
			continue
		}
		updated, errSet := sjson.SetRawBytes(filtered, "-1", raw)
		if errSet != nil {
			return body
		}
		filtered = updated
	}
	if !changed {
		return body
	}
	updated, errSet := sjson.SetRawBytes(body, "tools", filtered)
	if errSet != nil {
		return body
	}
	return updated
}

// normalizeXAIToolChoiceForTools drops tool_choice and parallel_tool_calls
// when tools are absent or empty (including after normalizeXAITools filtering).
// xAI rejects payloads that include tool_choice without any tools defined.
// Existence checks avoid unnecessary sjson parse/copy passes.
func normalizeXAIToolChoiceForTools(body []byte) []byte {
	tools := gjson.GetBytes(body, "tools")
	hasTools := tools.Exists() && tools.IsArray() && len(tools.Array()) > 0
	if hasTools {
		choice := gjson.GetBytes(body, "tool_choice")
		if !choice.Exists() || choice.Type != gjson.JSON || !choice.IsObject() {
			return body
		}
		choiceType := strings.TrimSpace(choice.Get("type").String())
		if choiceType == "allowed_tools" {
			return body
		}
		choiceName := strings.TrimSpace(choice.Get("name").String())
		if choiceName == "" {
			choiceName = strings.TrimSpace(choice.Get("function.name").String())
		}
		for _, tool := range tools.Array() {
			toolType := strings.TrimSpace(tool.Get("type").String())
			toolName := strings.TrimSpace(tool.Get("name").String())
			if choiceType == xaiCustomToolType && toolType == xaiFunctionToolType && choiceName != "" && choiceName == toolName {
				body, _ = sjson.SetBytes(body, "tool_choice.type", xaiFunctionToolType)
				return body
			}
			if choiceType != toolType {
				continue
			}
			if choiceName == "" || choiceName == toolName {
				return body
			}
		}
		// Only remove choices for tools deliberately removed by compatibility
		// filtering. Unknown or invalid constraints must not become unrestricted.
		if choiceType != xaiToolSearchType && choiceType != xaiImageGenerationToolType &&
			!(choiceType == xaiCustomToolType && choiceName == "apply_patch") {
			return body
		}
		body, _ = sjson.DeleteBytes(body, "tool_choice")
		return body
	}
	if tools.Exists() {
		body, _ = sjson.DeleteBytes(body, "tools")
	}
	if gjson.GetBytes(body, "tool_choice").Exists() {
		body, _ = sjson.DeleteBytes(body, "tool_choice")
	}
	if gjson.GetBytes(body, "parallel_tool_calls").Exists() {
		body, _ = sjson.DeleteBytes(body, "parallel_tool_calls")
	}
	return body
}

func normalizeXAITool(tool gjson.Result, namespaceName string, keepImageOptions ...bool) ([]byte, bool, bool) {
	keepImageGeneration := len(keepImageOptions) > 0 && keepImageOptions[0]
	toolType := tool.Get("type").String()
	changed := false
	if toolType == xaiToolSearchType {
		return nil, true, true
	}
	if toolType == xaiImageGenerationToolType && !keepImageGeneration {
		return nil, true, true
	}
	if toolType == xaiCustomToolType && tool.Get("name").String() == "apply_patch" {
		return nil, true, true
	}

	raw := []byte(tool.Raw)
	schemaTool := tool
	if toolType == xaiFunctionToolType || toolType == xaiCustomToolType {
		if rawParams := schemaTool.Get("parameters"); rawParams.Exists() {
			inlinedParams := util.InlineLocalRefs(rawParams.Raw)
			if inlinedParams != rawParams.Raw {
				if updated, errSet := sjson.SetRawBytes(raw, "parameters", []byte(inlinedParams)); errSet == nil {
					if inlinedDefs := gjson.GetBytes(updated, "parameters.$defs"); inlinedDefs.Exists() {
						updated, _ = sjson.DeleteBytes(updated, "parameters.$defs")
					}
					if inlinedDefinitions := gjson.GetBytes(updated, "parameters.definitions"); inlinedDefinitions.Exists() {
						updated, _ = sjson.DeleteBytes(updated, "parameters.definitions")
					}
					raw = updated
					schemaTool = gjson.ParseBytes(raw)
					changed = true
				}
			}
		}
		updatedTool, schemaChanged, ok := helps.NormalizeXAIObjectRootUnionBranchTypes(raw)
		if !ok {
			return nil, false, false
		}
		raw = updatedTool
		if schemaChanged {
			schemaTool = gjson.ParseBytes(raw)
			changed = true
			log.Debugf("xai: added object types to root union branches for tool %s.%s", namespaceName, tool.Get("name").String())
		}
	}
	if toolType == xaiCustomToolType {
		updatedTool, errSet := sjson.SetBytes(raw, "type", xaiFunctionToolType)
		if errSet != nil {
			return nil, false, false
		}
		raw = updatedTool
		toolType = xaiFunctionToolType
		changed = true
	}
	if toolType == xaiWebSearchToolType && tool.Get("external_web_access").Exists() {
		updatedTool, errDel := sjson.DeleteBytes(raw, "external_web_access")
		if errDel != nil {
			return nil, false, false
		}
		raw = updatedTool
		changed = true
	}
	if toolType == xaiFunctionToolType && !schemaTool.Get("parameters").Exists() {
		updatedTool, errSet := sjson.SetRawBytes(raw, "parameters", []byte(`{"type":"object","properties":{}}`))
		if errSet != nil {
			return nil, false, false
		}
		raw = updatedTool
		changed = true
	}
	// Simplify the Codex Desktop automation schema and root unions that xAI
	// rejects because function parameters must resolve exclusively to objects.
	if toolType == xaiFunctionToolType && helps.XAIFunctionParametersNeedSimplification(schemaTool, namespaceName) {
		updatedTool, errSet := sjson.SetRawBytes(raw, "parameters", []byte(xaiSafeFunctionParameters))
		if errSet != nil {
			return nil, false, false
		}
		raw = updatedTool
		if strict := tool.Get("strict"); strict.Exists() && strict.Bool() {
			updatedTool, errSet = sjson.SetBytes(raw, "strict", false)
			if errSet != nil {
				return nil, false, false
			}
			raw = updatedTool
		}
		changed = true
		log.Debugf("xai: simplified parameters for tool %s.%s to avoid upstream schema rejection or hang", namespaceName, tool.Get("name").String())
	}
	return raw, changed, true
}

// xaiFunctionParametersNeedSimplification reports whether a function tool is
// the Codex Desktop automation tool known to hang xAI Responses streaming.
func xaiFunctionParametersNeedSimplification(tool gjson.Result, namespaceName string) bool {
	return helps.XAIFunctionParametersNeedSimplification(tool, namespaceName)
}

func sanitizeXAIInputEncryptedContent(body []byte) []byte {
	input := gjson.GetBytes(body, "input")
	if !input.Exists() || !input.IsArray() {
		return body
	}
	items := make([]json.RawMessage, 0, len(input.Array()))
	changed := false
	dropCount := 0
	firstReason := ""
	firstItemType := ""
	for _, item := range input.Array() {
		itemType := strings.TrimSpace(item.Get("type").String())
		if itemType != "reasoning" && itemType != "compaction" {
			items = append(items, json.RawMessage(item.Raw))
			continue
		}
		encryptedContent := item.Get("encrypted_content")
		if !encryptedContent.Exists() {
			items = append(items, json.RawMessage(item.Raw))
			continue
		}
		reason := ""
		switch encryptedContent.Type {
		case gjson.String:
			if _, err := signature.InspectGrokEncryptedContent(encryptedContent.String()); err != nil {
				reason = err.Error()
			}
		case gjson.Null:
			reason = "encrypted_content is null"
		default:
			reason = fmt.Sprintf("encrypted_content must be a string, got %s", encryptedContent.Type.String())
		}
		if reason == "" {
			items = append(items, json.RawMessage(item.Raw))
			continue
		}

		if itemType == "compaction" {
			changed = true
			dropCount++
			if firstReason == "" {
				firstReason = reason
				firstItemType = itemType
			}
			continue
		}

		next, err := sjson.DeleteBytes([]byte(item.Raw), "encrypted_content")
		if err != nil {
			items = append(items, json.RawMessage(item.Raw))
			continue
		}
		items = append(items, json.RawMessage(next))
		changed = true
		dropCount++
		if firstReason == "" {
			firstReason = reason
			firstItemType = itemType
		}
	}
	if !changed {
		return body
	}
	rawInput, err := json.Marshal(items)
	if err != nil {
		return body
	}
	updated, err := sjson.SetRawBytes(body, "input", rawInput)
	if err != nil {
		return body
	}
	if dropCount > 0 {
		log.WithFields(log.Fields{
			"component":       "xai_encrypted_content_sanitizer",
			"dropped":         dropCount,
			"first_item_type": firstItemType,
			"first_reason":    firstReason,
		}).Debug("xai executor: removed invalid encrypted_content before upstream")
	}
	return mergeAdjacentXAIInputReasoningSummaries(updated)
}

func normalizeXAIInputReasoningItems(body []byte) []byte {
	input := gjson.GetBytes(body, "input")
	if !input.Exists() || !input.IsArray() {
		return body
	}

	updated := body
	for i, item := range input.Array() {
		if item.Get("type").String() != "reasoning" {
			continue
		}
		contentPath := fmt.Sprintf("input.%d.content", i)
		if content := gjson.GetBytes(updated, contentPath); content.Exists() && content.Type == gjson.Null {
			updatedBody, errDel := sjson.DeleteBytes(updated, contentPath)
			if errDel != nil {
				return body
			}
			updated = updatedBody
		}
		encryptedContentPath := fmt.Sprintf("input.%d.encrypted_content", i)
		if encryptedContent := gjson.GetBytes(updated, encryptedContentPath); encryptedContent.Exists() && encryptedContent.Type == gjson.Null {
			updatedBody, errDel := sjson.DeleteBytes(updated, encryptedContentPath)
			if errDel != nil {
				return body
			}
			updated = updatedBody
		}
	}
	return mergeAdjacentXAIInputReasoningSummaries(updated)
}

func mergeAdjacentXAIInputReasoningSummaries(body []byte) []byte {
	input := gjson.GetBytes(body, "input")
	if !input.Exists() || !input.IsArray() {
		return body
	}

	changed := false
	items := make([]json.RawMessage, 0, len(input.Array()))
	for _, item := range input.Array() {
		if len(items) > 0 && canMergeXAIReasoningSummary(items[len(items)-1], item) {
			merged, ok := appendXAIReasoningSummary(items[len(items)-1], item.Get("summary").Array())
			if ok {
				items[len(items)-1] = json.RawMessage(merged)
				changed = true
				continue
			}
		}
		items = append(items, json.RawMessage(item.Raw))
	}
	if !changed {
		return body
	}

	rawInput, errMarshal := json.Marshal(items)
	if errMarshal != nil {
		return body
	}
	updated, errSet := sjson.SetRawBytes(body, "input", rawInput)
	if errSet != nil {
		return body
	}
	return updated
}

func canMergeXAIReasoningSummary(previous json.RawMessage, current gjson.Result) bool {
	previousItem := gjson.ParseBytes(previous)
	if previousItem.Get("type").String() != "reasoning" || current.Get("type").String() != "reasoning" {
		return false
	}
	if !previousItem.Get("summary").IsArray() || !current.Get("summary").IsArray() {
		return false
	}
	if len(current.Get("summary").Array()) == 0 {
		return false
	}
	for name := range current.Map() {
		if name != "type" && name != "summary" {
			return false
		}
	}
	return true
}

func appendXAIReasoningSummary(previous json.RawMessage, currentSummary []gjson.Result) ([]byte, bool) {
	updated := []byte(previous)
	summary := gjson.GetBytes(updated, "summary")
	if !summary.IsArray() {
		return previous, false
	}
	nextIndex := len(summary.Array())
	for i, item := range currentSummary {
		updatedItem, errSet := sjson.SetRawBytes(updated, fmt.Sprintf("summary.%d", nextIndex+i), []byte(item.Raw))
		if errSet != nil {
			return previous, false
		}
		updated = updatedItem
	}
	return updated, true
}

func removeXAIEncryptedReasoningInclude(body []byte) []byte {
	include := gjson.GetBytes(body, "include")
	if !include.Exists() || !include.IsArray() {
		return body
	}
	kept := make([]string, 0, len(include.Array()))
	for _, item := range include.Array() {
		value := strings.TrimSpace(item.String())
		if value == "" || value == "reasoning.encrypted_content" {
			continue
		}
		kept = append(kept, value)
	}
	body, _ = sjson.SetBytes(body, "include", kept)
	return body
}

// xaiSupportsReasoningEffort reports whether the model accepts Responses API
// reasoning.effort. Capability comes from model registry thinking metadata
// (static models.json and dynamic registrations), not a hard-coded name allowlist.
func xaiSupportsReasoningEffort(model string) bool {
	name := strings.ToLower(strings.TrimSpace(thinking.ParseSuffix(model).ModelName))
	if idx := strings.LastIndex(name, "/"); idx >= 0 {
		name = name[idx+1:]
	}
	if name == "" {
		return false
	}
	info := registry.LookupModelInfo(name, "xai")
	if info == nil || info.Thinking == nil {
		return false
	}
	return len(info.Thinking.Levels) > 0
}

func xaiNormalizeReasoningSummaryEventLine(line []byte, eventName string) []byte {
	if eventName == "" && bytes.HasPrefix(line, xaiEventTag) {
		eventName = strings.TrimSpace(string(line[len(xaiEventTag):]))
	}
	eventName = xaiNormalizeReasoningSummaryEventName(eventName)
	if eventName == "" {
		return bytes.Clone(line)
	}
	return []byte("event: " + eventName)
}

func xaiNormalizeReasoningSummaryEventName(eventName string) string {
	switch eventName {
	case "response.reasoning_text.delta":
		return "response.reasoning_summary_text.delta"
	case "response.reasoning_text.done":
		return "response.reasoning_summary_part.done"
	default:
		return eventName
	}
}

func xaiNormalizeReasoningSummaryData(eventData []byte) []byte {
	if len(eventData) == 0 || !gjson.ValidBytes(eventData) {
		return eventData
	}

	normalized := eventData
	switch gjson.GetBytes(normalized, "type").String() {
	case "response.reasoning_text.delta":
		normalized, _ = sjson.SetBytes(normalized, "type", "response.reasoning_summary_text.delta")
		normalized = xaiNormalizeReasoningSummaryIndex(normalized)
	case "response.reasoning_text.done":
		normalized, _ = sjson.SetBytes(normalized, "type", "response.reasoning_summary_part.done")
		normalized, _ = sjson.SetBytes(normalized, "part.type", "summary_text")
		if text := gjson.GetBytes(normalized, "text"); text.Exists() {
			normalized, _ = sjson.SetBytes(normalized, "part.text", text.String())
		}
		normalized, _ = sjson.DeleteBytes(normalized, "text")
		normalized = xaiNormalizeReasoningSummaryIndex(normalized)
	case "response.content_part.added":
		if gjson.GetBytes(normalized, "part.type").String() == "reasoning_text" {
			normalized, _ = sjson.SetBytes(normalized, "type", "response.reasoning_summary_part.added")
			normalized, _ = sjson.SetBytes(normalized, "part.type", "summary_text")
			normalized = xaiNormalizeReasoningSummaryIndex(normalized)
		}
	case "response.content_part.done":
		if gjson.GetBytes(normalized, "part.type").String() == "reasoning_text" {
			normalized, _ = sjson.SetBytes(normalized, "type", "response.reasoning_summary_part.done")
			normalized, _ = sjson.SetBytes(normalized, "part.type", "summary_text")
			normalized = xaiNormalizeReasoningSummaryIndex(normalized)
		}
	}

	if item := gjson.GetBytes(normalized, "item"); item.Exists() && item.Type == gjson.JSON {
		updatedItem := xaiNormalizeReasoningOutputItem([]byte(item.Raw))
		if !bytes.Equal(updatedItem, []byte(item.Raw)) {
			normalized, _ = sjson.SetRawBytes(normalized, "item", updatedItem)
		}
	}
	if output := gjson.GetBytes(normalized, "response.output"); output.IsArray() {
		updatedOutput, changed := xaiNormalizeReasoningOutputItems(output.Array())
		if changed {
			normalized, _ = sjson.SetRawBytes(normalized, "response.output", updatedOutput)
		}
	}

	return normalized
}

func xaiNormalizeReasoningSummaryDataEvents(eventData []byte) [][]byte {
	if len(eventData) == 0 || !gjson.ValidBytes(eventData) {
		return [][]byte{eventData}
	}
	if gjson.GetBytes(eventData, "type").String() != "response.reasoning_text.done" {
		return [][]byte{xaiNormalizeReasoningSummaryData(eventData)}
	}

	textDone, _ := sjson.SetBytes(eventData, "type", "response.reasoning_summary_text.done")
	textDone = xaiNormalizeReasoningSummaryIndex(textDone)
	partDone := xaiNormalizeReasoningSummaryData(eventData)
	return [][]byte{textDone, partDone}
}

func xaiNormalizeReasoningSummaryIndex(eventData []byte) []byte {
	contentIndex := gjson.GetBytes(eventData, "content_index")
	if contentIndex.Exists() && contentIndex.Raw != "" && !gjson.GetBytes(eventData, "summary_index").Exists() {
		eventData, _ = sjson.SetRawBytes(eventData, "summary_index", []byte(contentIndex.Raw))
	}
	eventData, _ = sjson.DeleteBytes(eventData, "content_index")
	return eventData
}

func xaiNormalizeReasoningOutputItems(items []gjson.Result) ([]byte, bool) {
	var buf bytes.Buffer
	buf.WriteByte('[')
	changed := false
	for i, item := range items {
		if i > 0 {
			buf.WriteByte(',')
		}
		updatedItem := xaiNormalizeReasoningOutputItem([]byte(item.Raw))
		if !bytes.Equal(updatedItem, []byte(item.Raw)) {
			changed = true
		}
		buf.Write(updatedItem)
	}
	buf.WriteByte(']')
	return buf.Bytes(), changed
}

func xaiNormalizeReasoningOutputItem(item []byte) []byte {
	if !gjson.ValidBytes(item) || gjson.GetBytes(item, "type").String() != "reasoning" {
		return item
	}

	normalized := item
	if summary := gjson.GetBytes(normalized, "summary"); summary.IsArray() {
		updatedSummary, changed := xaiNormalizeReasoningSummaryItems(summary.Array())
		if changed {
			normalized, _ = sjson.SetRawBytes(normalized, "summary", updatedSummary)
		}
	}

	content := gjson.GetBytes(normalized, "content")
	if !content.IsArray() {
		return normalized
	}

	summaryItems := make([]gjson.Result, 0, len(content.Array()))
	for _, part := range content.Array() {
		if part.Get("type").String() == "reasoning_text" {
			summaryItems = append(summaryItems, part)
		}
	}
	if len(summaryItems) == 0 {
		return normalized
	}

	updatedSummary, _ := xaiNormalizeReasoningSummaryItems(summaryItems)
	normalized, _ = sjson.SetRawBytes(normalized, "summary", updatedSummary)
	normalized, _ = sjson.DeleteBytes(normalized, "content")
	return normalized
}

func xaiNormalizeReasoningSummaryItems(items []gjson.Result) ([]byte, bool) {
	var buf bytes.Buffer
	buf.WriteByte('[')
	changed := false
	for i, item := range items {
		if i > 0 {
			buf.WriteByte(',')
		}
		itemRaw := []byte(item.Raw)
		if item.Get("type").String() == "reasoning_text" {
			var errSet error
			itemRaw, errSet = sjson.SetBytes(itemRaw, "type", "summary_text")
			if errSet == nil {
				changed = true
			}
		}
		buf.Write(itemRaw)
	}
	buf.WriteByte(']')
	return buf.Bytes(), changed
}

func xaiCollectOutputItemDone(eventData []byte, outputItemsByIndex map[int64][]byte, outputItemsFallback *[][]byte) {
	itemResult := gjson.GetBytes(eventData, "item")
	if !itemResult.Exists() || itemResult.Type != gjson.JSON {
		return
	}
	outputIndexResult := gjson.GetBytes(eventData, "output_index")
	if outputIndexResult.Exists() {
		outputItemsByIndex[outputIndexResult.Int()] = []byte(itemResult.Raw)
		return
	}
	*outputItemsFallback = append(*outputItemsFallback, []byte(itemResult.Raw))
}

func xaiPatchCompletedOutput(eventData []byte, outputItemsByIndex map[int64][]byte, outputItemsFallback [][]byte) []byte {
	outputResult := gjson.GetBytes(eventData, "response.output")
	shouldPatchOutput := (!outputResult.Exists() || !outputResult.IsArray() || len(outputResult.Array()) == 0) && (len(outputItemsByIndex) > 0 || len(outputItemsFallback) > 0)
	if !shouldPatchOutput {
		return eventData
	}

	indexes := make([]int64, 0, len(outputItemsByIndex))
	for idx := range outputItemsByIndex {
		indexes = append(indexes, idx)
	}
	sort.Slice(indexes, func(i, j int) bool {
		return indexes[i] < indexes[j]
	})

	outputArray := []byte("[]")
	var buf bytes.Buffer
	buf.WriteByte('[')
	wrote := false
	for _, idx := range indexes {
		if wrote {
			buf.WriteByte(',')
		}
		buf.Write(outputItemsByIndex[idx])
		wrote = true
	}
	for _, item := range outputItemsFallback {
		if wrote {
			buf.WriteByte(',')
		}
		buf.Write(item)
		wrote = true
	}
	buf.WriteByte(']')
	if wrote {
		outputArray = buf.Bytes()
	}

	patched, _ := sjson.SetRawBytes(eventData, "response.output", outputArray)
	return patched
}

// xaiFreeUsageExhaustedCooldown is the free-tier rolling window advertised by
// cli-chat-proxy ("Usage resets over a rolling 24-hour window").
const xaiFreeUsageExhaustedCooldown = 24 * time.Hour

// xaiStatusErr wraps upstream error bodies so free-tier exhaustion
// (subscription:free-usage-exhausted) carries a 24h RetryAfter hint for
// auth cooldown / account rotation.
func xaiStatusErr(code int, body []byte) statusErr {
	err := statusErr{code: code, msg: string(body)}
	if code == http.StatusForbidden && helps.IsXAIBadCredentialsBody(body) {
		err.code = http.StatusUnauthorized
		return err
	}
	if code != http.StatusTooManyRequests || !xaiFreeUsageExhausted(body) {
		return err
	}
	d := xaiFreeUsageExhaustedCooldown
	err.retryAfter = &d
	return err
}

func xaiStatusErrFromResponse(code int, body []byte, headers http.Header, now time.Time) statusErr {
	err := xaiStatusErr(code, body)
	if err.retryAfter != nil || code != http.StatusTooManyRequests || headers == nil {
		return err
	}
	err.retryAfter = parseXAIRetryAfterHeader(headers.Get("Retry-After"), now)
	return err
}

func parseXAIRetryAfterHeader(value string, now time.Time) *time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil
	}
	if seconds, err := strconv.ParseUint(value, 10, 64); err == nil {
		const maxDurationSeconds = uint64((1<<63 - 1) / int64(time.Second))
		if seconds > maxDurationSeconds {
			return nil
		}
		d := time.Duration(seconds) * time.Second
		return &d
	}
	retryAt, err := http.ParseTime(value)
	if err != nil {
		return nil
	}
	d := retryAt.Sub(now)
	if d < 0 {
		d = 0
	}
	return &d
}

func xaiFreeUsageExhausted(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	codeStr := strings.ToLower(gjson.GetBytes(body, "code").String())
	msg := strings.ToLower(gjson.GetBytes(body, "error").String())
	if msg == "" {
		msg = strings.ToLower(string(body))
	}
	return strings.Contains(codeStr, "free-usage-exhausted") ||
		strings.Contains(msg, "free-usage-exhausted") ||
		strings.Contains(msg, "included free usage")
}

func xaiTerminalStreamError(eventData []byte) (statusErr, bool) {
	err, ok := codexTerminalStreamError(eventData)
	if !ok {
		return statusErr{}, false
	}
	if xaiFreeUsageExhausted(eventData) {
		err.code = http.StatusTooManyRequests
		d := xaiFreeUsageExhaustedCooldown
		err.retryAfter = &d
	} else if err.code == http.StatusTooManyRequests {
		xaiErr := xaiStatusErr(err.code, eventData)
		err.retryAfter = xaiErr.retryAfter
	}
	return err, true
}
