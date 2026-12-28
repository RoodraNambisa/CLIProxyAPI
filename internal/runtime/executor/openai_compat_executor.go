package executor

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexaudio"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexvideo"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	openairesponses "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/openai/openai/responses"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// OpenAICompatExecutor implements a stateless executor for OpenAI-compatible providers.
// It performs request/response translation and executes against the provider base URL
// using per-auth credentials (API key) and per-auth HTTP transport (proxy) from context.
type OpenAICompatExecutor struct {
	deadlines helps.ResponseDeadlines
	provider  string
	cfg       *config.Config
}

// NewOpenAICompatExecutor creates an executor bound to a provider key (e.g., "openrouter").
func NewOpenAICompatExecutor(provider string, cfg *config.Config) *OpenAICompatExecutor {
	return &OpenAICompatExecutor{provider: provider, cfg: cfg}
}

// Identifier implements cliproxyauth.ProviderExecutor.
func (e *OpenAICompatExecutor) Identifier() string { return e.provider }

func (*OpenAICompatExecutor) DeferAuthRequestCommitUntilUpstream() bool { return true }

// PrepareRequest injects OpenAI-compatible credentials into the outgoing HTTP request.
func (e *OpenAICompatExecutor) PrepareRequest(req *http.Request, auth *cliproxyauth.Auth) error {
	if req == nil {
		return nil
	}
	_, apiKey := e.resolveCredentials(auth)
	if strings.TrimSpace(apiKey) != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	var attrs map[string]string
	if auth != nil {
		attrs = auth.Attributes
	}
	util.ApplyCustomHeadersFromAttrs(req, attrs)
	return nil
}

// HttpRequest injects OpenAI-compatible credentials into the request and executes it.
func (e *OpenAICompatExecutor) HttpRequest(ctx context.Context, auth *cliproxyauth.Auth, req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, fmt.Errorf("openai compat executor: request is nil")
	}
	if ctx == nil {
		ctx = req.Context()
	}
	httpReq := req.WithContext(ctx)
	if err := e.PrepareRequest(httpReq, auth); err != nil {
		return nil, err
	}
	httpClient := helps.NewProxyAwareHTTPClient(ctx, e.cfg, auth, 0)
	return helps.DoUpstreamHTTPRequest(httpClient, httpReq)
}

type openAICompatTarget struct {
	format      sdktranslator.Format
	endpoint    string
	nativeVideo bool
}

// A rejected video request must not trigger a Chat fallback or penalize the
// key. Keep authentication, quota and availability failures on their usual path.
func (target openAICompatTarget) upstreamError(status int, body []byte) statusErr {
	if !target.nativeVideo {
		return statusErr{code: status, msg: string(body)}
	}
	var fault statusErr
	switch {
	case status == http.StatusOK:
		// A Responses failure may arrive in an HTTP 200 JSON or SSE envelope.
		fault = codexResponseFailedError(body)
	case status >= 300 && status < 400:
		return statusErr{code: http.StatusBadGateway, skipAuthResult: true, msg: "unexpected redirect for native video input"}
	default:
		fault = statusErr{code: status, msg: string(body)}
	}
	switch fault.code {
	case http.StatusBadRequest, http.StatusNotFound, http.StatusMethodNotAllowed,
		http.StatusConflict, http.StatusGone, http.StatusRequestEntityTooLarge,
		http.StatusUnsupportedMediaType, http.StatusUnprocessableEntity:
		fault.skipAuthResult = true
	}
	return fault
}

// preparePayload selects the protocol from the working request. A distinct
// original is translated to the same protocol only as a baseline for rules.
func (e *OpenAICompatExecutor) preparePayload(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, baseModel string, original []byte, streaming bool) (target openAICompatTarget, baseline, body []byte, err error) {
	from := opts.SourceFormat
	stream := streaming || opts.Stream
	compact := !streaming && opts.Alt == "responses/compact"
	distinct := !bytes.Equal(original, req.Payload)
	target = openAICompatTarget{format: sdktranslator.FormatOpenAI, endpoint: "/chat/completions"}
	if codexvideo.File(ctx) != nil {
		return target, nil, nil, codexvideo.ErrUnsupported
	}
	switch codexvideo.Inspect(req.Payload) {
	case codexvideo.Staged:
		return target, nil, nil, codexvideo.ErrUnsupported
	case codexvideo.Invalid:
		return target, nil, nil, statusErr{code: http.StatusBadRequest, skipAuthResult: true, msg: "invalid video input or conflicting video execution modes"}
	case codexvideo.Native, codexvideo.Client:
		if from != sdktranslator.FormatOpenAIResponse || opts.Alt != "" || cliproxyexecutor.IsResponsesCompaction(req.Payload, opts.Alt) ||
			cliproxyexecutor.CodexNativeImageRequestFromOptions(opts) != nil || auth == nil || strings.TrimSpace(auth.Attributes["api_key"]) == "" {
			return target, nil, nil, statusErr{code: http.StatusBadRequest, skipAuthResult: true, msg: "native video requires /responses with an OpenAI-compatible API key"}
		}
		target = openAICompatTarget{format: sdktranslator.FormatOpenAIResponse, endpoint: "/responses", nativeVideo: true}
	}
	updatedEffort := false
	if compact {
		target = openAICompatTarget{format: sdktranslator.FormatOpenAIResponse, endpoint: "/responses/compact"}
	} else if from == sdktranslator.FormatOpenAIResponse && !target.nativeVideo {
		// Chat cannot represent a stored parent or a deadline. Select the
		// endpoint before adapting collaboration history or building messages.
		intent := openairesponses.InspectCompatRequest(req.Payload)
		if intent.PreviousResponse || intent.Persistent || codexaudio.HasAudio(req.Payload) {
			target = openAICompatTarget{format: sdktranslator.FormatOpenAIResponse, endpoint: "/responses"}
		} else {
			updatedEffort = intent.EffortUpdated
		}
	}
	requestedModel := helps.PayloadRequestedModel(opts, req.Model)
	textOnly, bound := helps.OpenAIToolResultPolicyFromRequest(req)
	if !bound {
		textOnly = helps.ShouldNormalizeOpenAIToolResultsForModel(e.resolveCompatConfig(auth), req.Model, requestedModel)
	}
	if textOnly && from == sdktranslator.FormatOpenAIResponse && target.format == sdktranslator.FormatOpenAI {
		req.Payload = openairesponses.OmitOrphanToolImages(req.Payload)
		if distinct {
			original = openairesponses.OmitOrphanToolImages(original)
		}
	}
	// Both views use the same registered SDK transform, including overrides.
	translationOptions := helps.TranslationOptions(req)
	body, err = helps.TranslateRequestWithCodexMultiAgentV2(ctx, opts.Headers, e.cfg, from, target.format, baseModel, req.Payload, stream, translationOptions)
	if err != nil {
		return target, nil, nil, err
	}
	// The payload and thinking helpers return new slices on edits. Share the
	// read-only translation when both views refer to the same input bytes.
	baseline = body
	if distinct {
		baseline, err = helps.TranslateRequestWithCodexMultiAgentV2(ctx, opts.Headers, e.cfg, from, target.format, baseModel, original, stream, translationOptions)
		if err != nil {
			return target, nil, nil, err
		}
	}
	if streaming && target.format == sdktranslator.FormatOpenAIResponse && gjson.GetBytes(body, "stream").Type != gjson.True {
		body, err = sjson.SetBytes(body, "stream", true)
		if err != nil {
			return target, nil, nil, err
		}
	}

	body, authority := helps.ApplyPayloadConfigWithThinkingAuthority(e.cfg, baseModel, target.format.String(), "", body, baseline, requestedModel, from.String())
	if target.format == sdktranslator.FormatOpenAIResponse {
		// Do not let a later effort update undo a Payload override or filter.
		// The independent deadline renewal stays on its original input item.
		if authority.Effort {
			body = thinking.StripOverriddenCodexEffort(body)
		} else if from == sdktranslator.FormatOpenAIResponse && (!compact || distinct && openairesponses.HasPersistentDeadline(req.Payload)) {
			// A native continuation uses the working request's own effort.
			authority.Effort = true
		}
		if textOnly {
			body = helps.NormalizeResponsesToolResultsTextOnly(body)
		}
		if compact {
			if updated, errDelete := sjson.DeleteBytes(body, "stream"); errDelete == nil {
				body = updated
			}
		}
	} else {
		// A collapsed timeline supersedes the original top-level effort. The
		// final Chat field still goes through model validation and suffix handling.
		authority.Effort = authority.Effort || updatedEffort
		if textOnly {
			body = helps.NormalizeOpenAIToolResultsTextOnly(body)
		}
	}
	body, err = helps.ApplyRequestThinking(body, req, opts, from.String(), target.format.String(), e.Identifier(), authority)
	if err == nil && target.format == sdktranslator.FormatOpenAIResponse && codexaudio.MayContainAudio(body) {
		baseURL, _ := e.resolveCredentials(auth)
		if helps.UsesResponsesAudio(nil, baseURL) {
			body, err = prepareCodexAudio(ctx, body, nil, baseURL)
		}
	}
	if err == nil && target.nativeVideo {
		if gjson.GetBytes(body, "stream").Bool() != streaming {
			return target, nil, nil, statusErr{code: http.StatusBadRequest, skipAuthResult: true, msg: "native video stream setting conflicts with the requested transport"}
		}
		err = codexvideo.ValidateNative(req.Payload, body)
	}
	return target, baseline, body, err
}

func (e *OpenAICompatExecutor) Execute(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (resp cliproxyexecutor.Response, err error) {
	baseModel := thinking.ParseSuffix(req.Model).ModelName

	reporter := helps.NewUsageReporter(ctx, e.Identifier(), baseModel, auth)
	defer reporter.TrackFailure(ctx, &err)

	baseURL, apiKey := e.resolveCredentials(auth)
	if baseURL == "" {
		err = statusErr{code: http.StatusUnauthorized, msg: "missing provider baseURL"}
		return
	}

	from := opts.SourceFormat
	multiAgentResponse := helps.CodexPlaintextResponsePolicy(ctx, opts.Headers, e.cfg, from)
	originalPayloadSource := req.Payload
	if len(opts.OriginalRequest) > 0 {
		originalPayloadSource = opts.OriginalRequest
	}
	originalPayload := originalPayloadSource
	target, originalTranslated, translated, err := e.preparePayload(ctx, auth, req, opts, baseModel, originalPayload, false)
	if err != nil {
		return resp, err
	}
	to := target.format
	url := strings.TrimSuffix(baseURL, "/") + target.endpoint
	translated = helps.ApplyServiceTierPolicy(ctx, e.cfg, auth, baseModel, originalPayloadSource, originalTranslated, translated, nil, reporter)
	if to == sdktranslator.FormatOpenAIResponse {
		reporter.SetCodexClientRequest(req, opts, usage.TransportHTTP)
		reporter.SetCodexOutbound(translated, from.String())
	} else {
		reporter.SetCompatChatRequest(req, opts, translated, usage.TransportHTTP)
	}
	bodyReader := cliproxyexecutor.NewReleasableReadCloser(translated, nil)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bodyReader)
	if err != nil {
		return resp, err
	}
	httpReq.ContentLength = int64(bodyReader.Len())
	originalRef, translatedRef, unregisterBodies := helps.RequestBodyRefs(ctx, opts, originalPayload, translated)
	defer unregisterBodies()
	defer originalRef.Release()
	defer translatedRef.Release()
	originalPayload = nil
	originalPayloadSource = nil
	originalTranslated = nil
	translated = nil
	req.Payload = nil
	opts.OriginalRequest = nil
	httpReq.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+apiKey)
	}
	httpReq.Header.Set("User-Agent", "cli-proxy-openai-compat")
	var attrs map[string]string
	if auth != nil {
		attrs = auth.Attributes
	}
	util.ApplyCustomHeadersFromAttrs(httpReq, attrs)
	var authID, authLabel, authType, authValue string
	if auth != nil {
		authID = auth.ID
		authLabel = auth.Label
		authType, authValue = auth.AccountInfo()
	}
	helps.RecordAPIRequest(ctx, e.cfg, helps.UpstreamRequestLog{
		URL:       url,
		Method:    http.MethodPost,
		Headers:   httpReq.Header.Clone(),
		Body:      translatedRef.Bytes(),
		Provider:  e.Identifier(),
		AuthID:    authID,
		AuthLabel: authLabel,
		AuthType:  authType,
		AuthValue: authValue,
	})

	httpClient := helps.NewProxyAwareHTTPClient(ctx, e.cfg, auth, 0)
	if target.nativeVideo {
		httpClient = helps.VideoHTTPClient(httpClient)
	}
	if to == sdktranslator.FormatOpenAIResponse {
		reporter.BindResponseDeadlines(httpReq, &e.deadlines)
	}
	httpResp, err := reporter.DoUpstreamHTTPRequest(httpClient, httpReq)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return resp, err
	}
	defer func() {
		if errClose := httpResp.Body.Close(); errClose != nil {
			log.Errorf("openai compat executor: close response body error: %v", errClose)
		}
	}()
	if to == sdktranslator.FormatOpenAIResponse || reporter.HasPersistentControls() {
		reporter.ObserveHTTPResponse(httpResp.StatusCode, httpResp.Header)
	}
	helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		b, _ := io.ReadAll(httpResp.Body)
		helps.AppendAPIResponseChunk(ctx, e.cfg, b)
		helps.LogWithRequestID(ctx).Debugf("request error, error status: %d, error message: %s", httpResp.StatusCode, helps.SummarizeErrorBody(httpResp.Header.Get("Content-Type"), b))
		err = target.upstreamError(httpResp.StatusCode, b)
		return resp, err
	}
	body, err := io.ReadAll(httpResp.Body)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return resp, err
	}
	helps.AppendAPIResponseChunk(ctx, e.cfg, body)
	if target.nativeVideo {
		if !gjson.ValidBytes(body) || gjson.GetBytes(body, "choices").Exists() {
			return resp, statusErr{code: http.StatusBadGateway, skipAuthResult: true, msg: "expected a native Responses result for video input"}
		}
		if gjson.GetBytes(body, "status").Str == "failed" || helps.IsJSONStreamProtocolError(body) {
			return resp, target.upstreamError(http.StatusOK, body)
		}
	}
	if to == sdktranslator.FormatOpenAIResponse {
		reporter.ObserveResponsesJSON(body)
	} else {
		reporter.ObserveCompatChatEffort(body)
		reporter.Publish(ctx, helps.ParseOpenAIUsage(body))
	}
	// Ensure we at least record the request even if upstream doesn't return usage
	reporter.EnsurePublished(ctx)
	// Translate response back to source format when needed
	var param any
	out := multiAgentResponse.TranslateNonStream(ctx, to, from, req.Model, originalRef.Bytes(), translatedRef.Bytes(), body, &param)
	resp = cliproxyexecutor.Response{Payload: out, Headers: httpResp.Header.Clone()}
	return resp, nil
}

func (e *OpenAICompatExecutor) ExecuteStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (_ *cliproxyexecutor.StreamResult, err error) {
	baseModel := thinking.ParseSuffix(req.Model).ModelName

	reporter := helps.NewUsageReporter(ctx, e.Identifier(), baseModel, auth)
	defer reporter.TrackFailure(ctx, &err)

	baseURL, apiKey := e.resolveCredentials(auth)
	if baseURL == "" {
		err = statusErr{code: http.StatusUnauthorized, msg: "missing provider baseURL"}
		return nil, err
	}

	from := opts.SourceFormat
	multiAgentResponse := helps.CodexPlaintextResponsePolicy(ctx, opts.Headers, e.cfg, from)
	originalPayloadSource := req.Payload
	if len(opts.OriginalRequest) > 0 {
		originalPayloadSource = opts.OriginalRequest
	}
	originalPayload := originalPayloadSource
	target, originalTranslated, translated, err := e.preparePayload(ctx, auth, req, opts, baseModel, originalPayload, true)
	if err != nil {
		return nil, err
	}
	to := target.format
	if to == sdktranslator.FormatOpenAI {
		// Request usage data in the final streaming chunk so that token statistics
		// are captured even when the upstream is an OpenAI-compatible provider.
		translated, _ = sjson.SetBytes(translated, "stream_options.include_usage", true)
	}

	url := strings.TrimSuffix(baseURL, "/") + target.endpoint
	translated = helps.ApplyServiceTierPolicy(ctx, e.cfg, auth, baseModel, originalPayloadSource, originalTranslated, translated, nil, reporter)
	if to == sdktranslator.FormatOpenAIResponse {
		reporter.SetCodexClientRequest(req, opts, usage.TransportSSE)
		reporter.SetCodexOutbound(translated, from.String())
	} else {
		reporter.SetCompatChatRequest(req, opts, translated, usage.TransportSSE)
	}
	bodyReader := cliproxyexecutor.NewReleasableReadCloser(translated, nil)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bodyReader)
	if err != nil {
		return nil, err
	}
	httpReq.ContentLength = int64(bodyReader.Len())
	originalRef, translatedRef, unregisterBodies := helps.RequestBodyRefs(ctx, opts, originalPayload, translated)
	cleanupBodies := func() {
		unregisterBodies()
		originalRef.Release()
		translatedRef.Release()
	}
	originalPayload = nil
	originalPayloadSource = nil
	originalTranslated = nil
	translated = nil
	req.Payload = nil
	opts.OriginalRequest = nil
	httpReq.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+apiKey)
	}
	httpReq.Header.Set("User-Agent", "cli-proxy-openai-compat")
	var attrs map[string]string
	if auth != nil {
		attrs = auth.Attributes
	}
	util.ApplyCustomHeadersFromAttrs(httpReq, attrs)
	httpReq.Header.Set("Accept", "text/event-stream")
	httpReq.Header.Set("Cache-Control", "no-cache")
	var authID, authLabel, authType, authValue string
	if auth != nil {
		authID = auth.ID
		authLabel = auth.Label
		authType, authValue = auth.AccountInfo()
	}
	helps.RecordAPIRequest(ctx, e.cfg, helps.UpstreamRequestLog{
		URL:       url,
		Method:    http.MethodPost,
		Headers:   httpReq.Header.Clone(),
		Body:      translatedRef.Bytes(),
		Provider:  e.Identifier(),
		AuthID:    authID,
		AuthLabel: authLabel,
		AuthType:  authType,
		AuthValue: authValue,
	})

	httpClient := helps.NewProxyAwareHTTPClient(ctx, e.cfg, auth, 0)
	if target.nativeVideo {
		httpClient = helps.VideoHTTPClient(httpClient)
	}
	if to == sdktranslator.FormatOpenAIResponse {
		reporter.BindResponseDeadlines(httpReq, &e.deadlines)
	}
	httpResp, err := reporter.DoUpstreamHTTPRequest(httpClient, httpReq)
	if err != nil {
		cleanupBodies()
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return nil, err
	}
	if to == sdktranslator.FormatOpenAIResponse || reporter.HasPersistentControls() {
		reporter.ObserveHTTPResponse(httpResp.StatusCode, httpResp.Header)
	}
	helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		defer cleanupBodies()
		b, _ := io.ReadAll(httpResp.Body)
		helps.AppendAPIResponseChunk(ctx, e.cfg, b)
		helps.LogWithRequestID(ctx).Debugf("request error, error status: %d, error message: %s", httpResp.StatusCode, helps.SummarizeErrorBody(httpResp.Header.Get("Content-Type"), b))
		if errClose := httpResp.Body.Close(); errClose != nil {
			log.Errorf("openai compat executor: close response body error: %v", errClose)
		}
		err = target.upstreamError(httpResp.StatusCode, b)
		return nil, err
	}
	helps.ReleaseRequestBodyAfterStreamEstablished(ctx, opts)
	out := make(chan cliproxyexecutor.StreamChunk)
	go func() {
		defer close(out)
		defer cleanupBodies()
		defer func() {
			if errClose := httpResp.Body.Close(); errClose != nil {
				log.Errorf("openai compat executor: close response body error: %v", errClose)
			}
		}()
		scanner := bufio.NewScanner(httpResp.Body)
		scanner.Buffer(nil, 52_428_800) // 50MB
		scanner.Split(helps.ScanSSEFrames)
		var param any
		var streamUsage helps.StreamUsageBuffer
		markerRequested := metadataBool(opts.Metadata, cliproxyexecutor.StreamTerminalMarkerMetadataKey)
		var translatedTerminal helps.ResponsesTerminalTracker
		sendChunk := func(chunk cliproxyexecutor.StreamChunk) bool {
			if ctx.Err() != nil {
				return false
			}
			select {
			case out <- chunk:
				return true
			case <-ctx.Done():
				return false
			}
		}
		failStream := func(streamErr error) {
			helps.RecordAPIResponseError(ctx, e.cfg, streamErr)
			reporter.PublishFailure(ctx, streamErr)
			sendChunk(cliproxyexecutor.StreamChunk{Err: streamErr})
		}
		for scanner.Scan() {
			frame := scanner.Bytes()
			helps.AppendAPIResponseChunk(ctx, e.cfg, frame)
			events := helps.ParseOpenAIStreamFrame(frame)
			for _, event := range events {
				if event.Err != nil {
					if to == sdktranslator.FormatOpenAIResponse {
						event.Err = helps.OpenAICompatResponsesError(event.Err)
					}
					if failure, ok := event.Err.(interface{ ResponseBody() []byte }); target.nativeVideo && ok {
						if data := failure.ResponseBody(); helps.CodexTerminalErrorNode(data).Exists() {
							event.Err = target.upstreamError(http.StatusOK, data)
						}
					}
					failStream(event.Err)
					return
				}
				terminal := helps.IsOpenAIStreamTerminal(event.Data)
				var line []byte
				if to == sdktranslator.FormatOpenAIResponse {
					if target.nativeVideo && gjson.GetBytes(event.Data, "choices").Exists() {
						failStream(statusErr{code: http.StatusBadGateway, skipAuthResult: true, msg: "expected native Responses events for video input"})
						return
					}
					// Responses terminates on its own envelope, without Chat's [DONE].
					if terminal {
						failStream(helps.IncompleteStreamError("openai-compatible"))
						return
					}
					reporter.ObserveResponsesEvent(event, &translatedTerminal)
					streamUsage.ObserveResponsesUsage(event.Data)
					terminal = translatedTerminal.Seen
					var rawFrame []byte
					if len(events) == 1 {
						rawFrame = frame
					}
					var errFrame error
					line, errFrame = helps.OpenAICompatResponsesFrame(rawFrame, event.Data, terminal)
					if errFrame != nil {
						failStream(errFrame)
						return
					}
				} else {
					line = append([]byte("data: "), event.Data...)
					reporter.ObserveCompatChatEffort(event.Data)
					streamUsage.ObserveOpenAIStream(line)
				}
				if terminal && scanner.Err() != nil {
					failStream(scanner.Err())
					return
				}
				chunks := multiAgentResponse.TranslateStream(ctx, to, from, req.Model, originalRef.Bytes(), translatedRef.Bytes(), line, &param)
				for i := range chunks {
					if from == sdktranslator.FormatOpenAIResponse && to != sdktranslator.FormatOpenAIResponse && !translatedTerminal.Seen {
						if errFrame := translatedTerminal.Observe(chunks[i]); errFrame != nil {
							failStream(errFrame)
							return
						}
					}
					if !sendChunk(cliproxyexecutor.StreamChunk{Payload: chunks[i]}) {
						return
					}
				}
				if terminal && from == sdktranslator.FormatOpenAIResponse && !translatedTerminal.Seen {
					failStream(helps.IncompleteStreamError("openai-compatible"))
					return
				}
				if terminal {
					streamUsage.Publish(ctx, reporter)
					reporter.EnsurePublished(ctx)
					if markerRequested {
						sendChunk(cliproxyexecutor.SuccessfulStreamTerminalChunk())
					}
					return
				}
			}
		}
		if errScan := scanner.Err(); errScan != nil {
			failStream(errScan)
		} else {
			failStream(helps.IncompleteStreamError("openai-compatible"))
		}
	}()
	return &cliproxyexecutor.StreamResult{Headers: httpResp.Header.Clone(), Chunks: out}, nil
}

func (e *OpenAICompatExecutor) CountTokens(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	if codexvideo.Inspect(req.Payload) != codexvideo.None {
		return cliproxyexecutor.Response{}, statusErr{code: http.StatusBadRequest, skipAuthResult: true, msg: "local Chat token counting does not support native video input"}
	}
	baseModel := thinking.ParseSuffix(req.Model).ModelName

	from := opts.SourceFormat
	to := sdktranslator.FromString("openai")
	translated, err := helps.TranslateRequestWithCodexMultiAgentV2(ctx, opts.Headers, e.cfg, from, to, baseModel, req.Payload, false, helps.TranslationOptions(req))
	if err != nil {
		return cliproxyexecutor.Response{}, err
	}

	modelForCounting := baseModel

	translated, err = helps.ApplyRequestThinking(translated, req, opts, from.String(), to.String(), e.Identifier())
	if err != nil {
		return cliproxyexecutor.Response{}, err
	}

	enc, err := helps.TokenizerForModel(modelForCounting)
	if err != nil {
		return cliproxyexecutor.Response{}, fmt.Errorf("openai compat executor: tokenizer init failed: %w", err)
	}

	count, err := helps.CountOpenAIChatTokens(enc, translated)
	if err != nil {
		return cliproxyexecutor.Response{}, fmt.Errorf("openai compat executor: token counting failed: %w", err)
	}

	usageJSON := helps.BuildOpenAIUsageJSON(count)
	translatedUsage := sdktranslator.TranslateTokenCount(ctx, to, from, count, usageJSON)
	return cliproxyexecutor.Response{Payload: translatedUsage}, nil
}

// Refresh is a no-op for API-key based compatibility providers.
func (e *OpenAICompatExecutor) Refresh(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	log.Debugf("openai compat executor: refresh called")
	_ = ctx
	return auth, nil
}

func (e *OpenAICompatExecutor) resolveCredentials(auth *cliproxyauth.Auth) (baseURL, apiKey string) {
	if auth == nil {
		return "", ""
	}
	if auth.Attributes != nil {
		baseURL = strings.TrimSpace(auth.Attributes["base_url"])
		apiKey = strings.TrimSpace(auth.Attributes["api_key"])
	}
	return
}

func (e *OpenAICompatExecutor) resolveCompatConfig(auth *cliproxyauth.Auth) *config.OpenAICompatibility {
	if auth == nil || e.cfg == nil {
		return nil
	}
	if ref, ok := e.cfg.APICredentialByID(auth.Attributes["config_id"]); ok && ref.Parent != nil {
		if key, ok := ref.Value.(*config.OpenAICompatibilityAPIKey); ok {
			return config.EffectiveOpenAIEntry(ref.Parent, key)
		}
		return ref.Parent
	}
	candidates := make([]string, 0, 3)
	if auth.Attributes != nil {
		if v := strings.TrimSpace(auth.Attributes["compat_name"]); v != "" {
			candidates = append(candidates, v)
		}
		if v := strings.TrimSpace(auth.Attributes["provider_key"]); v != "" {
			candidates = append(candidates, v)
		}
	}
	if v := strings.TrimSpace(auth.Provider); v != "" {
		candidates = append(candidates, v)
	}
	for i := range e.cfg.OpenAICompatibility {
		compat := &e.cfg.OpenAICompatibility[i]
		if compat.Disabled {
			continue
		}
		for _, candidate := range candidates {
			if candidate != "" && strings.EqualFold(strings.TrimSpace(candidate), compat.Name) {
				return config.EffectiveOpenAIKey(compat, auth.Attributes["config_id"], auth.Attributes["api_key"])
			}
		}
	}
	return nil
}

func (e *OpenAICompatExecutor) overrideModel(payload []byte, model string) []byte {
	if len(payload) == 0 || model == "" {
		return payload
	}
	payload, _ = sjson.SetBytes(payload, "model", model)
	return payload
}

type statusErr struct {
	codexLimit     helps.CodexLimit
	code           int
	msg            string
	responseBody   string
	retryAfter     *time.Duration
	skipAuthResult bool
	retryOtherAuth bool
	localPolicy    string
}

func (e statusErr) Error() string {
	if e.msg != "" {
		return e.msg
	}
	return fmt.Sprintf("status %d", e.code)
}
func (e statusErr) StatusCode() int { return e.code }
func (e statusErr) ResponseBody() []byte {
	if e.responseBody != "" {
		return []byte(e.responseBody)
	}
	return []byte(e.msg)
}
func (e statusErr) RetryAfter() *time.Duration { return e.retryAfter }
func (e statusErr) SkipAuthResult() bool       { return e.skipAuthResult }
func (e statusErr) RetryOtherAuth() bool       { return e.retryOtherAuth }
func (e statusErr) LocalPolicyReason() string  { return e.localPolicy }
func (e statusErr) Headers() http.Header {
	if e.retryAfter == nil {
		return nil
	}
	delay := *e.retryAfter
	if delay < 0 {
		delay = 0
	}
	seconds := int64(delay / time.Second)
	if delay%time.Second != 0 {
		seconds++
	}
	return http.Header{"Retry-After": []string{fmt.Sprintf("%d", seconds)}}
}

// SupportsCodexClientTools reports client search and freeform patch support.
func (*OpenAICompatExecutor) SupportsCodexClientTools() bool { return true }

// SupportsCodexVideoResponses advertises native video passthrough to the auth manager.
func (*OpenAICompatExecutor) SupportsCodexVideoResponses() bool { return true }
