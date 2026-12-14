package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
)

const (
	codexOpenAIImageSourceFormat     = "openai-image"
	codexOpenAIImageGenerations      = "images/generations"
	codexOpenAIImageEdits            = "images/edits"
	codexOpenAIImageMaxResponseBytes = 128 << 20
	codexOpenAIImageMaxErrorBytes    = 1 << 20
	codexOpenAIImageMaxSSEFrameBytes = 50 << 20
)

func isCodexOpenAIImageRequest(opts cliproxyexecutor.Options) bool {
	return strings.EqualFold(strings.TrimSpace(opts.SourceFormat.String()), codexOpenAIImageSourceFormat)
}

func codexOpenAIImageEndpoint(opts cliproxyexecutor.Options) (string, error) {
	switch strings.Trim(strings.ToLower(strings.TrimSpace(opts.Alt)), "/") {
	case codexOpenAIImageGenerations:
		return "/images/generations", nil
	case codexOpenAIImageEdits:
		return "/images/edits", nil
	default:
		return "", statusErr{code: http.StatusBadRequest, msg: "unsupported native image endpoint"}
	}
}

func readCodexOpenAIImageResponseBody(body io.Reader, maxBytes int64) ([]byte, error) {
	if body == nil {
		return nil, statusErr{code: http.StatusBadGateway, msg: "codex image response body is nil", skipAuthResult: true}
	}
	if maxBytes < 1 {
		return nil, statusErr{code: http.StatusBadGateway, msg: "codex image response limit is invalid", skipAuthResult: true}
	}
	payload, err := io.ReadAll(io.LimitReader(body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(payload)) > maxBytes {
		return nil, statusErr{
			code:           http.StatusBadGateway,
			msg:            fmt.Sprintf("codex image response exceeds %d bytes", maxBytes),
			skipAuthResult: true,
		}
	}
	return payload, nil
}

func codexPrepareOpenAIImageBody(req cliproxyexecutor.Request, stream bool) ([]byte, string, error) {
	if !json.Valid(req.Payload) {
		return nil, "", statusErr{code: http.StatusBadRequest, msg: "invalid image request JSON"}
	}
	model := strings.TrimSpace(req.Model)
	if model == "" {
		model = strings.TrimSpace(gjson.GetBytes(req.Payload, "model").String())
	}
	if model == "" {
		return nil, "", statusErr{code: http.StatusBadRequest, msg: "model is required"}
	}
	streamMode := helps.CodexStreamRemove
	if stream {
		streamMode = helps.CodexStreamForceEnabled
	}
	body, err := helps.RewriteCodexRequestEnvelope(req.Payload, helps.CodexRequestRewriteOptions{
		Model:  model,
		Stream: streamMode,
	})
	if err != nil {
		return nil, "", statusErr{code: http.StatusBadRequest, msg: err.Error()}
	}
	return body, model, nil
}

func (e *CodexExecutor) executeOpenAIImage(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (resp cliproxyexecutor.Response, err error) {
	endpoint, err := codexOpenAIImageEndpoint(opts)
	if err != nil {
		return resp, err
	}
	body, model, err := codexPrepareOpenAIImageBody(req, false)
	if err != nil {
		return resp, err
	}
	if cliproxyauth.AuthDisablesImageGeneration(e.cfg, auth, e.Identifier()) {
		return resp, disabledImageGenerationToolError(e.cfg)
	}

	apiKey, baseURL := codexCreds(auth, e.cfg)
	reporter := helps.NewUsageReporter(ctx, e.Identifier(), model, auth, false)
	defer reporter.TrackFailure(ctx, &err)
	reporter.SetCodexClientRequest(req, opts, usage.TransportHTTP)

	originalPayload := req.Payload
	if len(opts.OriginalRequest) > 0 {
		originalPayload = opts.OriginalRequest
	}
	url := strings.TrimSuffix(baseURL, "/") + endpoint
	httpReq, upstreamBody, identityState, err := e.cacheHelper(ctx, sdktranslator.FromString(codexOpenAIImageSourceFormat), url, auth, req, opts, originalPayload, body, true)
	if err != nil {
		return resp, err
	}
	if err = applyCodexDirectImageHeaders(httpReq, auth, apiKey, false, e.cfg, e.codexPreparedSessionIdentity(ctx, req, opts).forAuth(auth).Policy); err != nil {
		return resp, err
	}
	applyCodexIdentityConfuseHeaders(httpReq.Header, &identityState)
	upstreamBody, err = e.applyCodexHTTPSessionIdentity(ctx, auth, req, opts, httpReq, upstreamBody, &identityState)
	if err != nil {
		return resp, err
	}
	body = nil
	originalPayload = nil
	dropCodexRawRequestCopies(&req, &opts)
	reporter.SetRequestServiceTierFromPayload(upstreamBody)
	recordCodexOpenAIImageRequest(ctx, e, auth, url, httpReq.Header.Clone(), upstreamBody)
	upstreamBody = nil

	httpResp, err := helps.DoUpstreamHTTPRequest(reporter.TrackHTTPClient(e.newCodexHTTPClient(ctx, auth, true)), httpReq)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return resp, err
	}
	defer func() {
		if errClose := httpResp.Body.Close(); errClose != nil {
			log.Errorf("codex executor: close native image response body error: %v", errClose)
		}
	}()
	reporter.ObserveHTTPResponse(httpResp.StatusCode, httpResp.Header)
	helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
	maxResponseBytes := int64(codexOpenAIImageMaxResponseBytes)
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		maxResponseBytes = codexOpenAIImageMaxErrorBytes
	}
	data, readErr := readCodexOpenAIImageResponseBody(httpResp.Body, maxResponseBytes)
	if readErr != nil {
		reporter.ObserveCodexReadError(ctx, readErr)
		helps.RecordAPIResponseError(ctx, e.cfg, readErr)
		return resp, readErr
	}
	upstreamData := data
	reporter.ObserveCodexResponse(upstreamData, "json")
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		upstreamData = codexauth.SanitizeAgentIdentityErrorBody(authMetadata(auth), upstreamData)
		helps.AppendAPIResponseChunk(ctx, e.cfg, upstreamData)
		helps.DebugCodexResponseError(ctx, httpResp.StatusCode, httpResp.Header.Get("Content-Type"), upstreamData)
		clientBody := applyCodexIdentityExposeResponsePayload(upstreamData, identityState)
		err = newCodexStatusErr(httpResp.StatusCode, clientBody, httpResp.Header)
		return resp, err
	}
	helps.AppendAPIResponseChunk(ctx, e.cfg, upstreamData)
	reporter.ObserveTokenEvent(helps.IsOpenAIImageTokenEvent(upstreamData))
	reporter.Publish(ctx, helps.ParseOpenAIUsage(upstreamData))
	reporter.EnsurePublished(ctx)
	clientData := applyCodexIdentityExposeResponsePayload(upstreamData, identityState)
	identityState.transform.ObserveReturned(clientData)
	return cliproxyexecutor.Response{Payload: clientData, Headers: codexSuccessfulResponseHeaders(auth, httpResp.Header)}, nil
}

func (e *CodexExecutor) executeOpenAIImageStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (_ *cliproxyexecutor.StreamResult, err error) {
	endpoint, err := codexOpenAIImageEndpoint(opts)
	if err != nil {
		return nil, err
	}
	body, model, err := codexPrepareOpenAIImageBody(req, true)
	if err != nil {
		return nil, err
	}
	if cliproxyauth.AuthDisablesImageGeneration(e.cfg, auth, e.Identifier()) {
		return nil, disabledImageGenerationToolError(e.cfg)
	}

	apiKey, baseURL := codexCreds(auth, e.cfg)
	reporter := helps.NewUsageReporter(ctx, e.Identifier(), model, auth, true)
	defer reporter.TrackFailure(ctx, &err)
	reporter.SetCodexClientRequest(req, opts, usage.TransportSSE)

	originalPayload := req.Payload
	if len(opts.OriginalRequest) > 0 {
		originalPayload = opts.OriginalRequest
	}
	url := strings.TrimSuffix(baseURL, "/") + endpoint
	httpReq, upstreamBody, identityState, err := e.cacheHelper(ctx, sdktranslator.FromString(codexOpenAIImageSourceFormat), url, auth, req, opts, originalPayload, body, true)
	if err != nil {
		return nil, err
	}
	if err = applyCodexDirectImageHeaders(httpReq, auth, apiKey, true, e.cfg, e.codexPreparedSessionIdentity(ctx, req, opts).forAuth(auth).Policy); err != nil {
		return nil, err
	}
	applyCodexIdentityConfuseHeaders(httpReq.Header, &identityState)
	upstreamBody, err = e.applyCodexHTTPSessionIdentity(ctx, auth, req, opts, httpReq, upstreamBody, &identityState)
	if err != nil {
		return nil, err
	}
	body = nil
	originalPayload = nil
	dropCodexRawRequestCopies(&req, &opts)
	reporter.SetRequestServiceTierFromPayload(upstreamBody)
	recordCodexOpenAIImageRequest(ctx, e, auth, url, httpReq.Header.Clone(), upstreamBody)
	upstreamBody = nil

	httpResp, err := helps.DoUpstreamHTTPRequest(reporter.TrackHTTPClient(e.newCodexHTTPClient(ctx, auth, true)), httpReq)
	bootstrapPolicy := e.codexPreparedSessionIdentity(ctx, req, opts)
	probe := helps.NewCodexBootstrapProbe(bootstrapPolicy.StreamBootstrapTimeout)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return nil, err
	}
	reporter.ObserveHTTPResponse(httpResp.StatusCode, httpResp.Header)
	helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		data, readErr := readCodexOpenAIImageResponseBody(httpResp.Body, codexOpenAIImageMaxErrorBytes)
		if errClose := httpResp.Body.Close(); errClose != nil {
			log.Errorf("codex executor: close native image response body error: %v", errClose)
		}
		if readErr != nil {
			helps.RecordAPIResponseError(ctx, e.cfg, readErr)
			return nil, readErr
		}
		reporter.ObserveCodexResponse(data, "json")
		upstreamBody := codexauth.SanitizeAgentIdentityErrorBody(authMetadata(auth), data)
		helps.AppendAPIResponseChunk(ctx, e.cfg, upstreamBody)
		helps.DebugCodexResponseError(ctx, httpResp.StatusCode, httpResp.Header.Get("Content-Type"), upstreamBody)
		clientBody := applyCodexIdentityExposeResponsePayload(upstreamBody, identityState)
		err = newCodexStatusErr(httpResp.StatusCode, clientBody, httpResp.Header)
		return nil, err
	}

	if bootstrapPolicy.StreamBootstrapBuffering && helps.RequestBodyReplayable(ctx, opts) {
		bodyReplay, failure, errProbe := probe.ProbeSSE(ctx, httpResp.Body, func() bool {
			return helps.RequestBodyReplayable(ctx, opts)
		})
		if errProbe != nil || failure != nil {
			if errClose := httpResp.Body.Close(); errClose != nil {
				log.Errorf("codex executor: close image bootstrap response body error: %v", errClose)
			}
			if errProbe != nil {
				helps.RecordAPIResponseError(ctx, e.cfg, errProbe)
				return nil, errProbe
			}
			failure.ObserveUsage(reporter)
			upstreamError := codexauth.SanitizeAgentIdentityErrorBody(authMetadata(auth), failure.Payload)
			helps.AppendAPIResponseChunk(ctx, e.cfg, upstreamError)
			clientError := applyCodexIdentityExposeResponsePayload(upstreamError, identityState)
			return nil, newCodexBootstrapStatusErr(failure.Status, clientError, httpResp.Header)
		}
		httpResp.Body = bodyReplay
	}
	helps.ReleaseRequestBodyAfterStreamEstablished(ctx, opts)
	out := make(chan cliproxyexecutor.StreamChunk, cliproxyexecutor.StreamBufferSize)
	if probe.TimedOut() {
		out <- cliproxyexecutor.BootstrapCommitStreamChunk()
	}
	go func() {
		defer close(out)
		defer func() {
			if errClose := httpResp.Body.Close(); errClose != nil {
				log.Errorf("codex executor: close native image response body error: %v", errClose)
			}
		}()
		frameBuffer := helps.NewSSEFrameBuffer(codexOpenAIImageMaxSSEFrameBytes)
		readBuffer := make([]byte, 64*1024)
		var streamUsage helps.StreamUsageBuffer
		markerRequested := metadataBool(opts.Metadata, cliproxyexecutor.StreamTerminalMarkerMetadataKey)
		terminalSeen := false
		classifyFrame := func(events []helps.OpenAIStreamEvent, observe bool) error {
			for _, event := range events {
				payload := codexImageEventData(event)
				if observe {
					observeCodexImageEvent(reporter, event, payload)
				}
				if terminalErr, ok := codexTerminalStreamError(payload, httpResp.Header); ok {
					return terminalErr
				}
				if event.Err != nil {
					return event.Err
				}
			}
			return nil
		}
		for {
			bytesRead, readErr := httpResp.Body.Read(readBuffer)
			frames, frameErr := frameBuffer.Feed(readBuffer[:bytesRead], errors.Is(readErr, io.EOF))
			if frameErr != nil {
				helps.RecordAPIResponseError(ctx, e.cfg, frameErr)
				reporter.PublishFailure(ctx, frameErr)
				_ = emitCodexOpenAIImageStreamChunk(ctx, out, cliproxyexecutor.StreamChunk{Err: frameErr})
				return
			}
			for _, frame := range frames {
				upstreamFrame := frame
				clientFrame := applyCodexIdentityExposeResponsePayload(upstreamFrame, identityState)
				events := helps.ParseOpenAIStreamFrame(clientFrame)
				// Observe the same joined records as the SSE classifier. Avoid
				// decoding a second copy of large image frames in the common case.
				unchanged := bytes.Equal(clientFrame, upstreamFrame)
				if !unchanged {
					for _, event := range helps.ParseOpenAIStreamFrame(upstreamFrame) {
						observeCodexImageEvent(reporter, event, codexImageEventData(event))
					}
				}
				frameErr := classifyFrame(events, unchanged)
				if frameErr != nil {
					upstreamFrame = codexauth.SanitizeAgentIdentityErrorBody(authMetadata(auth), upstreamFrame)
					sanitizedClientFrame := applyCodexIdentityExposeResponsePayload(upstreamFrame, identityState)
					if sanitizedErr := classifyFrame(helps.ParseOpenAIStreamFrame(sanitizedClientFrame), false); sanitizedErr != nil {
						frameErr = sanitizedErr
					}
					helps.AppendAPIResponseChunk(ctx, e.cfg, upstreamFrame)
					helps.RecordAPIResponseError(ctx, e.cfg, frameErr)
					reporter.PublishFailure(ctx, frameErr)
					_ = emitCodexOpenAIImageStreamChunk(ctx, out, cliproxyexecutor.StreamChunk{Err: frameErr})
					return
				}
				helps.AppendAPIResponseChunk(ctx, e.cfg, upstreamFrame)
				terminal := false
				for _, event := range events {
					if !reporter.IsTTFTSet() {
						reporter.ObserveTokenEvent(helps.IsOpenAIImageTokenEvent(event.Data))
					}
					streamUsage.ObserveOpenAIStream(event.Data)
					terminal = terminal || helps.IsOpenAIStreamTerminal(event.Data) || isCodexSuccessfulCompletion(event.Data) || helps.IsCodexPartialResponse(event.Data)
				}
				terminalSeen = terminalSeen || terminal
				if !emitCodexOpenAIImageStreamChunk(ctx, out, cliproxyexecutor.StreamChunk{Payload: clientFrame}) {
					if detail, ok := streamUsage.Detail(); terminalSeen && ok {
						reporter.PublishFailureWithUsage(ctx, detail, ctx.Err())
					} else {
						reporter.PublishFailure(ctx, ctx.Err())
					}
					return
				}
				identityState.transform.ObserveReturned(clientFrame)
				if markerRequested && terminal && (readErr == nil || errors.Is(readErr, io.EOF)) {
					streamUsage.Publish(ctx, reporter)
					reporter.EnsurePublished(ctx)
					_ = emitCodexOpenAIImageStreamChunk(ctx, out, cliproxyexecutor.SuccessfulStreamTerminalChunk())
					return
				}
			}
			if readErr == nil {
				continue
			}
			if errors.Is(readErr, io.EOF) {
				if terminalSeen {
					streamUsage.Publish(ctx, reporter)
					reporter.EnsurePublished(ctx)
					if markerRequested {
						_ = emitCodexOpenAIImageStreamChunk(ctx, out, cliproxyexecutor.SuccessfulStreamTerminalChunk())
					}
					return
				}
				reporter.ObserveCodexReadError(ctx, io.EOF)
				streamErr := helps.IncompleteStreamError("codex image")
				helps.RecordAPIResponseError(ctx, e.cfg, streamErr)
				reporter.PublishFailure(ctx, streamErr)
				_ = emitCodexOpenAIImageStreamChunk(ctx, out, cliproxyexecutor.StreamChunk{Err: streamErr})
				return
			}
			reporter.ObserveCodexReadError(ctx, readErr)
			helps.RecordAPIResponseError(ctx, e.cfg, readErr)
			reporter.PublishFailure(ctx, readErr)
			_ = emitCodexOpenAIImageStreamChunk(ctx, out, cliproxyexecutor.StreamChunk{Err: readErr})
			return
		}
	}()
	return &cliproxyexecutor.StreamResult{Headers: codexSuccessfulResponseHeaders(auth, httpResp.Header), Chunks: out}, nil
}

func emitCodexOpenAIImageStreamChunk(ctx context.Context, out chan<- cliproxyexecutor.StreamChunk, chunk cliproxyexecutor.StreamChunk) bool {
	if ctx == nil {
		out <- chunk
		return true
	}
	select {
	case <-ctx.Done():
		return false
	case out <- chunk:
		return true
	}
}

func recordCodexOpenAIImageRequest(ctx context.Context, e *CodexExecutor, auth *cliproxyauth.Auth, url string, headers http.Header, body []byte) {
	if e == nil {
		return
	}
	var authID, authLabel, authType, authValue string
	if auth != nil {
		authID = auth.ID
		authLabel = auth.Label
		authType, authValue = auth.AccountInfo()
	}
	helps.RecordAPIRequest(ctx, e.cfg, helps.UpstreamRequestLog{
		URL:       url,
		Method:    http.MethodPost,
		Headers:   headers,
		Body:      body,
		Provider:  e.Identifier(),
		AuthID:    authID,
		AuthLabel: authLabel,
		AuthType:  authType,
		AuthValue: authValue,
	})
}

func codexImageEventData(event helps.OpenAIStreamEvent) []byte {
	if event.Err != nil {
		var source interface{ ResponseBody() []byte }
		if errors.As(event.Err, &source) {
			return source.ResponseBody()
		}
	}
	return event.Data
}

func observeCodexImageEvent(reporter *helps.UsageReporter, event helps.OpenAIStreamEvent, payload []byte) {
	if event.Err != nil {
		reporter.ObserveCodexResponse(payload, "error")
		return
	}
	// Native partial images can be large. Only Responses protocol events
	// contain reasoning observations, never the base64 image itself.
	kind := gjson.GetBytes(payload, "type").String()
	if strings.HasPrefix(kind, "response.") && !strings.HasPrefix(kind, "response.image_generation_call.") {
		reporter.ObserveCodexResponse(payload, kind)
	}
}
