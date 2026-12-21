package executor

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"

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

// executeStreamWithServiceAccount handles streaming authentication using service account credentials.
func (e *GeminiVertexExecutor) executeStreamWithServiceAccount(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, projectID, location string, saJSON []byte) (_ *cliproxyexecutor.StreamResult, err error) {
	multiAgentResponse := helps.CodexPlaintextResponsePolicy(ctx, opts.Headers, e.cfg, opts.SourceFormat)
	baseModel := thinking.ParseSuffix(req.Model).ModelName

	reporter := helps.NewUsageReporter(ctx, e.Identifier(), baseModel, auth)
	defer reporter.TrackFailure(ctx, &err)

	from := opts.SourceFormat
	to := sdktranslator.FromString("gemini")

	originalPayloadSource := req.Payload
	if len(opts.OriginalRequest) > 0 {
		originalPayloadSource = opts.OriginalRequest
	}
	originalPayload := originalPayloadSource
	translationOptions := helps.TranslationOptions(req)
	originalTranslated, err := helps.TranslateRequestWithCodexMultiAgentV2(ctx, opts.Headers, e.cfg, from, to, baseModel, originalPayload, true, translationOptions)
	if err != nil {
		return nil, err
	}
	body, err := helps.TranslateRequestWithCodexMultiAgentV2(ctx, opts.Headers, e.cfg, from, to, baseModel, req.Payload, true, translationOptions)
	if err != nil {
		return nil, err
	}

	body, err = helps.ApplyRequestThinking(body, req, opts, from.String(), to.String(), e.Identifier())
	if err != nil {
		return nil, err
	}

	body = fixGeminiImageAspectRatio(baseModel, body)
	requestedModel := helps.PayloadRequestedModel(opts, req.Model)
	body = helps.ApplyPayloadConfigWithRoot(e.cfg, baseModel, to.String(), "", body, originalTranslated, requestedModel, opts.SourceFormat.String())
	body, _ = sjson.SetBytes(body, "model", baseModel)

	body = helps.VertexStreamingArguments(body, auth, cliproxyexecutor.ResponseFormatOrSource(opts))
	action := getVertexAction(baseModel, true)
	baseURL := vertexBaseURL(location)
	url := fmt.Sprintf("%s/%s/projects/%s/locations/%s/publishers/google/models/%s:%s", baseURL, vertexAPIVersion, projectID, location, baseModel, action)
	// Imagen models don't support streaming, skip SSE params
	if !isImagenModel(baseModel) {
		if opts.Alt == "" {
			url = url + "?alt=sse"
		} else {
			url = url + fmt.Sprintf("?$alt=%s", opts.Alt)
		}
	}
	body, _ = sjson.DeleteBytes(body, "session_id")

	reporter.SetRequestServiceTierFromPayload(body)
	bodyReader := cliproxyexecutor.NewReleasableReadCloser(body, nil)
	httpReq, errNewReq := http.NewRequestWithContext(ctx, http.MethodPost, url, bodyReader)
	if errNewReq != nil {
		return nil, errNewReq
	}
	httpReq.ContentLength = int64(bodyReader.Len())
	originalRef, bodyRef, unregisterBodies := helps.RequestBodyRefs(ctx, opts, originalPayload, body)
	cleanupBodies := func() {
		unregisterBodies()
		originalRef.Release()
		bodyRef.Release()
	}
	originalPayload = nil
	originalPayloadSource = nil
	originalTranslated = nil
	body = nil
	req.Payload = nil
	opts.OriginalRequest = nil
	httpReq.Header.Set("Content-Type", "application/json")
	if token, errTok := vertexAccessToken(ctx, e.cfg, auth, saJSON); errTok == nil && token != "" {
		httpReq.Header.Set("Authorization", "Bearer "+token)
	} else if errTok != nil {
		log.Errorf("vertex executor: access token error: %v", errTok)
		return nil, statusErr{code: 500, msg: "internal server error"}
	}
	applyGeminiHeaders(httpReq, auth)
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
		Body:      bodyRef.Bytes(),
		Provider:  e.Identifier(),
		AuthID:    authID,
		AuthLabel: authLabel,
		AuthType:  authType,
		AuthValue: authValue,
	})

	httpClient := helps.NewProxyAwareHTTPClient(ctx, e.cfg, auth, 0)
	httpResp, errDo := helps.DoUpstreamHTTPRequest(httpClient, httpReq)
	if errDo != nil {
		cleanupBodies()
		helps.RecordAPIResponseError(ctx, e.cfg, errDo)
		return nil, errDo
	}
	helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		defer cleanupBodies()
		b, _ := io.ReadAll(httpResp.Body)
		helps.AppendAPIResponseChunk(ctx, e.cfg, b)
		helps.LogWithRequestID(ctx).Debugf("request error, error status: %d, error message: %s", httpResp.StatusCode, helps.SummarizeErrorBody(httpResp.Header.Get("Content-Type"), b))
		if errClose := httpResp.Body.Close(); errClose != nil {
			log.Errorf("vertex executor: close response body error: %v", errClose)
		}
		return nil, statusErr{code: httpResp.StatusCode, msg: string(b)}
	}

	candidates := helps.NewNanoCandidates(baseModel, from, bodyRef.Bytes())
	helps.ReleaseRequestBodyAfterStreamEstablished(ctx, opts)
	out := make(chan cliproxyexecutor.StreamChunk)
	go func() {
		defer close(out)
		defer cleanupBodies()
		defer func() {
			if errClose := httpResp.Body.Close(); errClose != nil {
				log.Errorf("vertex executor: close response body error: %v", errClose)
			}
		}()
		scanner := bufio.NewScanner(httpResp.Body)
		scanner.Buffer(nil, streamScannerBuffer)
		var param any
		translateCtx := context.WithValue(ctx, "alt", opts.Alt)
		markerRequested := metadataBool(opts.Metadata, cliproxyexecutor.StreamTerminalMarkerMetadataKey)
		protocolFailed := false
		var protocolErr error
		terminalSeen := false
		for scanner.Scan() {
			line := scanner.Bytes()
			helps.AppendAPIResponseChunk(ctx, e.cfg, line)
			payload := helps.JSONPayload(line)
			// Only the executor may synthesize a trusted end marker.
			if len(payload) == 0 {
				continue
			}
			if len(payload) > 0 && helps.IsJSONStreamProtocolError(payload) {
				protocolFailed = true
				if protocolErr == nil {
					protocolErr = helps.JSONStreamProtocolError("vertex", payload)
				}
			}
			terminal := candidates.Terminal(payload) ||
				(isImagenModel(baseModel) && !protocolFailed && gjson.GetBytes(payload, "predictions").IsArray())
			detail, usagePresent, unfilteredUsage := helps.ParseGeminiStreamUsageFrame(payload)
			if usagePresent || detail.ResponseModel != "" || detail.ResponseServiceTier != "" {
				reporter.ObserveGeminiUsage(detail, terminal || terminalSeen)
			}
			lines := multiAgentResponse.TranslateStream(translateCtx, to, from, req.Model, originalRef.Bytes(), bodyRef.Bytes(), bytes.Clone(helps.FilterGeminiStreamUsage(payload, terminalSeen)), &param)
			if state, ok := param.(interface{ VertexStreamError() error }); ok && state.VertexStreamError() != nil {
				protocolFailed = true
				protocolErr = statusErr{code: 502, msg: state.VertexStreamError().Error()}
				break
			}
			for i := range lines {
				out <- cliproxyexecutor.StreamChunk{Payload: lines[i]}
			}
			terminalSeen = terminalSeen || terminal
			terminalReady := terminal && (isImagenModel(baseModel) || !helps.GeminiTerminalAwaitsUsage(payload)) || terminalSeen && unfilteredUsage
			if markerRequested && terminalReady && !protocolFailed && !helps.AwaitingImageCandidates(param) {
				reporter.EnsurePublished(ctx)
				lines = multiAgentResponse.TranslateStream(translateCtx, to, from, req.Model, originalRef.Bytes(), bodyRef.Bytes(), []byte("[DONE]"), &param)
				for i := range lines {
					out <- cliproxyexecutor.StreamChunk{Payload: lines[i]}
				}
				out <- cliproxyexecutor.SuccessfulStreamTerminalChunk()
				return
			}
		}
		if errScan := scanner.Err(); errScan != nil {
			helps.RecordAPIResponseError(ctx, e.cfg, errScan)
			reporter.PublishFailure(ctx, errScan)
			out <- cliproxyexecutor.StreamChunk{Err: errScan}
		} else if terminalSeen && !protocolFailed && !helps.AwaitingImageCandidates(param) {
			lines := multiAgentResponse.TranslateStream(translateCtx, to, from, req.Model, originalRef.Bytes(), bodyRef.Bytes(), []byte("[DONE]"), &param)
			for i := range lines {
				out <- cliproxyexecutor.StreamChunk{Payload: lines[i]}
			}
			reporter.EnsurePublished(ctx)
			if markerRequested {
				out <- cliproxyexecutor.SuccessfulStreamTerminalChunk()
			}
		} else {
			streamErr := protocolErr
			if streamErr == nil {
				streamErr = helps.IncompleteStreamError("vertex")
			}
			helps.RecordAPIResponseError(ctx, e.cfg, streamErr)
			reporter.PublishFailure(ctx, streamErr)
			out <- cliproxyexecutor.StreamChunk{Err: streamErr}
		}
	}()
	return &cliproxyexecutor.StreamResult{Headers: httpResp.Header.Clone(), Chunks: out}, nil
}

// executeStreamWithAPIKey handles streaming authentication using API key credentials.
func (e *GeminiVertexExecutor) executeStreamWithAPIKey(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, apiKey, baseURL string) (_ *cliproxyexecutor.StreamResult, err error) {
	multiAgentResponse := helps.CodexPlaintextResponsePolicy(ctx, opts.Headers, e.cfg, opts.SourceFormat)
	baseModel := thinking.ParseSuffix(req.Model).ModelName

	reporter := helps.NewUsageReporter(ctx, e.Identifier(), baseModel, auth)
	defer reporter.TrackFailure(ctx, &err)

	from := opts.SourceFormat
	to := sdktranslator.FromString("gemini")

	originalPayloadSource := req.Payload
	if len(opts.OriginalRequest) > 0 {
		originalPayloadSource = opts.OriginalRequest
	}
	originalPayload := originalPayloadSource
	translationOptions := helps.TranslationOptions(req)
	originalTranslated, err := helps.TranslateRequestWithCodexMultiAgentV2(ctx, opts.Headers, e.cfg, from, to, baseModel, originalPayload, true, translationOptions)
	if err != nil {
		return nil, err
	}
	body, err := helps.TranslateRequestWithCodexMultiAgentV2(ctx, opts.Headers, e.cfg, from, to, baseModel, req.Payload, true, translationOptions)
	if err != nil {
		return nil, err
	}

	body, err = helps.ApplyRequestThinking(body, req, opts, from.String(), to.String(), e.Identifier())
	if err != nil {
		return nil, err
	}

	body = fixGeminiImageAspectRatio(baseModel, body)
	requestedModel := helps.PayloadRequestedModel(opts, req.Model)
	body = helps.ApplyPayloadConfigWithRoot(e.cfg, baseModel, to.String(), "", body, originalTranslated, requestedModel, opts.SourceFormat.String())
	body, _ = sjson.SetBytes(body, "model", baseModel)

	body = helps.VertexStreamingArguments(body, auth, cliproxyexecutor.ResponseFormatOrSource(opts))
	action := getVertexAction(baseModel, true)
	// For API key auth, use simpler URL format without project/location
	if baseURL == "" {
		baseURL = "https://aiplatform.googleapis.com"
	}
	url := fmt.Sprintf("%s/%s/publishers/google/models/%s:%s", baseURL, vertexAPIVersion, baseModel, action)
	// Imagen models don't support streaming, skip SSE params
	if !isImagenModel(baseModel) {
		if opts.Alt == "" {
			url = url + "?alt=sse"
		} else {
			url = url + fmt.Sprintf("?$alt=%s", opts.Alt)
		}
	}
	body, _ = sjson.DeleteBytes(body, "session_id")

	reporter.SetRequestServiceTierFromPayload(body)
	bodyReader := cliproxyexecutor.NewReleasableReadCloser(body, nil)
	httpReq, errNewReq := http.NewRequestWithContext(ctx, http.MethodPost, url, bodyReader)
	if errNewReq != nil {
		return nil, errNewReq
	}
	httpReq.ContentLength = int64(bodyReader.Len())
	originalRef, bodyRef, unregisterBodies := helps.RequestBodyRefs(ctx, opts, originalPayload, body)
	cleanupBodies := func() {
		unregisterBodies()
		originalRef.Release()
		bodyRef.Release()
	}
	originalPayload = nil
	originalPayloadSource = nil
	originalTranslated = nil
	body = nil
	req.Payload = nil
	opts.OriginalRequest = nil
	httpReq.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		httpReq.Header.Set("x-goog-api-key", apiKey)
	}
	applyGeminiHeaders(httpReq, auth)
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
		Body:      bodyRef.Bytes(),
		Provider:  e.Identifier(),
		AuthID:    authID,
		AuthLabel: authLabel,
		AuthType:  authType,
		AuthValue: authValue,
	})

	httpClient := helps.NewProxyAwareHTTPClient(ctx, e.cfg, auth, 0)
	httpResp, errDo := helps.DoUpstreamHTTPRequest(httpClient, httpReq)
	if errDo != nil {
		cleanupBodies()
		helps.RecordAPIResponseError(ctx, e.cfg, errDo)
		return nil, errDo
	}
	helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		defer cleanupBodies()
		b, _ := io.ReadAll(httpResp.Body)
		helps.AppendAPIResponseChunk(ctx, e.cfg, b)
		helps.LogWithRequestID(ctx).Debugf("request error, error status: %d, error message: %s", httpResp.StatusCode, helps.SummarizeErrorBody(httpResp.Header.Get("Content-Type"), b))
		if errClose := httpResp.Body.Close(); errClose != nil {
			log.Errorf("vertex executor: close response body error: %v", errClose)
		}
		return nil, statusErr{code: httpResp.StatusCode, msg: string(b)}
	}

	candidates := helps.NewNanoCandidates(baseModel, from, bodyRef.Bytes())
	helps.ReleaseRequestBodyAfterStreamEstablished(ctx, opts)
	out := make(chan cliproxyexecutor.StreamChunk)
	go func() {
		defer close(out)
		defer cleanupBodies()
		defer func() {
			if errClose := httpResp.Body.Close(); errClose != nil {
				log.Errorf("vertex executor: close response body error: %v", errClose)
			}
		}()
		scanner := bufio.NewScanner(httpResp.Body)
		scanner.Buffer(nil, streamScannerBuffer)
		var param any
		translateCtx := context.WithValue(ctx, "alt", opts.Alt)
		markerRequested := metadataBool(opts.Metadata, cliproxyexecutor.StreamTerminalMarkerMetadataKey)
		protocolFailed := false
		var protocolErr error
		terminalSeen := false
		for scanner.Scan() {
			line := scanner.Bytes()
			helps.AppendAPIResponseChunk(ctx, e.cfg, line)
			payload := helps.JSONPayload(line)
			// Only the executor may synthesize a trusted end marker.
			if len(payload) == 0 {
				continue
			}
			if len(payload) > 0 && helps.IsJSONStreamProtocolError(payload) {
				protocolFailed = true
				if protocolErr == nil {
					protocolErr = helps.JSONStreamProtocolError("vertex", payload)
				}
			}
			terminal := candidates.Terminal(payload) ||
				(isImagenModel(baseModel) && !protocolFailed && gjson.GetBytes(payload, "predictions").IsArray())
			detail, usagePresent, unfilteredUsage := helps.ParseGeminiStreamUsageFrame(payload)
			if usagePresent || detail.ResponseModel != "" || detail.ResponseServiceTier != "" {
				reporter.ObserveGeminiUsage(detail, terminal || terminalSeen)
			}
			lines := multiAgentResponse.TranslateStream(translateCtx, to, from, req.Model, originalRef.Bytes(), bodyRef.Bytes(), bytes.Clone(helps.FilterGeminiStreamUsage(payload, terminalSeen)), &param)
			if state, ok := param.(interface{ VertexStreamError() error }); ok && state.VertexStreamError() != nil {
				protocolFailed = true
				protocolErr = statusErr{code: 502, msg: state.VertexStreamError().Error()}
				break
			}
			for i := range lines {
				out <- cliproxyexecutor.StreamChunk{Payload: lines[i]}
			}
			terminalSeen = terminalSeen || terminal
			terminalReady := terminal && (isImagenModel(baseModel) || !helps.GeminiTerminalAwaitsUsage(payload)) || terminalSeen && unfilteredUsage
			if markerRequested && terminalReady && !protocolFailed && !helps.AwaitingImageCandidates(param) {
				reporter.EnsurePublished(ctx)
				lines = multiAgentResponse.TranslateStream(translateCtx, to, from, req.Model, originalRef.Bytes(), bodyRef.Bytes(), []byte("[DONE]"), &param)
				for i := range lines {
					out <- cliproxyexecutor.StreamChunk{Payload: lines[i]}
				}
				out <- cliproxyexecutor.SuccessfulStreamTerminalChunk()
				return
			}
		}
		if errScan := scanner.Err(); errScan != nil {
			helps.RecordAPIResponseError(ctx, e.cfg, errScan)
			reporter.PublishFailure(ctx, errScan)
			out <- cliproxyexecutor.StreamChunk{Err: errScan}
		} else if terminalSeen && !protocolFailed && !helps.AwaitingImageCandidates(param) {
			lines := multiAgentResponse.TranslateStream(translateCtx, to, from, req.Model, originalRef.Bytes(), bodyRef.Bytes(), []byte("[DONE]"), &param)
			for i := range lines {
				out <- cliproxyexecutor.StreamChunk{Payload: lines[i]}
			}
			reporter.EnsurePublished(ctx)
			if markerRequested {
				out <- cliproxyexecutor.SuccessfulStreamTerminalChunk()
			}
		} else {
			streamErr := protocolErr
			if streamErr == nil {
				streamErr = helps.IncompleteStreamError("vertex")
			}
			helps.RecordAPIResponseError(ctx, e.cfg, streamErr)
			reporter.PublishFailure(ctx, streamErr)
			out <- cliproxyexecutor.StreamChunk{Err: streamErr}
		}
	}()
	return &cliproxyexecutor.StreamResult{Headers: httpResp.Header.Clone(), Chunks: out}, nil
}
