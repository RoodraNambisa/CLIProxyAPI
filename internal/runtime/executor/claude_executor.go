package executor

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/sjson"
)

// ClaudeExecutor is a stateless executor for Anthropic Claude over the messages API.
// If api_key is unavailable on auth, it falls back to legacy via ClientAdapter.
type ClaudeExecutor struct {
	clients *helps.ClientSessions
	cfg     *config.Config
}

// claudeToolPrefix is empty to match real Claude Code behavior (no tool name prefix).
// Previously "proxy_" was used but this is a detectable fingerprint difference.
const claudeToolPrefix = ""

// oauthToolRenameMap maps OpenCode-style (lowercase) tool names to Claude Code-style
// (TitleCase) names. Anthropic uses tool name fingerprinting to detect third-party
// clients on OAuth traffic. Renaming to official names avoids extra-usage billing.
// All tools are mapped to TitleCase equivalents to match Claude Code naming patterns.
var oauthToolRenameMap = map[string]string{
	"bash":         "Bash",
	"read":         "Read",
	"write":        "Write",
	"edit":         "Edit",
	"glob":         "Glob",
	"grep":         "Grep",
	"task":         "Task",
	"webfetch":     "WebFetch",
	"todowrite":    "TodoWrite",
	"question":     "Question",
	"skill":        "Skill",
	"ls":           "LS",
	"todoread":     "TodoRead",
	"notebookedit": "NotebookEdit",
}

// oauthToolRenameReverseMap is the inverse of oauthToolRenameMap for response decoding.
var oauthToolRenameReverseMap = func() map[string]string {
	m := make(map[string]string, len(oauthToolRenameMap))
	for k, v := range oauthToolRenameMap {
		m[v] = k
	}
	return m
}()

// oauthToolsToRemove lists tool names that must be stripped from OAuth requests
// even after remapping. Currently empty — all tools are mapped instead of removed.
var oauthToolsToRemove = map[string]bool{}

// Anthropic-compatible upstreams may reject or even crash when Claude models
// omit max_tokens. Prefer registered model metadata before using a fallback.
const defaultModelMaxTokens = 1024

func NewClaudeExecutor(cfg *config.Config) *ClaudeExecutor {
	return &ClaudeExecutor{cfg: cfg, clients: &helps.ClientSessions{}}
}

func (e *ClaudeExecutor) Identifier() string { return "claude" }

func (*ClaudeExecutor) DeferAuthRequestCommitUntilUpstream() bool { return true }

// PrepareRequest injects Claude credentials into the outgoing HTTP request.
func (e *ClaudeExecutor) PrepareRequest(req *http.Request, auth *cliproxyauth.Auth) error {
	if req == nil {
		return nil
	}
	apiKey, _ := claudeCreds(auth)
	if strings.TrimSpace(apiKey) == "" {
		return nil
	}
	useAPIKey := auth != nil && auth.Attributes != nil && strings.TrimSpace(auth.Attributes["api_key"]) != ""
	isAnthropicBase := req.URL != nil && strings.EqualFold(req.URL.Scheme, "https") && strings.EqualFold(req.URL.Host, "api.anthropic.com")
	if isAnthropicBase && useAPIKey {
		req.Header.Del("Authorization")
		req.Header.Set("x-api-key", apiKey)
	} else {
		req.Header.Del("x-api-key")
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	var attrs map[string]string
	if auth != nil {
		attrs = auth.Attributes
	}
	util.ApplyCustomHeadersFromAttrs(req, attrs)
	return nil
}

// HttpRequest injects Claude credentials into the request and executes it.
func (e *ClaudeExecutor) HttpRequest(ctx context.Context, auth *cliproxyauth.Auth, req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, fmt.Errorf("claude executor: request is nil")
	}
	if ctx == nil {
		ctx = req.Context()
	}
	httpReq := req.WithContext(ctx)
	if err := e.PrepareRequest(httpReq, auth); err != nil {
		return nil, err
	}
	httpClient := helps.NewUtlsHTTPClient(e.cfg, auth, 0)
	return helps.DoUpstreamHTTPRequest(httpClient, httpReq)
}

func (e *ClaudeExecutor) Execute(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (resp cliproxyexecutor.Response, err error) {
	if opts.Alt == "responses/compact" {
		return resp, statusErr{code: http.StatusNotImplemented, msg: "/responses/compact not supported"}
	}
	baseModel := thinking.ParseSuffix(req.Model).ModelName

	apiKey, baseURL := claudeCreds(auth)
	if baseURL == "" {
		baseURL = "https://api.anthropic.com"
	}

	reporter := helps.NewUsageReporter(ctx, e.Identifier(), baseModel, auth, false)
	defer reporter.TrackFailure(ctx, &err)
	from := opts.SourceFormat
	to := sdktranslator.FromString("claude")
	multiAgentResponse := helps.CodexPlaintextResponsePolicy(ctx, opts.Headers, e.cfg, from)
	// Use streaming translation to preserve function calling, except for claude.
	stream := from != to
	originalPayloadSource := req.Payload
	if len(opts.OriginalRequest) > 0 {
		originalPayloadSource = opts.OriginalRequest
	}
	originalPayload := originalPayloadSource
	searchReplay := e.clients.NewWebSearchReplay(ctx, e.cfg, auth, req, opts)
	req.Payload = searchReplay.Restore(req.Payload)
	translationOptions := helps.TranslationOptions(req)
	originalTranslated, err := helps.TranslateRequestWithCodexMultiAgentV2(ctx, opts.Headers, e.cfg, from, to, baseModel, originalPayload, stream, translationOptions)
	if err != nil {
		return resp, err
	}
	body, err := helps.TranslateRequestWithCodexMultiAgentV2(ctx, opts.Headers, e.cfg, from, to, baseModel, req.Payload, stream, translationOptions)
	if err != nil {
		return resp, err
	}
	body, _ = sjson.SetBytes(body, "model", baseModel)

	body, err = helps.ApplyRequestThinking(body, req, opts, from.String(), to.String(), e.Identifier())
	if err != nil {
		return resp, err
	}

	// Apply cloaking (system prompt injection, fake user ID, sensitive word obfuscation)
	// based on client type and configuration.
	incoming := helps.ClaudeRequestHeaders(ctx, opts.Headers)
	body, err = e.applyCloaking(ctx, e.cfg, auth, body, baseModel, apiKey, incoming)
	if err != nil {
		return resp, err
	}

	requestedModel := helps.PayloadRequestedModel(opts, req.Model)
	body = helps.NormalizeClaudeModelOptions(baseModel, body)
	body = helps.ApplyPayloadConfigWithRoot(e.cfg, baseModel, to.String(), "", body, originalTranslated, requestedModel, opts.SourceFormat.String())
	body = ensureModelMaxTokens(auth, body, baseModel)

	// Disable thinking if tool_choice forces tool use (Anthropic API constraint)
	body = disableThinkingIfToolChoiceForced(body)
	body = normalizeClaudeTemperatureForThinking(body)

	// Auto-inject cache_control if missing (optimization for ClawdBot/clients without caching support)
	if countCacheControls(body) == 0 {
		body = ensureCacheControl(body)
	}

	// Enforce Anthropic's cache_control block limit (max 4 breakpoints per request).
	// Cloaking and ensureCacheControl may push the total over 4 when the client
	// already sends multiple cache_control blocks.
	body = enforceCacheControlLimit(body, 4)

	// Normalize TTL values to prevent ordering violations under prompt-caching-scope-2026-01-05.
	// A 1h-TTL block must not appear after a 5m-TTL block in evaluation order (tools→system→messages).
	body = normalizeCacheControlTTL(body)

	// Extract betas from body and convert to header
	var extraBetas []string
	extraBetas, body = extractAndRemoveBetas(body)
	bodyForTranslation := body
	bodyForUpstream := body
	oauthToken := isClaudeOAuthToken(apiKey)
	oauthToolNamesRemapped := false
	if oauthToken && !auth.ToolPrefixDisabled() {
		bodyForUpstream = applyClaudeToolPrefix(body, claudeToolPrefix)
	}
	// Remap third-party tool names to Claude Code equivalents and remove
	// tools without official counterparts. This prevents Anthropic from
	// fingerprinting the request as third-party via tool naming patterns.
	if oauthToken {
		bodyForUpstream, oauthToolNamesRemapped = remapOAuthToolNames(bodyForUpstream)
	}
	// Enable cch signing by default for OAuth tokens (not just experimental flag).
	// Claude Code always computes cch; missing or invalid cch is a detectable fingerprint.
	if oauthToken || experimentalCCHSigningEnabled(e.cfg, auth) {
		bodyForUpstream = signAnthropicMessagesBody(bodyForUpstream)
	}

	url := fmt.Sprintf("%s/v1/messages?beta=true", baseURL)
	reporter.SetRequestServiceTierFromPayload(bodyForUpstream)
	bodyReader := cliproxyexecutor.NewReleasableReadCloser(bodyForUpstream, nil)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bodyReader)
	if err != nil {
		return resp, err
	}
	httpReq.ContentLength = int64(bodyReader.Len())
	originalRef, translationRef, unregisterBodies := helps.RequestBodyRefs(ctx, opts, originalPayload, bodyForTranslation)
	defer unregisterBodies()
	defer originalRef.Release()
	defer translationRef.Release()
	originalPayload = nil
	originalPayloadSource = nil
	originalTranslated = nil
	body = nil
	bodyForTranslation = nil
	req.Payload = nil
	opts.OriginalRequest = nil
	e.applyClaudeHeaders(httpReq, auth, apiKey, false, &helps.ClaudeRequest{Headers: incoming, Body: bodyForUpstream, Betas: extraBetas}, e.cfg)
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
		Body:      bodyForUpstream,
		Provider:  e.Identifier(),
		AuthID:    authID,
		AuthLabel: authLabel,
		AuthType:  authType,
		AuthValue: authValue,
	})
	bodyForUpstream = nil

	httpClient := helps.NewUtlsHTTPClient(e.cfg, auth, 0)
	httpResp, err := helps.DoUpstreamHTTPRequest(httpClient, httpReq)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return resp, err
	}
	helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
	decodedBody, err := e.openClaudeResponseBody(ctx, httpResp, true)
	if err != nil {
		return resp, err
	}
	defer func() {
		if errClose := decodedBody.Close(); errClose != nil {
			log.Errorf("response body close error: %v", errClose)
		}
	}()
	var data []byte
	if stream {
		var logBody bool
		var events io.Reader
		events, logBody, err = e.claudeEventReader(ctx, decodedBody, httpResp.Header.Get("Content-Type"))
		if err == nil {
			data, err = helps.ReadClaudeMessageStream(events, reporter)
		}
		if logBody && len(data) > 0 {
			helps.AppendAPIResponseChunk(ctx, e.cfg, data)
		}
	} else {
		data, err = io.ReadAll(decodedBody)
	}
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return resp, err
	}
	if stream {
		reporter.EnsurePublished(ctx)
	} else {
		helps.AppendAPIResponseChunk(ctx, e.cfg, data)
		reporter.ObserveClaudeMessageStop(data)
		reporter.Publish(ctx, helps.ParseClaudeUsage(data))
	}
	if isClaudeOAuthToken(apiKey) && !auth.ToolPrefixDisabled() {
		data = stripClaudeToolPrefixFromResponse(data, claudeToolPrefix)
	}
	// Reverse the OAuth tool name remap so the downstream client sees original names.
	if isClaudeOAuthToken(apiKey) && oauthToolNamesRemapped {
		data = reverseRemapOAuthToolNames(data)
	}
	var param any
	out := multiAgentResponse.TranslateNonStream(
		ctx,
		to,
		from,
		req.Model,
		originalRef.Bytes(),
		translationRef.Bytes(),
		data,
		&param,
	)
	searchReplay.Observe(ctx, out)
	resp = cliproxyexecutor.Response{Payload: out, Headers: httpResp.Header.Clone()}
	return resp, nil
}

func (e *ClaudeExecutor) ExecuteStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (_ *cliproxyexecutor.StreamResult, err error) {
	if opts.Alt == "responses/compact" {
		return nil, statusErr{code: http.StatusNotImplemented, msg: "/responses/compact not supported"}
	}
	baseModel := thinking.ParseSuffix(req.Model).ModelName

	apiKey, baseURL := claudeCreds(auth)
	if baseURL == "" {
		baseURL = "https://api.anthropic.com"
	}

	reporter := helps.NewUsageReporter(ctx, e.Identifier(), baseModel, auth, true)
	defer reporter.TrackFailure(ctx, &err)
	from := opts.SourceFormat
	to := sdktranslator.FromString("claude")
	multiAgentResponse := helps.CodexPlaintextResponsePolicy(ctx, opts.Headers, e.cfg, from)
	originalPayloadSource := req.Payload
	if len(opts.OriginalRequest) > 0 {
		originalPayloadSource = opts.OriginalRequest
	}
	originalPayload := originalPayloadSource
	searchReplay := e.clients.NewWebSearchReplay(ctx, e.cfg, auth, req, opts)
	req.Payload = searchReplay.Restore(req.Payload)
	translationOptions := helps.TranslationOptions(req)
	originalTranslated, err := helps.TranslateRequestWithCodexMultiAgentV2(ctx, opts.Headers, e.cfg, from, to, baseModel, originalPayload, true, translationOptions)
	if err != nil {
		return nil, err
	}
	body, err := helps.TranslateRequestWithCodexMultiAgentV2(ctx, opts.Headers, e.cfg, from, to, baseModel, req.Payload, true, translationOptions)
	if err != nil {
		return nil, err
	}
	body, _ = sjson.SetBytes(body, "model", baseModel)

	body, err = helps.ApplyRequestThinking(body, req, opts, from.String(), to.String(), e.Identifier())
	if err != nil {
		return nil, err
	}

	// Apply cloaking (system prompt injection, fake user ID, sensitive word obfuscation)
	// based on client type and configuration.
	incoming := helps.ClaudeRequestHeaders(ctx, opts.Headers)
	body, err = e.applyCloaking(ctx, e.cfg, auth, body, baseModel, apiKey, incoming)
	if err != nil {
		return nil, err
	}

	requestedModel := helps.PayloadRequestedModel(opts, req.Model)
	body = helps.NormalizeClaudeModelOptions(baseModel, body)
	body = helps.ApplyPayloadConfigWithRoot(e.cfg, baseModel, to.String(), "", body, originalTranslated, requestedModel, opts.SourceFormat.String())
	body = ensureModelMaxTokens(auth, body, baseModel)

	// Disable thinking if tool_choice forces tool use (Anthropic API constraint)
	body = disableThinkingIfToolChoiceForced(body)
	body = normalizeClaudeTemperatureForThinking(body)

	// Auto-inject cache_control if missing (optimization for ClawdBot/clients without caching support)
	if countCacheControls(body) == 0 {
		body = ensureCacheControl(body)
	}

	// Enforce Anthropic's cache_control block limit (max 4 breakpoints per request).
	body = enforceCacheControlLimit(body, 4)

	// Normalize TTL values to prevent ordering violations under prompt-caching-scope-2026-01-05.
	body = normalizeCacheControlTTL(body)

	// Extract betas from body and convert to header
	var extraBetas []string
	extraBetas, body = extractAndRemoveBetas(body)
	bodyForTranslation := body
	bodyForUpstream := body
	oauthToken := isClaudeOAuthToken(apiKey)
	oauthToolNamesRemapped := false
	if oauthToken && !auth.ToolPrefixDisabled() {
		bodyForUpstream = applyClaudeToolPrefix(body, claudeToolPrefix)
	}
	// Remap third-party tool names to Claude Code equivalents and remove
	// tools without official counterparts. This prevents Anthropic from
	// fingerprinting the request as third-party via tool naming patterns.
	if oauthToken {
		bodyForUpstream, oauthToolNamesRemapped = remapOAuthToolNames(bodyForUpstream)
	}
	// Enable cch signing by default for OAuth tokens (not just experimental flag).
	if oauthToken || experimentalCCHSigningEnabled(e.cfg, auth) {
		bodyForUpstream = signAnthropicMessagesBody(bodyForUpstream)
	}

	url := fmt.Sprintf("%s/v1/messages?beta=true", baseURL)
	reporter.SetRequestServiceTierFromPayload(bodyForUpstream)
	bodyReader := cliproxyexecutor.NewReleasableReadCloser(bodyForUpstream, nil)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bodyReader)
	if err != nil {
		return nil, err
	}
	httpReq.ContentLength = int64(bodyReader.Len())
	originalRef, translationRef, unregisterBodies := helps.RequestBodyRefs(ctx, opts, originalPayload, bodyForTranslation)
	cleanupBodies := func() {
		unregisterBodies()
		originalRef.Release()
		translationRef.Release()
	}
	originalPayload = nil
	originalPayloadSource = nil
	originalTranslated = nil
	body = nil
	bodyForTranslation = nil
	req.Payload = nil
	opts.OriginalRequest = nil
	e.applyClaudeHeaders(httpReq, auth, apiKey, true, &helps.ClaudeRequest{Headers: incoming, Body: bodyForUpstream, Betas: extraBetas}, e.cfg)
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
		Body:      bodyForUpstream,
		Provider:  e.Identifier(),
		AuthID:    authID,
		AuthLabel: authLabel,
		AuthType:  authType,
		AuthValue: authValue,
	})
	bodyForUpstream = nil

	httpClient := helps.NewUtlsHTTPClient(e.cfg, auth, 0)
	httpResp, err := helps.DoUpstreamHTTPRequest(httpClient, httpReq)
	if err != nil {
		cleanupBodies()
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return nil, err
	}
	helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
	decodedBody, err := e.openClaudeStreamBody(ctx, httpResp, cleanupBodies)
	if err != nil {
		return nil, err
	}
	helps.ReleaseRequestBodyAfterStreamEstablished(ctx, opts)
	out := make(chan cliproxyexecutor.StreamChunk)
	model := req.Model
	stripToolPrefix := oauthToken && !auth.ToolPrefixDisabled()
	contentType := httpResp.Header.Get("Content-Type")
	markerRequested := metadataBool(opts.Metadata, cliproxyexecutor.StreamTerminalMarkerMetadataKey)
	go func() {
		defer close(out)
		defer cleanupBodies()
		defer func() {
			if errClose := decodedBody.Close(); errClose != nil {
				log.Errorf("response body close error: %v", errClose)
			}
		}()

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
		// Both wire formats share a single upstream lifecycle. Only framing
		// and translation take ownership of data that outlives this scan.
		events, logLines, errEvents := e.claudeEventReader(ctx, decodedBody, contentType)
		if errEvents != nil {
			failStream(errEvents)
			return
		}
		scanner := bufio.NewScanner(events)
		scanner.Buffer(nil, helps.MaxClaudeEventLineBytes)
		var param any
		for scanner.Scan() {
			line := scanner.Bytes()
			if logLines {
				helps.AppendAPIResponseChunk(ctx, e.cfg, line)
			}
			terminal, errEvent := reporter.ObserveClaudeStreamEvent(line)
			if errEvent != nil {
				failStream(errEvent)
				return
			}
			if terminal && scanner.Err() != nil {
				failStream(scanner.Err())
				return
			}
			if stripToolPrefix {
				line = stripClaudeToolPrefixFromStreamLine(line, claudeToolPrefix)
			}
			if oauthToolNamesRemapped {
				line = reverseRemapOAuthToolNamesFromStreamLine(line)
			}
			if from == to {
				if !sendChunk(cliproxyexecutor.StreamChunk{Payload: helps.FrameClaudeSSELine(line, terminal)}) {
					return
				}
			} else {
				chunks := multiAgentResponse.TranslateStream(
					ctx,
					to,
					from,
					model,
					originalRef.Bytes(),
					translationRef.Bytes(),
					bytes.Clone(line),
					&param,
				)
				for i := range chunks {
					searchReplay.Observe(ctx, chunks[i])
					if !sendChunk(cliproxyexecutor.StreamChunk{Payload: chunks[i]}) {
						return
					}
				}
			}
			if terminal {
				reporter.EnsurePublished(ctx)
				if markerRequested {
					sendChunk(cliproxyexecutor.SuccessfulStreamTerminalChunk())
				}
				return
			}
		}
		if errScan := scanner.Err(); errScan != nil {
			failStream(errScan)
		} else {
			failStream(helps.IncompleteStreamError("claude"))
		}
	}()
	return &cliproxyexecutor.StreamResult{Headers: httpResp.Header.Clone(), Chunks: out}, nil
}

// The decoder closes an invalid body. Transfer request references to the stream only on success.
func (e *ClaudeExecutor) openClaudeStreamBody(ctx context.Context, httpResp *http.Response, cleanupBodies func()) (io.ReadCloser, error) {
	body, err := e.openClaudeResponseBody(ctx, httpResp, true)
	if err != nil {
		cleanupBodies()
	}
	return body, err
}

// decodeResponseBody owns the original body even on decode failure. Return a
// single owned reader on success and consume non-2xx responses here.
func (e *ClaudeExecutor) openClaudeResponseBody(ctx context.Context, httpResp *http.Response, logSummary bool) (io.ReadCloser, error) {
	success := httpResp.StatusCode >= 200 && httpResp.StatusCode < 300
	body, err := decodeResponseBody(httpResp.Body, httpResp.Header.Get("Content-Encoding"))
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		if success {
			return nil, err
		}
		msg := fmt.Sprintf("failed to decode error response body: %v", err)
		helps.LogWithRequestID(ctx).Warn(msg)
		return nil, statusErr{code: httpResp.StatusCode, msg: msg}
	}
	if success {
		return body, nil
	}
	defer func() {
		if errClose := body.Close(); errClose != nil {
			log.Errorf("response body close error: %v", errClose)
		}
	}()
	b, errRead := io.ReadAll(body)
	if errRead != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, errRead)
		msg := fmt.Sprintf("failed to read error response body: %v", errRead)
		helps.LogWithRequestID(ctx).Warn(msg)
		b = []byte(msg)
	}
	helps.AppendAPIResponseChunk(ctx, e.cfg, b)
	if logSummary {
		helps.LogWithRequestID(ctx).Debugf("request error, error status: %d, error message: %s", httpResp.StatusCode, helps.SummarizeErrorBody(httpResp.Header.Get("Content-Type"), b))
	}
	return nil, statusErr{code: httpResp.StatusCode, msg: string(b)}
}

// Keep the observed upstream bytes separate from synthetic translation events.
func (e *ClaudeExecutor) claudeEventReader(ctx context.Context, body io.Reader, contentType string) (io.Reader, bool, error) {
	events, original, err := helps.ClaudeEventReader(body, contentType)
	if original != nil {
		helps.AppendAPIResponseChunk(ctx, e.cfg, original)
	}
	return events, original == nil, err
}
