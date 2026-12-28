package executor

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexvideo"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// A prepared request keeps protocol metadata separate from the releasable
// buffers. None of the raw input slices may escape via the control callbacks.
type codexWSRequest struct {
	model, baseModel string
	from, to         sdktranslator.Format
	httpURL, wsURL   string
	headers          http.Header
	identity         codexIdentityConfuseState
	instructions     helps.CodexInstructionTurn
	search           *helps.WebSearchReplay
	replay           helps.CodexReasoningReplayScope
	video            *codexvideo.ClientBridge
	declaresTools    bool
	tools            helps.CodexMultiAgentResponsePolicy
	timeContext      helps.CodexTimeContextSnapshot
}

type codexWSBodies struct {
	original, client, upstream                               *cliproxyexecutor.ReleasableBytes
	fallbackPayload, fallbackOriginal                        *cliproxyexecutor.ReleasableBytes
	unregisterClient, unregisterUpstream, unregisterFallback func()
}

func (b *codexWSBodies) register(ctx context.Context, opts cliproxyexecutor.Options, original, client, upstream, fallbackPayload, fallbackOriginal []byte) {
	b.original, b.client, b.unregisterClient = codexStreamBodyRefs(ctx, opts, original, client, slimCodexOriginalPayloadForTranslation(opts.SourceFormat, original), slimCodexBodyForStreamUsage(client))
	_, b.upstream, b.unregisterUpstream = codexStreamBodyRefs(ctx, opts, nil, upstream, nil, slimCodexBodyForStreamUsage(upstream))
	b.fallbackPayload, b.fallbackOriginal, b.unregisterFallback = codexStreamBodyRefs(ctx, opts, fallbackPayload, fallbackOriginal, nil, nil)
}

func (b *codexWSBodies) releaseFallback() {
	if b.unregisterFallback == nil {
		return
	}
	b.unregisterFallback()
	b.unregisterFallback = nil
	b.fallbackPayload.Release()
	b.fallbackOriginal.Release()
}

func (b *codexWSBodies) restoreFallback(req *cliproxyexecutor.Request, opts *cliproxyexecutor.Options) {
	req.Payload = b.fallbackPayload.Bytes()
	opts.OriginalRequest = b.fallbackOriginal.Bytes()
}

func (b *codexWSBodies) release() {
	b.releaseFallback()
	b.unregisterClient()
	b.unregisterUpstream()
	b.original.Release()
	b.client.Release()
	b.upstream.Release()
}

func (x *codexWSExchange) prepare(ctx context.Context, req *cliproxyexecutor.Request, opts *cliproxyexecutor.Options) (context.Context, error) {
	e, auth := x.executor, x.auth
	// HTTP fallback needs the unmodified client request, before video and tool preparation.
	fallbackPayload, fallbackOriginal := req.Payload, opts.OriginalRequest
	video, err := helps.PrepareCodexVideo(ctx, e.cfg, auth, req, opts)
	if err != nil {
		return ctx, err
	}
	x.request.video = video
	prepared := e.codexPreparedSessionIdentity(ctx, *req, *opts)
	userPayload := req.Payload
	if len(opts.OriginalRequest) > 0 {
		userPayload = opts.OriginalRequest
	}
	apiKey, baseURL := codexCreds(auth, e.cfg)
	original, body, err := x.prepareBody(ctx, *req, *opts, baseURL, userPayload, &prepared)
	if err != nil {
		return ctx, err
	}
	if strings.TrimSpace(gjson.GetBytes(body, "previous_response_id").String()) != "" {
		ctx = cliproxyexecutor.WithRequiredUpstreamWebsocket(ctx)
	}
	q := &x.request
	q.httpURL = strings.TrimSuffix(baseURL, "/") + "/responses"
	q.wsURL, err = buildCodexResponsesWebsocketURL(q.httpURL)
	if err != nil {
		return ctx, err
	}
	clientBody, headers, err := e.applyCodexPromptCacheHeaders(ctx, q.from, *req, *opts, body)
	if err != nil {
		return ctx, err
	}
	resolved := prepared.forAuth(auth)
	upstream, err := x.prepareWire(ctx, *req, *opts, userPayload, clientBody, headers, apiKey, &resolved)
	if err != nil {
		return ctx, err
	}
	if x.stream {
		if err = x.prepareSteering(ctx, &resolved, prepared.ServiceTierRule); err != nil {
			return ctx, err
		}
		x.bufferBootstrap = resolved.StreamBootstrapBuffering
		x.bootstrapTimeout = resolved.StreamBootstrapTimeout
		x.estimateClaudeInput = resolved.ClaudeInputTokensEstimate
	}
	q.timeContext = resolved.TimeContext
	syncCodexFrameHeaders(q.headers, upstream, auth, true)
	applyCodexRouteHint(q.headers, auth, upstream)
	if !codexAuthUsesAPIKey(auth) || resolved.Policy.ConfuseEffective || helps.CodexHasHandshakeScope(q.headers) {
		ctx = helps.WithCodexIdentityConnection(ctx, resolved.Policy, q.headers)
	}
	ctx = helps.WithCodexCacheSession(ctx, resolved.PromptCacheKey)
	ctx = helps.WithCodexRequestScope(ctx, resolved.RequestScope, gjson.GetBytes(upstream, "model").String())
	ensureCodexTurnStateHeader(q.headers, opts.Headers)
	x.executor.guardTurnState(resolved.Policy.TurnStatePolicy, auth, q.headers)
	x.bodies.register(ctx, *opts, original, clientBody, upstream, fallbackPayload, fallbackOriginal)
	dropCodexRawRequestCopies(req, opts)
	x.opts = *opts
	return ctx, nil
}

// Streaming input was translated by the caller. For default payload rules,
// compare it with the original in the same wire format before timeline folding.
func (x *codexWSExchange) prepareBody(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, baseURL string, userPayload []byte, prepared *codexPreparedSessionIdentity) ([]byte, []byte, error) {
	q := &x.request
	e, auth, reporter := x.executor, x.auth, x.reporter
	from, to, baseModel := q.from, q.to, q.baseModel
	var original, translated, body []byte
	if x.stream {
		original = userPayload
		body = helps.RewriteCodexOrphanDelegationInput(req.Payload, prepared.OrphanDelegationCompatibility)
		translated = body
	} else {
		original, translated, body = e.translateCodexRequestBodies(ctx, from, to, baseModel, req, opts, false)
	}
	beforeThinking := body
	body, err := helps.ApplyRequestThinking(body, req, opts, from.String(), to.String(), e.Identifier())
	if err != nil {
		return nil, nil, err
	}
	reporter.ObserveCodexThinking(req.Model, beforeThinking, body)
	requestedModel := helps.PayloadRequestedModel(opts, req.Model)
	if x.stream {
		body = helps.DefaultCodexParallelToolCalls(body)
	}
	body = normalizeCodexOutputLimit(body, auth)
	body, q.instructions, err = e.clients.PrepareCodexSessionInstructions(ctx, e.cfg, auth, req, opts, body, true)
	if err != nil {
		return nil, nil, err
	}
	q.search = e.clients.NewWebSearchReplay(ctx, e.cfg, auth, req, opts)
	body = q.search.Restore(body)
	body = q.search.RequestResults(body)
	payloadConfigSource := translated
	if x.stream && e.cfg != nil && (len(e.cfg.Payload.Default) > 0 || len(e.cfg.Payload.DefaultRaw) > 0) && !bytes.Equal(userPayload, req.Payload) {
		source := userPayload
		if from == sdktranslator.FormatCodex || from == sdktranslator.FormatOpenAIResponse {
			source = helps.RewriteCodexOrphanDelegationInput(source, prepared.OrphanDelegationCompatibility)
		}
		payloadConfigSource = helps.TranslateRequestWithAPIKeyModelCompatibility(from, to, baseModel, source, true, helps.APIKeyModelIsCompat(req))
	}
	payloadBody := helps.ApplyCodexPayloadConfigForSource(e.cfg, prepared.AllowClientServiceTier, baseModel, to.String(), opts.SourceFormat.String(), body, payloadConfigSource, requestedModel, prepared.ServiceTierRule)
	reporter.ObserveCodexPayload(e.cfg, body, payloadBody)
	body = helps.ApplyServiceTierPolicy(ctx, e.cfg, auth, baseModel, original, translated, payloadBody, prepared.ServiceTierRule, reporter)
	body, err = helps.SetStringIfDifferent(body, "model", baseModel)
	if err != nil {
		return nil, nil, fmt.Errorf("codex websockets executor: set base model in request body: %w", err)
	}
	if !x.stream {

		body, _ = helps.SetBoolIfDifferent(body, "stream", true)
		body, _ = sjson.DeleteBytes(body, "prompt_cache_retention")
		body, _ = sjson.DeleteBytes(body, "safety_identifier")
		if !gjson.GetBytes(body, "instructions").Exists() {
			body, _ = sjson.SetBytes(body, "instructions", "")
		}

	}
	body, err = e.applyCodexImageToolPolicy(auth, body, opts)
	if err != nil {
		return nil, nil, err
	}
	body, err = prepareCodexAudio(ctx, body, auth, baseURL)
	if err != nil {
		return nil, nil, err
	}
	body = helps.SanitizeCodexInputItemIDs(body)
	body = helps.SanitizeCodexReasoningEncryptedContent(ctx, "codex websockets executor", body, helps.APIKeyModelIsCompat(req))
	body, err = helps.EnsureCodexWebSearchHistoryTool(body, auth, prepared.ResponsesLite.Enabled)
	if err != nil {
		return nil, nil, err
	}
	if err = q.instructions.CheckFinal(body); err != nil {
		return nil, nil, err
	}
	body = helps.FilterCodexInclude(body, baseURL)
	body = helps.NormalizeCodexToolArguments(body)
	body = helps.NormalizeCodexToolSelection(body)
	body = prepared.ResponsesLite.ApplyBody(body, true)
	q.declaresTools = helps.CodexMultiAgentDeclaresTools(body)
	body, q.tools = helps.OptimizeCodexMultiAgentV2Request(body, prepared.MultiAgentV2, helps.APIKeyModelIsCompat(req))
	namespace := helps.ReasoningReplayNamespace(ctx, e.Identifier(), auth.ID, auth.RuntimeInstanceID())
	body, q.replay = e.clients.ApplyCodexReasoningReplay(ctx, from.String(), namespace, baseModel, original, body, req.Metadata, opts.Metadata, opts.Headers)
	return original, body, nil
}

func (x *codexWSExchange) prepareWire(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, userPayload, clientBody []byte, headers http.Header, apiKey string, prepared *codexPreparedSessionIdentity) ([]byte, error) {
	q := &x.request
	e, auth := x.executor, x.auth
	upstream, identity := applyCodexPreparedIdentityConfuseBody(e.cfg, auth, userPayload, clientBody, *prepared)
	headers, err := prepareCodexWebsocketHeadersForURL(ctx, headers, auth, apiKey, e.cfg, parsedURLOrNil(q.wsURL), prepared.Policy)
	if err != nil {
		return nil, err
	}
	if !codexAuthUsesAPIKey(auth) {
		helps.ApplyCodexSoftwarePolicy(headers, prepared.Policy, q.baseModel)
	}
	fillCodexProtocolHeaders(headers, opts.Headers)
	applyCodexIdentityConfuseHeaders(headers, &identity)
	upstream, projected, err := e.projectCodexSessionIdentity(ctx, auth, req, opts, upstream, &identity)
	if err != nil {
		return nil, err
	}
	applyCodexSessionIdentityHeaders(headers, projected, true)
	if identity.transform != nil {
		identity.transform.MapHeaders(headers)
	}
	upstream, err = prepared.PromptCacheKey.ApplyFinal(upstream, headers)
	if err != nil {
		invalid := codexStreamStatusErr(http.StatusInternalServerError, err.Error(), "invalid_prompt_cache_key", "invalid_request_error", nil)
		invalid.skipAuthResult = true
		return nil, invalid
	}
	if err = helps.ValidateCodexVideo(ctx, auth, req, opts, nil, upstream, nil, q.video); err != nil {
		return nil, err
	}
	x.reporter.SetCodexOutbound(upstream, q.from.String())
	if err = e.validateCodexHostedImage(auth, upstream, q.baseModel, headers, opts); err != nil {
		return nil, err
	}
	q.identity, q.headers = identity, headers
	return upstream, nil
}
