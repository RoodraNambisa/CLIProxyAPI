package executor

import (
	"bytes"
	"context"
	"fmt"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexvideo"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

type codexHTTPMode uint8

const (
	codexHTTPBuffered codexHTTPMode = iota
	codexHTTPStreaming
	codexHTTPCompact
)

// The executor entry point determines the upstream protocol. The caller's
// stream flag may differ, in particular on WebSocket fallback.
type codexHTTPRoute struct {
	mode       codexHTTPMode
	baseModel  string
	translated bool
	video      *codexvideo.Turn
}

func (r codexHTTPRoute) envelope(keepParent bool) helps.CodexRequestRewriteOptions {
	rewrite := helps.CodexRequestRewriteOptions{
		Model: r.baseModel, EnsureInstructions: true,
		StripResponseState: true, KeepPreviousResponseID: keepParent,
	}
	switch r.mode {
	case codexHTTPBuffered:
		rewrite.Stream = helps.CodexStreamForceEnabled
	case codexHTTPStreaming:
		rewrite.Stream = helps.CodexStreamPreserve
	case codexHTTPCompact:
		// Compaction consumes response state and never streams.
		rewrite.Stream = helps.CodexStreamRemove
		rewrite.StripResponseState = false
	}
	return rewrite
}

// These slices belong only to request preparation. Response translation
// receives releasable references after the final upstream body is validated.
type codexHTTPPayload struct {
	original, body []byte
	instructions   helps.CodexInstructionTurn
	multiAgent     helps.CodexMultiAgentResponsePolicy
	searchReplay   *helps.WebSearchReplay
	replayScope    helps.CodexReasoningReplayScope
}

func (e *CodexExecutor) prepareCodexHTTPPayload(
	ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options,
	reporter *helps.UsageReporter, route codexHTTPRoute, baseURL string,
) (codexHTTPPayload, error) {
	from := opts.SourceFormat
	to := sdktranslator.FormatCodex
	if route.mode == codexHTTPCompact {
		to = sdktranslator.FormatOpenAIResponse
	}
	original, originalTranslated, body := e.translateCodexRequestBodies(ctx, from, to, route.baseModel, req, opts, route.mode == codexHTTPStreaming, route.translated)
	var keepParent bool
	var err error
	if route.mode != codexHTTPCompact {
		body, keepParent, err = prepareCodexHTTPContinuation(auth, baseURL, from, req.Payload, body)
		if err != nil {
			return codexHTTPPayload{}, err
		}
	}

	beforeThinking := body
	body, err = helps.ApplyRequestThinking(body, req, opts, from.String(), to.String(), e.Identifier())
	if err != nil {
		return codexHTTPPayload{}, err
	}
	reporter.ObserveCodexThinking(req.Model, beforeThinking, body)
	requestedModel := helps.PayloadRequestedModel(opts, req.Model)
	body = normalizeCodexOutputLimit(body, auth)
	body, instructions, err := e.clients.PrepareCodexSessionInstructions(ctx, e.cfg, auth, req, opts, body, false)
	if err != nil {
		return codexHTTPPayload{}, err
	}
	search := e.clients.NewWebSearchReplay(ctx, e.cfg, auth, req, opts)
	body = search.Restore(body)
	if opts.Alt != "responses/compact" {
		body = search.RequestResults(body)
	}
	prepared := e.codexPreparedSessionIdentity(ctx, req, opts)
	configured := helps.ApplyCodexPayloadConfigForSource(e.cfg, prepared.AllowClientServiceTier, route.baseModel, to.String(), from.String(), body, originalTranslated, requestedModel, prepared.ServiceTierRule)
	reporter.ObserveCodexPayload(e.cfg, body, configured)
	body = helps.ApplyServiceTierPolicy(ctx, e.cfg, auth, route.baseModel, original, originalTranslated, configured, prepared.ServiceTierRule, reporter)
	body, err = helps.RewriteCodexRequestEnvelope(body, route.envelope(keepParent))
	if err != nil {
		return codexHTTPPayload{}, err
	}
	if route.video == nil {
		body, err = e.applyCodexImageToolPolicy(auth, body, opts)
		if err != nil {
			return codexHTTPPayload{}, err
		}
	}

	compat := helps.APIKeyModelIsCompat(req)
	body, err = prepareCodexAudio(ctx, body, auth, baseURL)
	if err != nil {
		return codexHTTPPayload{}, err
	}
	body = helps.SanitizeCodexInputItemIDs(body)
	body = helps.SanitizeCodexReasoningEncryptedContent(ctx, "codex executor", body, compat)
	if route.mode != codexHTTPCompact {
		body, err = helps.EnsureCodexWebSearchHistoryTool(body, auth, prepared.ResponsesLite.Enabled)
		if err != nil {
			return codexHTTPPayload{}, err
		}
	}
	if err = instructions.CheckFinal(body); err != nil {
		return codexHTTPPayload{}, err
	}
	body = helps.FilterCodexInclude(body, baseURL)
	body = helps.NormalizeCodexToolArguments(body)
	body = helps.NormalizeCodexToolSelection(body)
	body = prepared.ResponsesLite.ApplyBody(body, false)
	body, multiAgent := helps.OptimizeCodexMultiAgentV2Request(body, prepared.MultiAgentV2, compat)
	var scope helps.CodexReasoningReplayScope
	if route.mode != codexHTTPCompact {
		authID := ""
		if auth != nil {
			authID = auth.ID
		}
		namespace := helps.ReasoningReplayNamespace(ctx, e.Identifier(), authID, auth.RuntimeInstanceID())
		body, scope = e.clients.ApplyCodexReasoningReplay(ctx, from.String(), namespace, route.baseModel, original, body, req.Metadata, opts.Metadata, opts.Headers)
	}
	return codexHTTPPayload{
		original: original, body: body, instructions: instructions, multiAgent: multiAgent,
		searchReplay: search, replayScope: scope,
	}, nil
}

func (e *CodexExecutor) translateCodexRequestBodies(ctx context.Context, from, to sdktranslator.Format, baseModel string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, stream bool, translated ...bool) ([]byte, []byte, []byte) {
	if from == sdktranslator.FormatCodex || from == sdktranslator.FormatOpenAIResponse {
		enabled := e.codexPreparedSessionIdentity(ctx, req, opts).OrphanDelegationCompatibility
		if enabled {
			payload := helps.RewriteCodexOrphanDelegationInput(req.Payload, true)
			if len(opts.OriginalRequest) > 0 {
				if bytes.Equal(opts.OriginalRequest, req.Payload) {
					opts.OriginalRequest = payload
				} else {
					opts.OriginalRequest = helps.RewriteCodexOrphanDelegationInput(opts.OriginalRequest, true)
				}
			}
			req.Payload = payload
		}
	}
	return translateCodexRequestBodies(from, to, baseModel, req, opts, stream, translated...)
}

func translateCodexRequestBodies(from, to sdktranslator.Format, baseModel string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, stream bool, translated ...bool) ([]byte, []byte, []byte) {
	originalPayload := req.Payload
	if len(opts.OriginalRequest) > 0 {
		originalPayload = opts.OriginalRequest
	}
	isCompat := helps.APIKeyModelIsCompat(req)
	body := req.Payload
	if len(translated) == 0 || !translated[0] || from == sdktranslator.FormatCodex || from == sdktranslator.FormatOpenAIResponse {
		body = helps.TranslateRequestWithAPIKeyModelCompatibility(from, to, baseModel, req.Payload, stream, isCompat)
	}
	originalTranslated := body
	body = helps.DefaultCodexParallelToolCalls(body)
	if len(originalPayload) > 0 && !bytes.Equal(originalPayload, req.Payload) {
		originalTranslated = helps.TranslateRequestWithAPIKeyModelCompatibility(from, to, baseModel, originalPayload, stream, isCompat)
	}
	return originalPayload, originalTranslated, body
}

func dropCodexRawRequestCopies(req *cliproxyexecutor.Request, opts *cliproxyexecutor.Options) {
	if req != nil {
		req.Payload = nil
	}
	if opts != nil {
		opts.OriginalRequest = nil
	}
}

func codexStreamBodyRefs(ctx context.Context, opts cliproxyexecutor.Options, originalPayload, body, releasedOriginalPayload, releasedBody []byte) (*cliproxyexecutor.ReleasableBytes, *cliproxyexecutor.ReleasableBytes, func()) {
	originalRef := cliproxyexecutor.NewReleasableBytes(originalPayload)
	bodyRef := cliproxyexecutor.NewReleasableBytes(body)
	ctrl := cliproxyexecutor.RequestBodyReleaseControllerFromOptions(opts)
	if ctrl == nil {
		ctrl = cliproxyexecutor.RequestBodyReleaseControllerFromContext(ctx)
	}
	if ctrl == nil || ctrl.LogOnly() {
		return originalRef, bodyRef, func() {}
	}
	unregister := ctrl.RegisterReleaseCallback(func([]byte) {
		originalRef.Replace(releasedOriginalPayload)
		bodyRef.Replace(releasedBody)
	})
	return originalRef, bodyRef, unregister
}

func slimCodexOriginalPayloadForTranslation(from sdktranslator.Format, original []byte) []byte {
	if len(original) == 0 {
		return nil
	}
	tools := gjson.GetBytes(original, "tools")
	if !tools.IsArray() {
		return nil
	}
	switch from {
	case sdktranslator.FormatOpenAI, sdktranslator.FormatOpenAIResponse:
		return slimCodexOpenAITools(tools.Array())
	case sdktranslator.FormatClaude:
		return slimCodexClaudeTools(tools.Array())
	case sdktranslator.FormatGemini:
		return slimCodexGeminiTools(tools.Array())
	default:
		return nil
	}
}

func slimCodexOpenAITools(tools []gjson.Result) []byte {
	out := []byte(`{"tools":[]}`)
	index := 0
	for _, tool := range tools {
		if tool.Get("type").String() == "custom" {
			namePath := "name"
			if tool.Get("custom").IsObject() {
				namePath = "custom.name"
			}
			if name := tool.Get(namePath).String(); name != "" {
				entry, _ := sjson.SetBytes([]byte(`{"type":"custom"}`), namePath, name)
				out, _ = sjson.SetRawBytes(out, fmt.Sprintf("tools.%d", index), entry)
				index++
			}
			continue
		}
		name := strings.TrimSpace(tool.Get("function.name").String())
		if name == "" {
			continue
		}
		entry := []byte(`{"type":"function","function":{}}`)
		entry, _ = sjson.SetBytes(entry, "function.name", name)
		out, _ = sjson.SetRawBytes(out, fmt.Sprintf("tools.%d", index), entry)
		index++
	}
	if index == 0 {
		return nil
	}
	return out
}

func slimCodexClaudeTools(tools []gjson.Result) []byte {
	out := []byte(`{"tools":[]}`)
	index := 0
	for _, tool := range tools {
		name := strings.TrimSpace(tool.Get("name").String())
		if name == "" {
			continue
		}
		entry := []byte(`{}`)
		entry, _ = sjson.SetBytes(entry, "name", name)
		out, _ = sjson.SetRawBytes(out, fmt.Sprintf("tools.%d", index), entry)
		index++
	}
	if index == 0 {
		return nil
	}
	return out
}

func slimCodexGeminiTools(tools []gjson.Result) []byte {
	out := []byte(`{"tools":[]}`)
	toolIndex := 0
	for _, tool := range tools {
		declarations := tool.Get("functionDeclarations")
		if !declarations.IsArray() {
			continue
		}
		entry := []byte(`{"functionDeclarations":[]}`)
		declarationIndex := 0
		for _, declaration := range declarations.Array() {
			name := strings.TrimSpace(declaration.Get("name").String())
			if name == "" {
				continue
			}
			item := []byte(`{}`)
			item, _ = sjson.SetBytes(item, "name", name)
			entry, _ = sjson.SetRawBytes(entry, fmt.Sprintf("functionDeclarations.%d", declarationIndex), item)
			declarationIndex++
		}
		if declarationIndex == 0 {
			continue
		}
		out, _ = sjson.SetRawBytes(out, fmt.Sprintf("tools.%d", toolIndex), entry)
		toolIndex++
	}
	if toolIndex == 0 {
		return nil
	}
	return out
}

func slimCodexBodyForStreamUsage(body []byte) []byte {
	if len(body) == 0 {
		return nil
	}
	tools := gjson.GetBytes(body, "tools")
	if !tools.IsArray() {
		return nil
	}
	out := []byte(`{"tools":[]}`)
	index := 0
	for _, tool := range tools.Array() {
		if tool.Get("type").String() != "image_generation" {
			continue
		}
		entry := []byte(`{"type":"image_generation"}`)
		if model := strings.TrimSpace(tool.Get("model").String()); model != "" {
			entry, _ = sjson.SetBytes(entry, "model", model)
		}
		out, _ = sjson.SetRawBytes(out, fmt.Sprintf("tools.%d", index), entry)
		index++
	}
	if index == 0 {
		return nil
	}
	return out
}
