package executor

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
)

func (e *AntigravityExecutor) attemptCreditsFallback(
	ctx context.Context,
	auth *cliproxyauth.Auth,
	httpClient *http.Client,
	token string,
	modelName string,
	payload []byte,
	stream bool,
	alt string,
	baseURL string,
	originalBody []byte,
) (*http.Response, bool) {
	if cliproxyexecutor.SingleAttempt(ctx) || !antigravityCreditsRetryEnabled(e.cfg) || !cliproxyauth.AntigravityCreditsAllowed(ctx) {
		return nil, false
	}
	if decideAntigravity429(originalBody).kind != antigravity429DecisionFullQuotaExhausted {
		return nil, false
	}
	now := time.Now()
	if shouldForcePermanentDisableCredits(originalBody) {
		clearAntigravityPreferCredits(auth, modelName)
		markAntigravityCreditsPermanentlyDisabled(auth)
		return nil, false
	}

	if antigravityHasExplicitCreditsBalanceExhaustedReason(originalBody) {
		clearAntigravityPreferCredits(auth, modelName)
		markAntigravityCreditsPermanentlyDisabled(auth)
		return nil, false
	}

	if antigravityCreditsDisabled(auth, now) {
		return nil, false
	}
	creditsPayload := injectEnabledCreditTypes(payload)
	if len(creditsPayload) == 0 {
		return nil, false
	}

	httpReq, errReq := e.buildRequest(ctx, auth, token, modelName, creditsPayload, stream, alt, baseURL)
	if errReq != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, errReq)
		clearAntigravityPreferCredits(auth, modelName)
		recordAntigravityCreditsFailure(auth, now)
		return nil, true
	}
	if !cliproxyauth.AntigravityCreditsAllowed(ctx) {
		if httpReq.Body != nil {
			_ = httpReq.Body.Close()
		}
		return nil, false
	}
	httpResp, errDo := helps.DoUpstreamHTTPRequest(httpClient, httpReq)
	if errDo != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, errDo)
		clearAntigravityPreferCredits(auth, modelName)
		recordAntigravityCreditsFailure(auth, now)
		return nil, true
	}
	if httpResp.StatusCode >= http.StatusOK && httpResp.StatusCode < http.StatusMultipleChoices {
		retryAfter, _ := helps.ParseRetryDelay(originalBody)
		markAntigravityPreferCredits(auth, modelName, now, retryAfter)
		markAntigravityCreditsAvailable(auth, now)
		return httpResp, true
	}

	helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
	bodyBytes, errRead := io.ReadAll(httpResp.Body)
	if errClose := httpResp.Body.Close(); errClose != nil {
		log.Errorf("antigravity executor: close credits fallback response body error: %v", errClose)
	}
	if errRead != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, errRead)
		clearAntigravityPreferCredits(auth, modelName)
		recordAntigravityCreditsFailure(auth, now)
		return nil, true
	}
	helps.AppendAPIResponseChunk(ctx, e.cfg, bodyBytes)
	if shouldForcePermanentDisableCredits(bodyBytes) {
		clearAntigravityPreferCredits(auth, modelName)
		markAntigravityCreditsPermanentlyDisabled(auth)
		return nil, true
	}

	if antigravityHasExplicitCreditsBalanceExhaustedReason(bodyBytes) {
		clearAntigravityPreferCredits(auth, modelName)
		markAntigravityCreditsPermanentlyDisabled(auth)
		return nil, true
	}

	clearAntigravityPreferCredits(auth, modelName)
	recordAntigravityCreditsFailure(auth, now)
	return nil, true
}

func (e *AntigravityExecutor) handleDirectCreditsFailure(ctx context.Context, auth *cliproxyauth.Auth, modelName string, reqErr error) {
	if reqErr != nil {
		if shouldForcePermanentDisableCredits(reqErrBody(reqErr)) {
			clearAntigravityPreferCredits(auth, modelName)
			markAntigravityCreditsPermanentlyDisabled(auth)
			return
		}

		if antigravityHasExplicitCreditsBalanceExhaustedReason(reqErrBody(reqErr)) {
			clearAntigravityPreferCredits(auth, modelName)
			markAntigravityCreditsPermanentlyDisabled(auth)
			return
		}

		helps.RecordAPIResponseError(ctx, e.cfg, reqErr)
	}
	clearAntigravityPreferCredits(auth, modelName)
	recordAntigravityCreditsFailure(auth, time.Now())
}
func reqErrBody(reqErr error) []byte {
	if reqErr == nil {
		return nil
	}
	msg := reqErr.Error()
	if strings.TrimSpace(msg) == "" {
		return nil
	}
	return []byte(msg)
}

func shouldForcePermanentDisableCredits(body []byte) bool {
	return antigravityHasExplicitCreditsBalanceExhaustedReason(body)
}

// Execute performs a non-streaming request to the Antigravity API.
func (e *AntigravityExecutor) Execute(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (resp cliproxyexecutor.Response, err error) {
	ctx = e.translationContext(ctx)
	if opts.Alt == "responses/compact" {
		return resp, statusErr{code: http.StatusNotImplemented, msg: "/responses/compact not supported"}
	}
	baseModel := thinking.ParseSuffix(req.Model).ModelName
	if inCooldown, remaining := antigravityIsInShortCooldown(auth, baseModel, time.Now()); inCooldown {
		log.Debugf("antigravity executor: auth %s in short cooldown for model %s (%s remaining), returning 429 to switch auth", auth.ID, baseModel, remaining)
		d := remaining
		return resp, statusErr{code: http.StatusTooManyRequests, msg: fmt.Sprintf("auth in short cooldown, %s remaining", remaining), retryAfter: &d}
	}

	mode := antigravityJSON
	if strings.Contains(strings.ToLower(baseModel), "claude") || strings.Contains(baseModel, "gemini-3-pro") || strings.Contains(baseModel, "gemini-3.1-flash-image") {
		mode = antigravityBufferedSSE
	}
	reporter := helps.NewUsageReporter(ctx, e.Identifier(), baseModel, auth)
	defer reporter.TrackFailure(ctx, &err)

	from := opts.SourceFormat
	to := sdktranslator.FromString("antigravity")
	multiAgentResponse := helps.CodexPlaintextResponsePolicy(ctx, opts.Headers, e.cfg, from)

	token, auth, originalPayload, translated, err := e.prepareAntigravityPayload(ctx, auth, baseModel, req, opts, from, to, mode != antigravityJSON)
	if err != nil {
		return resp, err
	}
	reporter.SetRequestServiceTierFromPayload(translated)
	originalRef, translatedRef, unregisterBodies := helps.RequestBodyRefs(ctx, opts, originalPayload, translated)
	defer unregisterBodies()
	defer originalRef.Release()
	defer translatedRef.Release()
	originalPayload = nil
	translated = nil
	req.Payload = nil
	opts.OriginalRequest = nil

	attempt, errOpen := e.openAntigravityResponse(ctx, &antigravityRequest{
		auth: auth, model: baseModel, token: token, mode: mode, req: req, opts: opts, translated: translatedRef,
	})
	if errOpen != nil {
		return resp, errOpen
	}
	var body []byte
	if mode == antigravityBufferedSSE {
		if attempt.directCredits {
			markAntigravityCreditsAvailable(auth, time.Now())
		}
		body, err = e.readAntigravityStream(ctx, attempt.response, reporter)
	} else {
		body, err = e.readAntigravityBody(ctx, attempt.response)
		if err == nil {
			if attempt.directCredits {
				markAntigravityCreditsAvailable(auth, time.Now())
			}
			helps.CacheAntigravityReasoningReplayFromResponse(ctx, attempt.replay, attempt.payload, body)
		}
	}
	if err != nil {
		return resp, err
	}
	body = e.resolveWebSearchGroundingURLs(ctx, auth, from, originalRef.Bytes(), translatedRef.Bytes(), body)
	reporter.Publish(ctx, helps.ParseAntigravityUsage(body))
	var param any
	resp.Payload = multiAgentResponse.TranslateNonStream(ctx, to, from, req.Model, originalRef.Bytes(), translatedRef.Bytes(), body, &param)
	resp.Headers = attempt.response.Header.Clone()
	reporter.EnsurePublished(ctx)
	return resp, nil
}

// prepareAntigravityPayload applies the same source validation and translation to both response modes.
func (e *AntigravityExecutor) prepareAntigravityPayload(ctx context.Context, auth *cliproxyauth.Auth, baseModel string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, from, to sdktranslator.Format, stream bool) (string, *cliproxyauth.Auth, []byte, []byte, error) {
	originalPayloadSource := req.Payload
	if len(opts.OriginalRequest) > 0 {
		originalPayloadSource = opts.OriginalRequest
	}
	originalPayload := originalPayloadSource
	originalPayload, errValidate := validateAntigravityRequestSignatures(ctx, from, originalPayload)
	if errValidate != nil {
		return "", nil, nil, nil, errValidate
	}
	originalPayload = prepareAntigravityWebSearchTranslationPayload(auth, baseModel, originalPayload)
	originalPayload, errNormalize := helps.NormalizeCodexMultiAgentRequest(ctx, opts.Headers, e.cfg, from, to, originalPayload)
	if errNormalize != nil {
		return "", nil, nil, nil, errNormalize
	}
	token, updatedAuth, errToken := e.ensureAccessToken(ctx, auth)
	if errToken != nil {
		return "", nil, nil, nil, errToken
	}
	if updatedAuth != nil {
		auth = updatedAuth
	}
	// Both inputs are the validated, normalized original. Keep the pre-thinking
	// translation for default payload rules without running the translator twice.
	originalTranslated := sdktranslator.Default().TranslateRequestContext(ctx, from, to, baseModel, originalPayload, stream, helps.TranslationOptions(req))
	req.Payload = originalPayload
	translated, err := helps.ApplyRequestThinking(originalTranslated, req, opts, from.String(), to.String(), e.Identifier())
	if err != nil {
		return "", nil, nil, nil, err
	}

	requestedModel := helps.PayloadRequestedModel(opts, req.Model)
	translated = helps.ApplyPayloadConfigWithRoot(e.cfg, baseModel, "antigravity", "request", translated, originalTranslated, requestedModel, opts.SourceFormat.String())
	return token, auth, originalPayload, translated, nil
}

// Consume the borrowed scanner data synchronously. Sending scanner.Bytes()
// through a channel allowed the producer to overwrite unread payloads.
func (e *AntigravityExecutor) readAntigravityStream(ctx context.Context, resp *http.Response, reporter *helps.UsageReporter) ([]byte, error) {
	defer func() {
		if err := resp.Body.Close(); err != nil {
			log.Errorf("antigravity executor: close response body error: %v", err)
		}
	}()
	var answer helps.AntigravityBufferedResponse
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(nil, streamScannerBuffer)
	for scanner.Scan() {
		line := scanner.Bytes()
		helps.AppendAPIResponseChunk(ctx, e.cfg, line)
		payload := helps.JSONPayload(helps.FilterSSEUsageMetadata(line))
		if len(payload) == 0 {
			continue
		}
		if detail, ok := helps.ParseAntigravityStreamUsage(payload); ok {
			reporter.Publish(ctx, detail)
		}
		answer.Append(payload)
	}
	if err := scanner.Err(); err != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		reporter.PublishFailure(ctx, err)
		return nil, err
	}
	return answer.Response(), nil
}
