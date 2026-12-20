package executor

import (
	"bufio"
	"bytes"
	"context"
	"errors"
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
	if cliproxyexecutor.SingleAttempt(ctx) || !antigravityCreditsRetryEnabled(e.cfg) {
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
	if opts.Alt == "responses/compact" {
		return resp, statusErr{code: http.StatusNotImplemented, msg: "/responses/compact not supported"}
	}
	baseModel := thinking.ParseSuffix(req.Model).ModelName
	if inCooldown, remaining := antigravityIsInShortCooldown(auth, baseModel, time.Now()); inCooldown {
		log.Debugf("antigravity executor: auth %s in short cooldown for model %s (%s remaining), returning 429 to switch auth", auth.ID, baseModel, remaining)
		d := remaining
		return resp, statusErr{code: http.StatusTooManyRequests, msg: fmt.Sprintf("auth in short cooldown, %s remaining", remaining), retryAfter: &d}
	}

	isClaude := strings.Contains(strings.ToLower(baseModel), "claude")
	if isClaude || strings.Contains(baseModel, "gemini-3-pro") || strings.Contains(baseModel, "gemini-3.1-flash-image") {
		return e.executeClaudeNonStream(ctx, auth, req, opts)
	}

	reporter := helps.NewUsageReporter(ctx, e.Identifier(), baseModel, auth)
	defer reporter.TrackFailure(ctx, &err)

	from := opts.SourceFormat
	to := sdktranslator.FromString("antigravity")
	multiAgentResponse := helps.CodexPlaintextResponsePolicy(ctx, opts.Headers, e.cfg, from)

	originalPayloadSource := req.Payload
	if len(opts.OriginalRequest) > 0 {
		originalPayloadSource = opts.OriginalRequest
	}
	originalPayload := originalPayloadSource
	originalPayload, errValidate := validateAntigravityRequestSignatures(from, originalPayload)
	if errValidate != nil {
		return resp, errValidate
	}
	originalPayload = prepareAntigravityWebSearchTranslationPayload(auth, baseModel, originalPayload)
	originalPayload, errNormalize := helps.NormalizeCodexMultiAgentRequest(ctx, opts.Headers, e.cfg, from, to, originalPayload)
	if errNormalize != nil {
		return resp, errNormalize
	}
	req.Payload = originalPayload
	token, updatedAuth, errToken := e.ensureAccessToken(ctx, auth)
	if errToken != nil {
		return resp, errToken
	}
	if updatedAuth != nil {
		auth = updatedAuth
	}
	originalTranslated := sdktranslator.TranslateRequest(from, to, baseModel, originalPayload, false)
	translated := sdktranslator.TranslateRequest(from, to, baseModel, req.Payload, false)

	translated, err = helps.ApplyThinkingWithSourcePayload(translated, req.Payload, opts.OriginalRequest, req.Model, from.String(), to.String(), e.Identifier())
	if err != nil {
		return resp, err
	}

	requestedModel := helps.PayloadRequestedModel(opts, req.Model)
	translated = helps.ApplyPayloadConfigWithRoot(e.cfg, baseModel, "antigravity", "request", translated, originalTranslated, requestedModel, opts.SourceFormat.String())
	reporter.SetRequestServiceTierFromPayload(translated)
	originalRef, translatedRef, unregisterBodies := helps.RequestBodyRefs(ctx, opts, originalPayload, translated)
	defer unregisterBodies()
	defer originalRef.Release()
	defer translatedRef.Release()
	originalPayloadSource = nil
	originalPayload = nil
	originalTranslated = nil
	translated = nil
	req.Payload = nil
	opts.OriginalRequest = nil

	baseURLs := antigravityBaseURLFallbackOrder(auth)
	if cliproxyexecutor.SingleAttempt(ctx) && len(baseURLs) > 1 {
		baseURLs = baseURLs[:1]
	}
	httpClient := newAntigravityHTTPClient(ctx, e.cfg, auth, 0)
	attempts := antigravityRetryAttempts(auth, e.cfg)
	if cliproxyexecutor.SingleAttempt(ctx) {
		attempts = 1
	}
	useCredits := cliproxyauth.AntigravityCreditsRequested(ctx) && antigravityCreditsRetryEnabled(e.cfg)

attemptLoop:
	for attempt := 0; attempt < attempts; attempt++ {
		if !helps.RequestBodyReplayable(ctx, opts) {
			err = statusErr{code: http.StatusRequestTimeout, msg: "request body released before antigravity retry"}
			return resp, err
		}
		var lastStatus int
		var lastBody []byte
		var lastErr error

		for idx, baseURL := range baseURLs {
			if !helps.RequestBodyReplayable(ctx, opts) {
				err = statusErr{code: http.StatusRequestTimeout, msg: "request body released before antigravity fallback"}
				return resp, err
			}
			basePayload := translatedRef.Bytes()
			requestPayload := basePayload
			usedCreditsDirect := false
			if antigravityShouldUseCreditsDirect(e.cfg, auth, baseModel, useCredits, time.Now()) {
				if creditsPayload := injectEnabledCreditTypes(basePayload); len(creditsPayload) > 0 {
					requestPayload = creditsPayload
					usedCreditsDirect = true
				}
			}
			replayScope := helps.AntigravityReasoningReplayScope{}
			if helps.AntigravityUsesReasoningReplayCache(baseModel) {
				requestPayload, replayScope, err = helps.PrepareAntigravityGeminiReasoningReplayPayload(ctx, baseModel, req, opts, requestPayload)
				if err != nil {
					return resp, err
				}
			}

			httpReq, errReq := e.buildRequest(ctx, auth, token, baseModel, requestPayload, false, opts.Alt, baseURL)
			if errReq != nil {
				err = errReq
				return resp, err
			}

			httpResp, errDo := helps.DoUpstreamHTTPRequest(httpClient, httpReq)
			if errDo != nil {
				helps.RecordAPIResponseError(ctx, e.cfg, errDo)
				if errors.Is(errDo, context.Canceled) || errors.Is(errDo, context.DeadlineExceeded) {
					return resp, errDo
				}
				lastStatus = 0
				lastBody = nil
				lastErr = errDo
				if idx+1 < len(baseURLs) {
					log.Debugf("antigravity executor: request error on base url %s, retrying with fallback base url: %s", baseURL, baseURLs[idx+1])
					continue
				}
				err = errDo
				return resp, err
			}

			helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
			bodyBytes, errRead := io.ReadAll(httpResp.Body)
			if errClose := httpResp.Body.Close(); errClose != nil {
				log.Errorf("antigravity executor: close response body error: %v", errClose)
			}
			if errRead != nil {
				helps.RecordAPIResponseError(ctx, e.cfg, errRead)
				err = errRead
				return resp, err
			}
			helps.AppendAPIResponseChunk(ctx, e.cfg, bodyBytes)

			if httpResp.StatusCode == http.StatusTooManyRequests {
				decision := decideAntigravity429(bodyBytes)
				switch decision.kind {
				case antigravity429DecisionInstantRetrySameAuth:
					if attempt+1 < attempts {
						if decision.retryAfter != nil && *decision.retryAfter > 0 {
							wait := antigravityInstantRetryDelay(*decision.retryAfter)
							log.Debugf("antigravity executor: instant retry for model %s, waiting %s", baseModel, wait)
							if errWait := antigravityWait(ctx, wait); errWait != nil {

								return resp, errWait
							}
						}
						continue attemptLoop
					}
				case antigravity429DecisionShortCooldownSwitchAuth:
					if decision.retryAfter != nil && *decision.retryAfter > 0 {
						markAntigravityShortCooldown(auth, baseModel, time.Now(), *decision.retryAfter)
						log.Debugf("antigravity executor: short quota cooldown (%s) for model %s, recorded cooldown and skipping credits fallback", *decision.retryAfter, baseModel)
					}
				case antigravity429DecisionFullQuotaExhausted:
					if usedCreditsDirect {
						clearAntigravityPreferCredits(auth, baseModel)
						recordAntigravityCreditsFailure(auth, time.Now())
					} else {
						var creditsResp *http.Response
						if !cliproxyexecutor.SingleAttempt(ctx) && helps.RequestBodyReplayable(ctx, opts) {
							creditsResp, _ = e.attemptCreditsFallback(ctx, auth, httpClient, token, baseModel, requestPayload, false, opts.Alt, baseURL, bodyBytes)
						}
						if creditsResp != nil {
							helps.RecordAPIResponseMetadata(ctx, e.cfg, creditsResp.StatusCode, creditsResp.Header.Clone())
							creditsBody, errCreditsRead := io.ReadAll(creditsResp.Body)
							if errClose := creditsResp.Body.Close(); errClose != nil {
								log.Errorf("antigravity executor: close credits success response body error: %v", errClose)
							}
							if errCreditsRead != nil {
								helps.RecordAPIResponseError(ctx, e.cfg, errCreditsRead)
								err = errCreditsRead
								return resp, err
							}
							helps.AppendAPIResponseChunk(ctx, e.cfg, creditsBody)
							helps.CacheAntigravityReasoningReplayFromResponse(ctx, replayScope, requestPayload, creditsBody)
							creditsBody = e.resolveWebSearchGroundingURLs(ctx, auth, from, originalRef.Bytes(), translatedRef.Bytes(), creditsBody)
							reporter.Publish(ctx, helps.ParseAntigravityUsage(creditsBody))
							var param any
							converted := multiAgentResponse.TranslateNonStream(ctx, to, from, req.Model, originalRef.Bytes(), translatedRef.Bytes(), creditsBody, &param)
							resp = cliproxyexecutor.Response{Payload: converted, Headers: creditsResp.Header.Clone()}
							reporter.EnsurePublished(ctx)
							return resp, nil
						}
					}
				}
			}

			if httpResp.StatusCode < http.StatusOK || httpResp.StatusCode >= http.StatusMultipleChoices {
				log.Debugf("antigravity executor: upstream error status: %d, body: %s", httpResp.StatusCode, helps.SummarizeErrorBody(httpResp.Header.Get("Content-Type"), bodyBytes))
				lastStatus = httpResp.StatusCode
				lastBody = append([]byte(nil), bodyBytes...)
				lastErr = nil
				if httpResp.StatusCode == http.StatusTooManyRequests && idx+1 < len(baseURLs) {
					log.Debugf("antigravity executor: rate limited on base url %s, retrying with fallback base url: %s", baseURL, baseURLs[idx+1])
					continue
				}
				if antigravityShouldRetryTransientResourceExhausted429(httpResp.StatusCode, bodyBytes) && attempt+1 < attempts {
					delay := antigravityTransient429RetryDelay(attempt)
					log.Debugf("antigravity executor: transient 429 resource exhausted for model %s, retrying in %s (attempt %d/%d)", baseModel, delay, attempt+1, attempts)
					if errWait := antigravityWait(ctx, delay); errWait != nil {
						return resp, errWait
					}
					continue attemptLoop
				}
				if antigravityShouldRetryNoCapacity(httpResp.StatusCode, bodyBytes) {
					if idx+1 < len(baseURLs) {
						log.Debugf("antigravity executor: no capacity on base url %s, retrying with fallback base url: %s", baseURL, baseURLs[idx+1])
						continue
					}
					if attempt+1 < attempts {
						delay := antigravityNoCapacityRetryDelay(attempt)
						log.Debugf("antigravity executor: no capacity for model %s, retrying in %s (attempt %d/%d)", baseModel, delay, attempt+1, attempts)
						if errWait := antigravityWait(ctx, delay); errWait != nil {
							return resp, errWait
						}
						continue attemptLoop
					}
				}
				if antigravityShouldRetrySoftRateLimit(httpResp.StatusCode, bodyBytes) {
					if attempt+1 < attempts {
						delay := antigravitySoftRateLimitDelay(attempt)
						log.Debugf("antigravity executor: soft rate limit for model %s, retrying in %s (attempt %d/%d)", baseModel, delay, attempt+1, attempts)
						if errWait := antigravityWait(ctx, delay); errWait != nil {
							return resp, errWait
						}
						continue attemptLoop
					}
				}
				if errClear := helps.ClearAntigravityReasoningReplayOnInvalidSignature(ctx, replayScope, httpResp.StatusCode, bodyBytes); errClear != nil {
					return resp, errClear
				}
				err = newAntigravityStatusErr(httpResp.StatusCode, bodyBytes)
				return resp, err
			}

			if usedCreditsDirect {
				markAntigravityCreditsAvailable(auth, time.Now())
			}
			helps.CacheAntigravityReasoningReplayFromResponse(ctx, replayScope, requestPayload, bodyBytes)
			bodyBytes = e.resolveWebSearchGroundingURLs(ctx, auth, from, originalRef.Bytes(), translatedRef.Bytes(), bodyBytes)
			reporter.Publish(ctx, helps.ParseAntigravityUsage(bodyBytes))
			var param any
			converted := multiAgentResponse.TranslateNonStream(ctx, to, from, req.Model, originalRef.Bytes(), translatedRef.Bytes(), bodyBytes, &param)
			resp = cliproxyexecutor.Response{Payload: converted, Headers: httpResp.Header.Clone()}
			reporter.EnsurePublished(ctx)
			return resp, nil
		}

		switch {
		case lastStatus != 0:
			err = newAntigravityStatusErr(lastStatus, lastBody)
		case lastErr != nil:
			err = lastErr
		default:
			err = statusErr{code: http.StatusServiceUnavailable, msg: "antigravity executor: no base url available"}
		}
		return resp, err
	}

	return resp, err
}

// executeClaudeNonStream performs a claude non-streaming request to the Antigravity API.
func (e *AntigravityExecutor) executeClaudeNonStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (resp cliproxyexecutor.Response, err error) {
	baseModel := thinking.ParseSuffix(req.Model).ModelName
	if inCooldown, remaining := antigravityIsInShortCooldown(auth, baseModel, time.Now()); inCooldown {
		log.Debugf("antigravity executor: auth %s in short cooldown for model %s (%s remaining), returning 429 to switch auth", auth.ID, baseModel, remaining)
		d := remaining
		return resp, statusErr{code: http.StatusTooManyRequests, msg: fmt.Sprintf("auth in short cooldown, %s remaining", remaining), retryAfter: &d}
	}

	reporter := helps.NewUsageReporter(ctx, e.Identifier(), baseModel, auth)
	defer reporter.TrackFailure(ctx, &err)

	from := opts.SourceFormat
	to := sdktranslator.FromString("antigravity")
	multiAgentResponse := helps.CodexPlaintextResponsePolicy(ctx, opts.Headers, e.cfg, from)

	token, auth, originalPayload, translated, err := e.prepareClaudePayload(ctx, auth, baseModel, req, opts, from, to)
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

	baseURLs := antigravityBaseURLFallbackOrder(auth)
	if cliproxyexecutor.SingleAttempt(ctx) && len(baseURLs) > 1 {
		baseURLs = baseURLs[:1]
	}
	httpClient := newAntigravityHTTPClient(ctx, e.cfg, auth, 0)

	attempts := antigravityRetryAttempts(auth, e.cfg)
	if cliproxyexecutor.SingleAttempt(ctx) {
		attempts = 1
	}
	useCredits := cliproxyauth.AntigravityCreditsRequested(ctx) && antigravityCreditsRetryEnabled(e.cfg)

attemptLoop:
	for attempt := 0; attempt < attempts; attempt++ {
		if !helps.RequestBodyReplayable(ctx, opts) {
			err = statusErr{code: http.StatusRequestTimeout, msg: "request body released before antigravity retry"}
			return resp, err
		}
		var lastStatus int
		var lastBody []byte
		var lastErr error

		for idx, baseURL := range baseURLs {
			if !helps.RequestBodyReplayable(ctx, opts) {
				err = statusErr{code: http.StatusRequestTimeout, msg: "request body released before antigravity fallback"}
				return resp, err
			}
			basePayload := translatedRef.Bytes()
			requestPayload := basePayload
			usedCreditsDirect := false
			if antigravityShouldUseCreditsDirect(e.cfg, auth, baseModel, useCredits, time.Now()) {
				if creditsPayload := injectEnabledCreditTypes(basePayload); len(creditsPayload) > 0 {
					requestPayload = creditsPayload
					usedCreditsDirect = true
				}
			}
			httpReq, errReq := e.buildRequest(ctx, auth, token, baseModel, requestPayload, true, opts.Alt, baseURL)
			if errReq != nil {
				err = errReq
				return resp, err
			}

			httpResp, errDo := helps.DoUpstreamHTTPRequest(httpClient, httpReq)
			if errDo != nil {
				helps.RecordAPIResponseError(ctx, e.cfg, errDo)
				if errors.Is(errDo, context.Canceled) || errors.Is(errDo, context.DeadlineExceeded) {
					return resp, errDo
				}
				lastStatus = 0
				lastBody = nil
				lastErr = errDo
				if idx+1 < len(baseURLs) {
					log.Debugf("antigravity executor: request error on base url %s, retrying with fallback base url: %s", baseURL, baseURLs[idx+1])
					continue
				}
				err = errDo
				return resp, err
			}
			helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
			if httpResp.StatusCode < http.StatusOK || httpResp.StatusCode >= http.StatusMultipleChoices {
				bodyBytes, errRead := io.ReadAll(httpResp.Body)
				if errClose := httpResp.Body.Close(); errClose != nil {
					log.Errorf("antigravity executor: close response body error: %v", errClose)
				}
				if errRead != nil {
					helps.RecordAPIResponseError(ctx, e.cfg, errRead)
					if errors.Is(errRead, context.Canceled) || errors.Is(errRead, context.DeadlineExceeded) {
						err = errRead
						return resp, err
					}
					if errCtx := ctx.Err(); errCtx != nil {
						err = errCtx
						return resp, err
					}
					lastStatus = 0
					lastBody = nil
					lastErr = errRead
					if idx+1 < len(baseURLs) {
						log.Debugf("antigravity executor: read error on base url %s, retrying with fallback base url: %s", baseURL, baseURLs[idx+1])
						continue
					}
					err = errRead
					return resp, err
				}
				helps.AppendAPIResponseChunk(ctx, e.cfg, bodyBytes)
				if httpResp.StatusCode == http.StatusTooManyRequests {
					decision := decideAntigravity429(bodyBytes)

					switch decision.kind {
					case antigravity429DecisionInstantRetrySameAuth:
						if attempt+1 < attempts {
							if decision.retryAfter != nil && *decision.retryAfter > 0 {
								wait := antigravityInstantRetryDelay(*decision.retryAfter)
								log.Debugf("antigravity executor: instant retry for model %s, waiting %s", baseModel, wait)
								if errWait := antigravityWait(ctx, wait); errWait != nil {

									return resp, errWait
								}
							}
							continue attemptLoop
						}
					case antigravity429DecisionShortCooldownSwitchAuth:
						if decision.retryAfter != nil && *decision.retryAfter > 0 {
							markAntigravityShortCooldown(auth, baseModel, time.Now(), *decision.retryAfter)
							log.Debugf("antigravity executor: short quota cooldown (%s) for model %s, recorded cooldown and skipping credits fallback", *decision.retryAfter, baseModel)
						}
					case antigravity429DecisionFullQuotaExhausted:
						if usedCreditsDirect {
							clearAntigravityPreferCredits(auth, baseModel)
							recordAntigravityCreditsFailure(auth, time.Now())
						} else {
							var creditsResp *http.Response
							if helps.RequestBodyReplayable(ctx, opts) {
								creditsResp, _ = e.attemptCreditsFallback(ctx, auth, httpClient, token, baseModel, translatedRef.Bytes(), true, opts.Alt, baseURL, bodyBytes)
							}
							if creditsResp != nil {
								httpResp = creditsResp
								helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
							}
						}
					}
				}

				if httpResp.StatusCode >= http.StatusOK && httpResp.StatusCode < http.StatusMultipleChoices {
					goto streamSuccessClaudeNonStream
				}
				lastStatus = httpResp.StatusCode
				lastBody = append([]byte(nil), bodyBytes...)
				lastErr = nil
				if httpResp.StatusCode == http.StatusTooManyRequests && idx+1 < len(baseURLs) {
					log.Debugf("antigravity executor: rate limited on base url %s, retrying with fallback base url: %s", baseURL, baseURLs[idx+1])
					continue
				}
				if antigravityShouldRetryTransientResourceExhausted429(httpResp.StatusCode, bodyBytes) && attempt+1 < attempts {
					delay := antigravityTransient429RetryDelay(attempt)
					log.Debugf("antigravity executor: transient 429 resource exhausted for model %s, retrying in %s (attempt %d/%d)", baseModel, delay, attempt+1, attempts)
					if errWait := antigravityWait(ctx, delay); errWait != nil {
						return resp, errWait
					}
					continue attemptLoop
				}
				if antigravityShouldRetryNoCapacity(httpResp.StatusCode, bodyBytes) {
					if idx+1 < len(baseURLs) {
						log.Debugf("antigravity executor: no capacity on base url %s, retrying with fallback base url: %s", baseURL, baseURLs[idx+1])
						continue
					}
					if attempt+1 < attempts {
						delay := antigravityNoCapacityRetryDelay(attempt)
						log.Debugf("antigravity executor: no capacity for model %s, retrying in %s (attempt %d/%d)", baseModel, delay, attempt+1, attempts)
						if errWait := antigravityWait(ctx, delay); errWait != nil {
							return resp, errWait
						}
						continue attemptLoop
					}
				}
				if antigravityShouldRetrySoftRateLimit(httpResp.StatusCode, bodyBytes) {
					if attempt+1 < attempts {
						delay := antigravitySoftRateLimitDelay(attempt)
						log.Debugf("antigravity executor: soft rate limit for model %s, retrying in %s (attempt %d/%d)", baseModel, delay, attempt+1, attempts)
						if errWait := antigravityWait(ctx, delay); errWait != nil {
							return resp, errWait
						}
						continue attemptLoop
					}
				}
				err = newAntigravityStatusErr(httpResp.StatusCode, bodyBytes)
				return resp, err
			}

		streamSuccessClaudeNonStream:
			if usedCreditsDirect {
				markAntigravityCreditsAvailable(auth, time.Now())
			}
			out := make(chan cliproxyexecutor.StreamChunk)
			go func(resp *http.Response) {
				defer close(out)
				defer func() {
					if errClose := resp.Body.Close(); errClose != nil {
						log.Errorf("antigravity executor: close response body error: %v", errClose)
					}
				}()
				scanner := bufio.NewScanner(resp.Body)
				scanner.Buffer(nil, streamScannerBuffer)
				for scanner.Scan() {
					line := scanner.Bytes()
					helps.AppendAPIResponseChunk(ctx, e.cfg, line)

					// Filter usage metadata for all models
					// Only retain usage statistics in the terminal chunk
					line = helps.FilterSSEUsageMetadata(line)

					payload := helps.JSONPayload(line)
					if payload == nil {
						continue
					}

					if detail, ok := helps.ParseAntigravityStreamUsage(payload); ok {
						reporter.Publish(ctx, detail)
					}

					out <- cliproxyexecutor.StreamChunk{Payload: payload}
				}
				if errScan := scanner.Err(); errScan != nil {
					helps.RecordAPIResponseError(ctx, e.cfg, errScan)
					reporter.PublishFailure(ctx, errScan)
					out <- cliproxyexecutor.StreamChunk{Err: errScan}
				} else {
					reporter.EnsurePublished(ctx)
				}
			}(httpResp)

			var buffer bytes.Buffer
			for chunk := range out {
				if chunk.Err != nil {
					return resp, chunk.Err
				}
				if len(chunk.Payload) > 0 {
					_, _ = buffer.Write(chunk.Payload)
					_, _ = buffer.Write([]byte("\n"))
				}
			}
			resp = cliproxyexecutor.Response{Payload: e.convertStreamToNonStream(buffer.Bytes())}

			resp.Payload = e.resolveWebSearchGroundingURLs(ctx, auth, from, originalRef.Bytes(), translatedRef.Bytes(), resp.Payload)
			reporter.Publish(ctx, helps.ParseAntigravityUsage(resp.Payload))
			var param any
			converted := multiAgentResponse.TranslateNonStream(ctx, to, from, req.Model, originalRef.Bytes(), translatedRef.Bytes(), resp.Payload, &param)
			resp = cliproxyexecutor.Response{Payload: converted, Headers: httpResp.Header.Clone()}
			reporter.EnsurePublished(ctx)

			return resp, nil
		}

		switch {
		case lastStatus != 0:
			err = newAntigravityStatusErr(lastStatus, lastBody)
		case lastErr != nil:
			err = lastErr
		default:
			err = statusErr{code: http.StatusServiceUnavailable, msg: "antigravity executor: no base url available"}
		}
		return resp, err
	}

	return resp, err
}

// prepareClaudePayload applies the same source validation and translation to both response modes.
func (e *AntigravityExecutor) prepareClaudePayload(ctx context.Context, auth *cliproxyauth.Auth, baseModel string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, from, to sdktranslator.Format) (string, *cliproxyauth.Auth, []byte, []byte, error) {
	originalPayloadSource := req.Payload
	if len(opts.OriginalRequest) > 0 {
		originalPayloadSource = opts.OriginalRequest
	}
	originalPayload := originalPayloadSource
	originalPayload, errValidate := validateAntigravityRequestSignatures(from, originalPayload)
	if errValidate != nil {
		return "", nil, nil, nil, errValidate
	}
	originalPayload = prepareAntigravityWebSearchTranslationPayload(auth, baseModel, originalPayload)
	originalPayload, errNormalize := helps.NormalizeCodexMultiAgentRequest(ctx, opts.Headers, e.cfg, from, to, originalPayload)
	if errNormalize != nil {
		return "", nil, nil, nil, errNormalize
	}
	req.Payload = originalPayload
	token, updatedAuth, errToken := e.ensureAccessToken(ctx, auth)
	if errToken != nil {
		return "", nil, nil, nil, errToken
	}
	if updatedAuth != nil {
		auth = updatedAuth
	}
	originalTranslated := sdktranslator.TranslateRequest(from, to, baseModel, originalPayload, true)
	translated := sdktranslator.TranslateRequest(from, to, baseModel, req.Payload, true)

	translated, err := helps.ApplyThinkingWithSourcePayload(translated, req.Payload, opts.OriginalRequest, req.Model, from.String(), to.String(), e.Identifier())
	if err != nil {
		return "", nil, nil, nil, err
	}

	requestedModel := helps.PayloadRequestedModel(opts, req.Model)
	translated = helps.ApplyPayloadConfigWithRoot(e.cfg, baseModel, "antigravity", "request", translated, originalTranslated, requestedModel, opts.SourceFormat.String())
	return token, auth, originalPayload, translated, nil
}
