package executor

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/sjson"
)

// ExecuteStream performs a streaming request to the Antigravity API.
func (e *AntigravityExecutor) ExecuteStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (_ *cliproxyexecutor.StreamResult, err error) {
	if opts.Alt == "responses/compact" {
		return nil, statusErr{code: http.StatusNotImplemented, msg: "/responses/compact not supported"}
	}
	baseModel := thinking.ParseSuffix(req.Model).ModelName

	ctx = context.WithValue(ctx, "alt", "")
	if inCooldown, remaining := antigravityIsInShortCooldown(auth, baseModel, time.Now()); inCooldown {
		log.Debugf("antigravity executor: auth %s in short cooldown for model %s (%s remaining), returning 429 to switch auth", auth.ID, baseModel, remaining)
		d := remaining
		return nil, statusErr{code: http.StatusTooManyRequests, msg: fmt.Sprintf("auth in short cooldown, %s remaining", remaining), retryAfter: &d}
	}

	reporter := helps.NewUsageReporter(ctx, e.Identifier(), baseModel, auth)
	defer reporter.TrackFailure(ctx, &err)

	from := opts.SourceFormat
	to := sdktranslator.FromString("antigravity")
	multiAgentResponse := helps.CodexPlaintextResponsePolicy(ctx, opts.Headers, e.cfg, from)

	token, auth, originalPayload, translated, err := e.prepareClaudePayload(ctx, auth, baseModel, req, opts, from, to)
	if err != nil {
		return nil, err
	}
	reporter.SetRequestServiceTierFromPayload(translated)
	translated, _ = sjson.DeleteBytes(translated, "request.stream")
	originalRef, translatedRef, unregisterBodies := helps.RequestBodyRefs(ctx, opts, originalPayload, translated)
	cleanupBodies := func() {
		unregisterBodies()
		originalRef.Release()
		translatedRef.Release()
	}
	cleanupInStream := false
	defer func() {
		if !cleanupInStream {
			cleanupBodies()
		}
	}()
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
			cleanupBodies()
			err = statusErr{code: http.StatusRequestTimeout, msg: "request body released before antigravity retry"}
			return nil, err
		}
		var lastStatus int
		var lastBody []byte
		var lastErr error

		for idx, baseURL := range baseURLs {
			if !helps.RequestBodyReplayable(ctx, opts) {
				cleanupBodies()
				err = statusErr{code: http.StatusRequestTimeout, msg: "request body released before antigravity fallback"}
				return nil, err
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
					return nil, err
				}
			}
			httpReq, errReq := e.buildRequest(ctx, auth, token, baseModel, requestPayload, true, opts.Alt, baseURL)
			if errReq != nil {
				err = errReq
				return nil, err
			}
			httpResp, errDo := helps.DoUpstreamHTTPRequest(httpClient, httpReq)
			if errDo != nil {
				helps.RecordAPIResponseError(ctx, e.cfg, errDo)
				if errors.Is(errDo, context.Canceled) || errors.Is(errDo, context.DeadlineExceeded) {
					return nil, errDo
				}
				lastStatus = 0
				lastBody = nil
				lastErr = errDo
				if idx+1 < len(baseURLs) {
					log.Debugf("antigravity executor: request error on base url %s, retrying with fallback base url: %s", baseURL, baseURLs[idx+1])
					continue
				}
				err = errDo
				return nil, err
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
						return nil, err
					}
					if errCtx := ctx.Err(); errCtx != nil {
						err = errCtx
						return nil, err
					}
					lastStatus = 0
					lastBody = nil
					lastErr = errRead
					if idx+1 < len(baseURLs) {
						log.Debugf("antigravity executor: read error on base url %s, retrying with fallback base url: %s", baseURL, baseURLs[idx+1])
						continue
					}
					err = errRead
					return nil, err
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

									return nil, errWait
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
								creditsResp, _ = e.attemptCreditsFallback(ctx, auth, httpClient, token, baseModel, requestPayload, true, opts.Alt, baseURL, bodyBytes)
							}
							if creditsResp != nil {
								httpResp = creditsResp
								helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
							}
						}
					}
				}

				if httpResp.StatusCode >= http.StatusOK && httpResp.StatusCode < http.StatusMultipleChoices {
					goto streamSuccessExecuteStream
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
						return nil, errWait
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
							return nil, errWait
						}
						continue attemptLoop
					}
				}
				if antigravityShouldRetrySoftRateLimit(httpResp.StatusCode, bodyBytes) {
					if attempt+1 < attempts {
						delay := antigravitySoftRateLimitDelay(attempt)
						log.Debugf("antigravity executor: soft rate limit for model %s, retrying in %s (attempt %d/%d)", baseModel, delay, attempt+1, attempts)
						if errWait := antigravityWait(ctx, delay); errWait != nil {
							return nil, errWait
						}
						continue attemptLoop
					}
				}
				if errClear := helps.ClearAntigravityReasoningReplayOnInvalidSignature(ctx, replayScope, httpResp.StatusCode, bodyBytes); errClear != nil {
					return nil, errClear
				}
				err = newAntigravityStatusErr(httpResp.StatusCode, bodyBytes)
				return nil, err
			}

		streamSuccessExecuteStream:
			if usedCreditsDirect {
				markAntigravityCreditsAvailable(auth, time.Now())
			}
			replayAccumulator := helps.NewAntigravityReasoningReplayAccumulator(replayScope, requestPayload)
			helps.ReleaseRequestBodyAfterStreamEstablished(ctx, opts)
			out := make(chan cliproxyexecutor.StreamChunk)
			go e.forwardAntigravityStream(ctx, httpResp, out, &antigravityStreamTurn{
				cleanupBodies: cleanupBodies, originalRef: originalRef, translatedRef: translatedRef,
				multiAgentResponse: multiAgentResponse, replayAccumulator: replayAccumulator, reporter: reporter,
				auth: auth, from: from, to: to, metadata: opts.Metadata, model: req.Model,
			})
			cleanupInStream = true
			return &cliproxyexecutor.StreamResult{Headers: httpResp.Header.Clone(), Chunks: out}, nil
		}

		switch {
		case lastStatus != 0:
			err = newAntigravityStatusErr(lastStatus, lastBody)
		case lastErr != nil:
			err = lastErr
		default:
			err = statusErr{code: http.StatusServiceUnavailable, msg: "antigravity executor: no base url available"}
		}
		return nil, err
	}

	return nil, err
}

// Keep only the release-aware body references for the lifetime of the upstream stream.
type antigravityStreamTurn struct {
	cleanupBodies              func()
	originalRef, translatedRef *cliproxyexecutor.ReleasableBytes
	multiAgentResponse         helps.CodexMultiAgentResponsePolicy
	replayAccumulator          *helps.AntigravityReasoningReplayAccumulator
	reporter                   *helps.UsageReporter
	auth                       *cliproxyauth.Auth
	from, to                   sdktranslator.Format
	metadata                   map[string]any
	model                      string
}

func (e *AntigravityExecutor) forwardAntigravityStream(ctx context.Context, resp *http.Response, out chan cliproxyexecutor.StreamChunk, stream *antigravityStreamTurn) {
	defer close(out)
	defer stream.cleanupBodies()
	replayComplete := false
	defer func() {
		if replayComplete && stream.replayAccumulator != nil {
			stream.replayAccumulator.Flush(ctx)
		}
		if errClose := resp.Body.Close(); errClose != nil {
			log.Errorf("antigravity executor: close response body error: %v", errClose)
		}
	}()
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(nil, streamScannerBuffer)
	send := func(chunk cliproxyexecutor.StreamChunk) bool {
		select {
		case out <- chunk:
			return true
		case <-ctx.Done():
			return false
		}
	}
	var param any
	markerRequested := metadataBool(stream.metadata, cliproxyexecutor.StreamTerminalMarkerMetadataKey)
	protocolFailed := false
	var protocolErr error
	terminalSeen := false
	for scanner.Scan() {
		line := scanner.Bytes()
		helps.AppendAPIResponseChunk(ctx, e.cfg, line)
		if stream.replayAccumulator != nil {
			stream.replayAccumulator.ObserveSSELine(line)
		}
		rawPayload := helps.JSONPayload(line)
		if rawPayload == nil {
			continue
		}
		if helps.IsJSONStreamProtocolError(rawPayload) {
			protocolFailed = true
			if protocolErr == nil {
				protocolErr = helps.JSONStreamProtocolError("antigravity", rawPayload)
			}
		}
		terminal := helps.IsGeminiStreamTerminal(rawPayload)
		detail, usagePresent := helps.ParseAntigravityStreamUsage(rawPayload)
		if usagePresent || detail.ResponseModel != "" || detail.ResponseServiceTier != "" {
			stream.reporter.Observe(detail)
		}

		// Filter usage metadata for all models
		// Only retain usage statistics in the terminal chunk
		line = helps.FilterSSEUsageMetadata(line)

		payload := helps.JSONPayload(line)
		if payload == nil {
			continue
		}

		payload = e.resolveWebSearchGroundingURLs(ctx, stream.auth, stream.from, stream.originalRef.Bytes(), stream.translatedRef.Bytes(), payload)
		chunks := stream.multiAgentResponse.TranslateStream(ctx, stream.to, stream.from, stream.model, stream.originalRef.Bytes(), stream.translatedRef.Bytes(), bytes.Clone(payload), &param)
		for i := range chunks {
			if !send(cliproxyexecutor.StreamChunk{Payload: chunks[i]}) {
				return
			}
		}
		terminalSeen = terminalSeen || terminal
		terminalReady := terminal && !helps.GeminiTerminalAwaitsUsage(rawPayload) || terminalSeen && usagePresent
		if markerRequested && terminalReady && !protocolFailed && scanner.Err() == nil {
			tail := stream.multiAgentResponse.TranslateStream(ctx, stream.to, stream.from, stream.model, stream.originalRef.Bytes(), stream.translatedRef.Bytes(), []byte("[DONE]"), &param)
			for i := range tail {
				if !send(cliproxyexecutor.StreamChunk{Payload: tail[i]}) {
					return
				}
			}
			stream.reporter.EnsurePublished(ctx)
			if !send(cliproxyexecutor.SuccessfulStreamTerminalChunk()) {
				return
			}
			replayComplete = true
			return
		}
	}
	if errScan := scanner.Err(); errScan != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, errScan)
		stream.reporter.PublishFailure(ctx, errScan)
		send(cliproxyexecutor.StreamChunk{Err: errScan})
	} else if terminalSeen && !protocolFailed {
		tail := stream.multiAgentResponse.TranslateStream(ctx, stream.to, stream.from, stream.model, stream.originalRef.Bytes(), stream.translatedRef.Bytes(), []byte("[DONE]"), &param)
		for i := range tail {
			if !send(cliproxyexecutor.StreamChunk{Payload: tail[i]}) {
				return
			}
		}
		stream.reporter.EnsurePublished(ctx)
		if markerRequested {
			if !send(cliproxyexecutor.SuccessfulStreamTerminalChunk()) {
				return
			}
		}
		replayComplete = true
	} else {
		streamErr := protocolErr
		if streamErr == nil {
			streamErr = helps.IncompleteStreamError("antigravity")
		}
		helps.RecordAPIResponseError(ctx, e.cfg, streamErr)
		stream.reporter.PublishFailure(ctx, streamErr)
		send(cliproxyexecutor.StreamChunk{Err: streamErr})
	}
}
