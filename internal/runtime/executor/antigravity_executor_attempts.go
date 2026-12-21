package executor

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/cache"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

// The upstream may require an event stream for a non-streaming caller.
// Only direct JSON and live SSE routes use the reasoning replay cache.
type antigravityResponseMode uint8

const (
	antigravityJSON antigravityResponseMode = iota
	antigravityBufferedSSE
	antigravityStreaming
)

type antigravityRequest struct {
	auth         *cliproxyauth.Auth
	model, token string
	mode         antigravityResponseMode
	req          cliproxyexecutor.Request
	opts         cliproxyexecutor.Options
	translated   *cliproxyexecutor.ReleasableBytes
}

type antigravityAttempt struct {
	response      *http.Response
	payload       []byte
	replay        helps.AntigravityReasoningReplayScope
	directCredits bool
}

func (e *AntigravityExecutor) prepareAntigravityAttempt(ctx context.Context, r *antigravityRequest, useCredits bool) (antigravityAttempt, error) {
	a := antigravityAttempt{payload: r.translated.Bytes()}
	if cliproxyauth.AntigravityCreditsAllowed(ctx) && antigravityShouldUseCreditsDirect(e.cfg, r.auth, r.model, useCredits, time.Now()) {
		if body := injectEnabledCreditTypes(a.payload); len(body) > 0 {
			a.payload, a.directCredits = body, true
		}
	}
	if r.mode != antigravityBufferedSSE && helps.AntigravityUsesReasoningReplayCache(r.model) {
		var err error
		a.payload, a.replay, err = helps.PrepareAntigravityGeminiReasoningReplayPayload(cache.WithConversations(ctx, e.conversations), r.model, r.req, r.opts, a.payload)
		if err != nil {
			return antigravityAttempt{}, err
		}
	}
	return a, nil
}

// openAntigravityResponse owns each rejected body. The caller owns only the
// successful body. Retries must reacquire a live translation reference.
func (e *AntigravityExecutor) openAntigravityResponse(ctx context.Context, r *antigravityRequest) (antigravityAttempt, error) {
	baseURLs := antigravityBaseURLFallbackOrder(r.auth)
	attempts := antigravityRetryAttempts(r.auth, e.cfg)
	if cliproxyexecutor.SingleAttempt(ctx) {
		attempts = 1
		if len(baseURLs) > 1 {
			baseURLs = baseURLs[:1]
		}
	}
	client := newAntigravityHTTPClient(ctx, e.cfg, r.auth, 0)
	useCredits := cliproxyauth.AntigravityCreditsRequested(ctx) && antigravityCreditsRetryEnabled(e.cfg)
rounds:
	for round := 0; round < attempts; round++ {
		for index, baseURL := range baseURLs {
			if !helps.RequestBodyReplayable(ctx, r.opts) {
				reason := "request body released before antigravity retry"
				if index > 0 {
					reason = "request body released before antigravity fallback"
				}
				return antigravityAttempt{}, statusErr{code: http.StatusRequestTimeout, msg: reason}
			}
			a, errPrepare := e.prepareAntigravityAttempt(ctx, r, useCredits)
			if errPrepare != nil {
				return antigravityAttempt{}, errPrepare
			}
			req, errReq := e.buildRequest(ctx, r.auth, r.token, r.model, a.payload, r.mode != antigravityJSON, r.opts.Alt, baseURL)
			if errReq != nil {
				return antigravityAttempt{}, errReq
			}
			if (a.directCredits || useCredits) && !cliproxyauth.AntigravityCreditsAllowed(ctx) {
				if req.Body != nil {
					_ = req.Body.Close()
				}
				return antigravityAttempt{}, statusErr{code: http.StatusConflict, msg: "credits permission changed before dispatch", skipAuthResult: true}
			}
			resp, errDo := helps.DoUpstreamHTTPRequest(client, req)
			hasNext := index+1 < len(baseURLs)
			if errDo != nil {
				helps.RecordAPIResponseError(ctx, e.cfg, errDo)
				if !hasNext || errors.Is(errDo, context.Canceled) || errors.Is(errDo, context.DeadlineExceeded) {
					return antigravityAttempt{}, errDo
				}
				if err := ctx.Err(); err != nil {
					return antigravityAttempt{}, err
				}
				log.Debug("antigravity executor: request failed, trying the next base URL")
				continue
			}
			helps.RecordAPIResponseMetadata(ctx, e.cfg, resp.StatusCode, resp.Header.Clone())
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				a.response = resp
				return a, nil
			}
			body, errRead := e.readAntigravityBody(ctx, resp)
			if errRead != nil {
				// Preserve the legacy read-failure policy. Never replay a
				// successful response whose body was truncated.
				if r.mode == antigravityJSON || errors.Is(errRead, context.Canceled) || errors.Is(errRead, context.DeadlineExceeded) {
					return antigravityAttempt{}, errRead
				}
				if err := ctx.Err(); err != nil {
					return antigravityAttempt{}, err
				}
				if !hasNext {
					return antigravityAttempt{}, errRead
				}
				continue
			}
			moreRounds := round+1 < attempts
			if resp.StatusCode == http.StatusTooManyRequests {
				retry, errQuota := e.handleAntigravityQuota(ctx, r, &a, client, baseURL, body, moreRounds)
				if errQuota != nil {
					return antigravityAttempt{}, errQuota
				}
				if retry {
					continue rounds
				}
				if a.response != nil {
					return a, nil
				}
			}
			if r.mode == antigravityJSON {
				log.Debugf("antigravity executor: upstream error status: %d, body: %s", resp.StatusCode, helps.SummarizeErrorBody(resp.Header.Get("Content-Type"), body))
			}
			if hasNext && (resp.StatusCode == http.StatusTooManyRequests || antigravityShouldRetryNoCapacity(resp.StatusCode, body)) {
				log.Debugf("antigravity executor: status %d, trying the next base URL", resp.StatusCode)
				continue
			}
			if moreRounds {
				if delay, ok := antigravityRoundDelay(resp.StatusCode, body, round); ok {
					log.Debugf("antigravity executor: retrying %s in %s (attempt %d/%d)", r.model, delay, round+1, attempts)
					if err := antigravityWait(ctx, delay); err != nil {
						return antigravityAttempt{}, err
					}
					continue rounds
				}
			}
			if r.mode != antigravityBufferedSSE {
				if err := helps.ClearAntigravityReasoningReplayOnInvalidSignature(ctx, a.replay, resp.StatusCode, body); err != nil {
					return antigravityAttempt{}, err
				}
			}
			return antigravityAttempt{}, newAntigravityStatusErr(resp.StatusCode, body)
		}
		break
	}
	return antigravityAttempt{}, statusErr{code: http.StatusServiceUnavailable, msg: "antigravity executor: no base url available"}
}

func antigravityRoundDelay(status int, body []byte, round int) (time.Duration, bool) {
	switch {
	case antigravityShouldRetryTransientResourceExhausted429(status, body):
		return antigravityTransient429RetryDelay(round), true
	case antigravityShouldRetryNoCapacity(status, body):
		return antigravityNoCapacityRetryDelay(round), true
	case antigravityShouldRetrySoftRateLimit(status, body):
		return antigravitySoftRateLimitDelay(round), true
	default:
		return 0, false
	}
}

// A quota decision can request a fresh round or supply a successful credits
// response. Otherwise the caller retains the original rejection.
func (e *AntigravityExecutor) handleAntigravityQuota(ctx context.Context, r *antigravityRequest, a *antigravityAttempt, client *http.Client, baseURL string, body []byte, moreRounds bool) (bool, error) {
	decision := decideAntigravity429(body)
	switch decision.kind {
	case antigravity429DecisionInstantRetrySameAuth:
		if moreRounds {
			if decision.retryAfter != nil && *decision.retryAfter > 0 {
				wait := antigravityInstantRetryDelay(*decision.retryAfter)
				if err := antigravityWait(ctx, wait); err != nil {
					return false, err
				}
			}
			return true, nil
		}
	case antigravity429DecisionShortCooldownSwitchAuth:
		if decision.retryAfter != nil && *decision.retryAfter > 0 {
			markAntigravityShortCooldown(r.auth, r.model, time.Now(), *decision.retryAfter)
		}
	case antigravity429DecisionFullQuotaExhausted:
		if a.directCredits {
			clearAntigravityPreferCredits(r.auth, r.model)
			recordAntigravityCreditsFailure(r.auth, time.Now())
		} else if !cliproxyexecutor.SingleAttempt(ctx) && helps.RequestBodyReplayable(ctx, r.opts) {
			a.response, _ = e.attemptCreditsFallback(ctx, r.auth, client, r.token, r.model, a.payload, r.mode != antigravityJSON, r.opts.Alt, baseURL, body)
			if a.response != nil {
				helps.RecordAPIResponseMetadata(ctx, e.cfg, a.response.StatusCode, a.response.Header.Clone())
			}
		}
	}
	return false, nil
}

func (e *AntigravityExecutor) readAntigravityBody(ctx context.Context, resp *http.Response) ([]byte, error) {
	body, err := io.ReadAll(resp.Body)
	if errClose := resp.Body.Close(); errClose != nil {
		log.Errorf("antigravity executor: close response body error: %v", errClose)
	}
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return nil, err
	}
	helps.AppendAPIResponseChunk(ctx, e.cfg, body)
	return body, nil
}
