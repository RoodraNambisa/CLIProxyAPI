package live

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// HandleLiveSession exchanges one WebRTC offer with the public Live API.
// A direct session belongs to the peers after signaling. A relay owns its
// credential until the media peers close, the credential retires or shutdown.
func (h *Handler) HandleLiveSession(c *gin.Context) {
	if h == nil {
		c.AbortWithStatus(http.StatusNotFound)
		return
	}
	h.updateMu.Lock()
	runtime := h.runtime.Load()
	admission, err := h.sessionGate.begin(c.Request.Context())
	h.updateMu.Unlock()
	if err != nil {
		if errors.Is(err, errLiveDisabled) {
			c.AbortWithStatus(http.StatusNotFound)
		} else {
			liveSessionError(c, c.Request.Context(), 499, "live_cancelled", "Live session request was cancelled")
		}
		return
	}
	defer admission.close()
	owner, authenticated := requestCallOwner(c)
	if _, temporary := c.Get(clientSecretContextKey); temporary || !authenticated {
		writeRealtimeError(c, http.StatusUnauthorized, "Live sessions require an authenticated API caller", "authentication_error", "live_auth_required")
		return
	}
	ctx, cancel := runtime.base.GetContextWithCancel(h, c, admission.ctx)
	defer cancel()
	fail := func(status int, code, message string) { liveSessionError(c, ctx, status, code, message) }
	if kind, _, errType := mime.ParseMediaType(c.GetHeader("Content-Type")); errType != nil || kind != "application/json" {
		fail(http.StatusUnsupportedMediaType, "invalid_live_request", "Live sessions require application/json")
		return
	}
	if c.Request.ContentLength > MaxLiveEnvelope {
		fail(http.StatusRequestEntityTooLarge, "invalid_live_request", errLiveTooLarge.Error())
		return
	}
	body, err := readLiveEnvelope(c.Request.Body)
	var payload liveSessionPayload
	if err == nil {
		payload, err = parseLiveSession(body)
	}
	if err != nil {
		status, message := http.StatusBadRequest, "Invalid Live session JSON"
		if errors.Is(err, errLiveTooLarge) {
			status, message = http.StatusRequestEntityTooLarge, errLiveTooLarge.Error()
		} else if body != nil {
			message = err.Error()
		}
		fail(status, "invalid_live_request", message)
		return
	}
	clientOffer, valid := parseLiveSDP(payload.offer, nil)
	if !valid {
		fail(http.StatusBadRequest, "invalid_live_offer", "Expected a WebRTC offer with Opus audio and optional sending H.264 video")
		return
	}
	if runtime.mediaError != nil {
		fail(http.StatusServiceUnavailable, "live_media_unavailable", "Live media configuration is unavailable")
		return
	}
	lease := h.acquireLiveSession(c, ctx, payload.delegation, body)
	if lease == nil {
		return
	}
	var media *pionMediaSession
	var registered *liveCall
	delivered := false
	defer func() {
		if registered == nil {
			_ = media.Close()
			lease.Close()
		} else if !delivered {
			h.liveSessions.remove(registered)
		}
	}()
	selected := lease.CloneAuth()
	target, ok := liveSessionURL(selected.Attributes["base_url"])
	if !ok {
		fail(http.StatusServiceUnavailable, "live_provider_unavailable", "Invalid Live provider base URL")
		return
	}
	setup := lease.Context()
	offer := clientOffer
	var reservation *callReservation
	if runtime.media != nil {
		reservation = h.liveSessions.reserve()
		if reservation == nil {
			fail(http.StatusServiceUnavailable, "live_media_capacity", "Live media relay is at capacity")
			return
		}
		defer reservation.release()
		proxyURL := selected.EffectiveProxyURL()
		if proxyURL == "" {
			proxyURL = runtime.mediaProxyURL
		}
		media, payload.offer, err = runtime.media.NewLiveSession(ctx, lease.Context(), payload.offer, proxyURL, runtime.maxVideoKbps)
		if err != nil {
			switch {
			case errors.Is(err, errMediaInvalidOffer):
				fail(http.StatusBadRequest, "invalid_live_offer", "Unsupported Live media offer")
			case errors.Is(err, errMediaCapacity):
				fail(http.StatusServiceUnavailable, "live_media_capacity", "Live media relay is at capacity")
			default:
				fail(http.StatusServiceUnavailable, "live_media_unavailable", "Live media setup failed")
			}
			return
		}
		setup = media.ctx
		offer, valid = parseLiveSDP(payload.offer, nil)
		if !valid {
			fail(http.StatusServiceUnavailable, "live_media_unavailable", "Invalid Live relay offer")
			return
		}
	}
	payload.session["model"], _ = json.Marshal(lease.Model())
	outbound, err := marshalLiveSession(payload.session, payload.offer)
	if err != nil {
		fail(http.StatusRequestEntityTooLarge, "invalid_live_request", errLiveTooLarge.Error())
		return
	}
	answerBody, status := h.sendLiveOffer(ctx, setup, runtime.mediaProxyURL, target, lease, selected, outbound)
	if status != http.StatusCreated {
		fail(status, "live_upstream_error", "Live session creation failed")
		return
	}
	id, answer, ok := liveSessionAnswer(answerBody)
	if _, valid := parseLiveSDP(answer, offer); !ok || !valid {
		fail(http.StatusBadGateway, "invalid_live_answer", "Expected a Live session ID and a compatible WebRTC answer accepting the offered media")
		return
	}
	meter := h.newSessionUsage(ctx, selected, lease.Model(), usage.TransportHTTP, true)
	meter.rtc = webRTCUsage{mode: runtime.mode, relay: media != nil}
	// A project session is billable at creation. Auto selects the relay up
	// front rather than replaying a paid offer if attachment is unavailable.
	if runtime.mode == config.LiveMediaAuto {
		meter.rtc.fallback = "single_offer"
	}
	meter.delegation = payload.delegation
	meter.video = usesLiveVideo([]byte(answer))
	if media != nil {
		meter.dataChannel = media.upToDown != nil
		media.usage.Store(meter)
		answer, err = media.AcceptUpstreamAnswer(ctx, answer)
		if _, compatible := parseLiveSDP(answer, clientOffer); err != nil || !compatible {
			fail(http.StatusBadGateway, "invalid_live_answer", "Upstream did not accept the Live relay offer")
			return
		}
	}
	response, err := marshalLiveSession(map[string]string{"id": id}, answer)
	if err != nil {
		fail(http.StatusBadGateway, "invalid_live_answer", "Invalid Live answer size")
		return
	}
	registered, err = h.commitLiveSession(admission, lease, media, reservation, owner, id)
	if err != nil {
		fail(http.StatusServiceUnavailable, "live_setup_failed", "Live session could not be registered")
		return
	}
	if ctx.Err() != nil || setup.Err() != nil {
		fail(http.StatusServiceUnavailable, "live_setup_failed", "Live session closed before delivery")
		return
	}
	c.Header("Cache-Control", "no-store")
	c.Header("Content-Type", "application/json")
	c.Status(http.StatusCreated)
	n, err := c.Writer.Write(response)
	delivered = err == nil && n == len(response) && ctx.Err() == nil
	if delivered && media == nil {
		// Direct project peers have no proxy-owned control channel.
		meter.finish()
	}
}

func (h *Handler) acquireLiveSession(c *gin.Context, ctx context.Context, delegation string, body []byte) *auth.CodexLiveLease {
	var providers []string
	denied := false
	for _, provider := range h.manager.ModelDirectory().GetRoutingModelProviders(auth.OpenAILiveModel) {
		if !handlers.ExecutionProviderAllowedForGin(c, provider) {
			denied = true
			continue
		}
		providers = append(providers, provider)
	}
	if len(providers) == 0 && denied {
		writeRealtimeError(c, http.StatusForbidden, "API key is not allowed to use this provider", "permission_error", "provider_not_allowed")
		return nil
	}
	lifetime := h.root
	if metadata, ok := usage.RequestMetadataFromContext(ctx); ok {
		lifetime = usage.WithRequestMetadata(lifetime, metadata)
	}
	lease, err := h.manager.AcquireOpenAILiveSession(ctx, lifetime, providers, delegation, body)
	if err != nil {
		var cooldown interface {
			LiveCooldownStatusCode() int
			Headers() http.Header
		}
		if errors.As(err, &cooldown) {
			if retry := cooldown.Headers().Get("Retry-After"); retry != "" && ctx.Err() == nil {
				c.Header("Retry-After", retry)
			}
			liveSessionError(c, ctx, cooldown.LiveCooldownStatusCode(), "model_cooldown", "All eligible Live credentials are cooling down")
			return nil
		}
		status := realtimeErrorStatus(err, http.StatusServiceUnavailable)
		if status == http.StatusTooManyRequests {
			liveSessionError(c, ctx, status, "live_rate_limited", "Live session request limit reached")
		} else {
			liveSessionError(c, ctx, status, "live_auth_unavailable", "No eligible project API key. Configure gpt-live-1.2 on an OpenAI-compatible or Codex API channel.")
		}
		return nil
	}
	return lease
}

// Use a separate store so legacy sideband and hangup cannot reach public
// sessions. Only a successful commit transfers cleanup to the store.
func (h *Handler) commitLiveSession(admission *liveAdmission, lease *auth.CodexLiveLease, media *pionMediaSession, reservation *callReservation, owner callOwner, id string) (*liveCall, error) {
	if media == nil {
		return nil, admission.commitWith(func() error { return context.Cause(lease.Context()) })
	}
	call := &liveCall{id: liveSessionKey(id), owner: owner, lease: lease, usage: media.usage.Load(), onClose: func() { _ = media.Close() }}
	err := admission.commitWith(func() error {
		return media.Commit(func() error { return reservation.publish(call) })
	})
	if err != nil {
		return nil, err
	}
	media.SetCloseHandler(func(error) { h.liveSessions.remove(call) })
	return call, nil
}

// Store only a fixed-size key for the opaque session ID.
func liveSessionKey(id string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(id)))
}

func liveSessionURL(base string) (string, bool) {
	u, err := url.Parse(strings.TrimSpace(base))
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" || u.ForceQuery || (u.Scheme != "https" && u.Scheme != "http") {
		return "", false
	}
	if strings.EqualFold(u.Hostname(), "api.openai.com") {
		if u.Scheme != "https" {
			return "", false
		}
		if strings.Trim(u.Path, "/") == "" {
			u.Path = "/v1"
		}
	}
	return strings.TrimRight(u.String(), "/") + "/live/sessions", true
}

// Prepare with the selected executor, then use its normal proxy transport
// with redirects disabled. Never send caller headers or capture signaling.
func (h *Handler) sendLiveOffer(ctx, setup context.Context, proxyURL, target string, lease *auth.CodexLiveLease, selected *auth.Auth, body []byte) ([]byte, int) {
	requestCtx, cancel := context.WithCancel(setup)
	stop := context.AfterFunc(ctx, cancel)
	defer func() { stop(); cancel() }()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil || lease.PrepareHttpRequest(req) != nil {
		return nil, http.StatusServiceUnavailable
	}
	// Creating a session can incur charges. Never replay the offer.
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	cfg := &config.Config{SDKConfig: config.SDKConfig{ProxyURL: proxyURL}}
	client := helps.NewProxyAwareHTTPClient(lease.Context(), cfg, selected, 0)
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if ctx.Err() != nil || requestCtx.Err() != nil || lease.CommitUpstream() != nil {
		return nil, http.StatusServiceUnavailable
	}
	resp, err := client.Do(req)
	if err != nil {
		if requestCtx.Err() == nil {
			_ = h.manager.ReportProxyFailure(requestCtx, selected, err)
		}
		return nil, http.StatusBadGateway
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 400 && resp.StatusCode <= 599 {
		return nil, resp.StatusCode
	}
	if resp.StatusCode != http.StatusCreated {
		return nil, http.StatusBadGateway
	}
	data, err := readLiveEnvelope(resp.Body)
	if err != nil || requestCtx.Err() != nil {
		return nil, http.StatusBadGateway
	}
	return data, http.StatusCreated
}

func liveSessionError(c *gin.Context, ctx context.Context, status int, code, message string) {
	switch {
	case errors.Is(context.Cause(ctx), errLiveDisabled):
		c.AbortWithStatus(http.StatusNotFound)
		return
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		status, code, message = http.StatusRequestTimeout, "live_cancelled", "Live session request was cancelled"
	case ctx.Err() != nil:
		status, code, message = 499, "live_cancelled", "Live session request was cancelled"
	}
	kind := "api_error"
	if status == http.StatusBadRequest || status == http.StatusUnsupportedMediaType || status == http.StatusRequestEntityTooLarge {
		kind = "invalid_request_error"
	}
	writeRealtimeError(c, status, message, kind, code)
}
