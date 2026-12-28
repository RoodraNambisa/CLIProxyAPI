package live

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	log "github.com/sirupsen/logrus"
)

// Codex negotiates these wire versions separately from the model name.
const (
	realtimeAlphaV1 = "quicksilver=v1"
	realtimeAlphaV2 = "quicksilver=v2"
)

func defaultCallModel(alpha string) string {
	if alpha == realtimeAlphaV1 {
		return registry.CodexRealtime15ModelID
	}
	return registry.CodexLiveV3ModelID
}

func callProtocol(model string) string {
	// The OAuth calls endpoint requires v2 even for Realtime 1.5.
	// A caller-supplied protocol takes precedence in HandleCall.
	if registry.IsCodexRealtimeModel(model) {
		return realtimeAlphaV2
	}
	return ""
}

// HandleCall creates a native OAuth WebRTC call. Admission is committed only
// when its selected credential instance and owner are registered locally.
func (h *Handler) HandleCall(c *gin.Context) {
	r := h.begin(c)
	if r == nil {
		return
	}
	defer r.finish()
	offer, ok := r.parseRealtimeOffer(c)
	if !ok {
		return
	}
	// Copy only immutable accounting metadata. Never detach the entire request
	// with WithoutCancel, which would retain Gin and the request body for an hour.
	lifetime := h.root
	if metadata, ok := usage.RequestMetadataFromContext(r.ctx); ok {
		lifetime = usage.WithRequestMetadata(lifetime, metadata)
	}
	lease, errAcquire := h.manager.AcquireCodexRealtime(r.ctx, lifetime, offer.payload.model, c.Request.Header.Clone())
	if errAcquire != nil {
		r.failAcquire(c, errAcquire)
		return
	}
	setup := nativeCallSetup{handler: h, lease: lease}
	defer setup.release()
	if r.mode == config.LiveMediaAuto {
		setup.reservation = h.calls.reserve()
		if setup.reservation == nil {
			r.fail(c, nil, nil, http.StatusServiceUnavailable, "Realtime call registry is at capacity", "server_error", "realtime_media_capacity", nil, nil)
			return
		}
	}
	selected := lease.CloneAuth()
	setup.relay = r.mode == config.LiveMediaRelay
	if r.mode == config.LiveMediaAuto && c.GetHeader("OpenAI-Alpha") != "" && c.GetHeader("OpenAI-Alpha") != realtimeAlphaV2 {
		setup.relay = true
		setup.fallback = "protocol"
	}
	payload, ok := setup.prepareOffer(c, r, offer.payload, selected)
	if !ok {
		return
	}
	headers := realtimeCallHeaders(c.Request.Header, selected)
	// Resolve the protocol after the grant, prefix and model alias have been applied.
	if alpha := callProtocol(payload.model); alpha != "" && headers.Get("OpenAI-Alpha") == "" {
		headers.Set("OpenAI-Alpha", alpha)
	}
	headers.Set("Content-Type", payload.contentType)
	response, answer := setup.exchange(c, r, payload, headers)
	if response == nil {
		return
	}
	if r.mode == config.LiveMediaAuto && !setup.relay {
		if !setup.chooseControl(c, r, headers) {
			return
		}
		if setup.relay {
			relayPayload, ok := setup.relayOffer(c, r, payload, selected)
			if !ok {
				return
			}
			response, answer = setup.exchange(c, r, relayPayload, headers.Clone())
			if response == nil {
				return
			}
		}
	}
	meter := h.newSessionUsage(r.ctx, selected, payload.model, usage.TransportHTTP, false)
	meter.target(h.callURL)
	meter.rtc = webRTCUsage{mode: r.mode, relay: setup.media != nil, automatic: setup.control != nil, fallback: setup.fallback}
	meter.video = usesLiveVideo(answer)
	if media := setup.media; media != nil {
		meter.dataChannel = media.upToDown != nil
		media.usage.Store(meter)
		sdp, errMedia := media.AcceptUpstreamAnswer(r.ctx, string(answer))
		if errMedia != nil {
			r.fail(c, errMedia, lease, http.StatusBadGateway, "Realtime upstream media answer is unavailable", "api_error", "invalid_realtime_response", nil, nil)
			return
		}
		answer = []byte(sdp)
	}
	call := &liveCall{control: setup.control, id: setup.allocatedID, owner: offer.owner, lease: lease, secretPrincipal: offer.secretPrincipal, usage: meter}
	if !setup.publish(c, r, call, headers) {
		return
	}
	if !writeRealtimeAnswer(c, r, call.id, response, answer, setup.media != nil) {
		if h.calls.detach(call, true) {
			setup.retained = false
		}
		return
	}
	if call.control != nil {
		call.control.start(h.calls, call)
	}
}

type realtimeOffer struct {
	payload         callPayload
	owner           callOwner
	secretPrincipal string
}

func (r *liveRequest) parseRealtimeOffer(c *gin.Context) (realtimeOffer, bool) {
	if r.mediaError != nil {
		r.fail(c, r.mediaError, nil, http.StatusServiceUnavailable, "Realtime media configuration is unavailable", "server_error", "realtime_media_unavailable", nil, nil)
		return realtimeOffer{}, false
	}
	body, errRead := readCallBody(c.Request.Body)
	if errRead != nil {
		status := http.StatusBadRequest
		if errors.Is(errRead, errCallBodyTooLarge) {
			status = http.StatusRequestEntityTooLarge
		}
		r.fail(c, errRead, nil, status, "Failed to read realtime call request; maximum size is 16 MiB", "invalid_request_error", "invalid_realtime_request", nil, nil)
		return realtimeOffer{}, false
	}
	payload, errPayload := prepareCallPayload(body, c.GetHeader("Content-Type"))
	if errPayload != nil {
		status := http.StatusBadRequest
		if errors.Is(errPayload, errCallBodyTooLarge) {
			status = http.StatusRequestEntityTooLarge
		}
		r.fail(c, errPayload, nil, status, errPayload.Error(), "invalid_request_error", "invalid_realtime_request", nil, nil)
		return realtimeOffer{}, false
	}
	owner, _ := requestCallOwner(c)
	secretPrincipal := ""
	if grant, temporary := clientSecretAuthorization(c); temporary {
		payload, errPayload = payload.withClientSecret(grant)
		if errPayload != nil {
			status := http.StatusBadRequest
			if errors.Is(errPayload, errCallBodyTooLarge) {
				status = http.StatusRequestEntityTooLarge
			}
			r.fail(c, errPayload, nil, status, "Failed to apply realtime credential session", "invalid_request_error", "invalid_realtime_request", nil, nil)
			return realtimeOffer{}, false
		}
		secretPrincipal = grant.principal
	}
	if payload.model == "" {
		payload.model = defaultCallModel(c.GetHeader("OpenAI-Alpha"))
	}
	return realtimeOffer{payload: payload, owner: owner, secretPrincipal: secretPrincipal}, true
}

// Local to HandleCall. No session or async cleanup closure may keep the
// handler's request, offer, or response buffer alive.
type nativeCallSetup struct {
	handler     *Handler
	lease       *auth.CodexLiveLease
	media       *pionMediaSession
	allocatedID string
	retained    bool
	relay       bool
	reservation *callReservation
	control     *autoControl
	fallback    string
}

func (s *nativeCallSetup) release() {
	if s.retained {
		return
	}
	s.control.stop()
	if s.reservation != nil {
		s.reservation.release()
	}
	_ = s.media.Close()
	if s.allocatedID != "" {
		s.handler.rollbackCall(s.lease, s.allocatedID)
	} else {
		s.lease.Close()
	}
}

func (s *nativeCallSetup) prepareOffer(c *gin.Context, r *liveRequest, payload callPayload, selected *auth.Auth) (callPayload, bool) {
	lease := s.lease
	payload, errPayload := payload.withModel(lease.Model())
	if errPayload != nil {
		status := http.StatusBadRequest
		if errors.Is(errPayload, errCallBodyTooLarge) {
			status = http.StatusRequestEntityTooLarge
		}
		r.fail(c, errPayload, nil, status, "Failed to encode realtime call request", "invalid_request_error", "invalid_realtime_request", nil, nil)
		return callPayload{}, false
	}
	if !s.relay {
		return payload, true
	}
	return s.relayOffer(c, r, payload, selected)
}

func (s *nativeCallSetup) relayOffer(c *gin.Context, r *liveRequest, payload callPayload, selected *auth.Auth) (callPayload, bool) {
	lease := s.lease
	clientOffer, err := payload.mediaOffer()
	if err != nil {
		r.fail(c, err, nil, http.StatusBadRequest, err.Error(), "invalid_request_error", "invalid_realtime_request", nil, nil)
		return callPayload{}, false
	}
	proxyURL := selected.EffectiveProxyURL()
	if proxyURL == "" {
		proxyURL = r.mediaProxyURL
	}
	var offer string
	var errMedia error
	// Keep legacy voice-only negotiation unchanged. Offers with a video
	// section use the same bounded H.264 relay as public Live sessions.
	if strings.Contains(clientOffer, "\nm=video ") {
		s.media, offer, errMedia = r.media.NewLiveSession(r.ctx, lease.Context(), clientOffer, proxyURL, r.maxVideoKbps)
	} else {
		s.media, offer, errMedia = r.media.NewSession(r.ctx, lease.Context(), clientOffer, proxyURL)
	}
	if errMedia != nil {
		status, kind, code := http.StatusServiceUnavailable, "server_error", "realtime_media_unavailable"
		if errors.Is(errMedia, errMediaInvalidOffer) {
			status, kind, code = http.StatusBadRequest, "invalid_request_error", "invalid_realtime_request"
		}
		if errors.Is(errMedia, errMediaCapacity) {
			code = "realtime_media_capacity"
		}
		r.fail(c, errMedia, nil, status, "Realtime media setup failed", kind, code, nil, nil)
		return callPayload{}, false
	}
	payload, errPayload := payload.withMediaOffer(offer)
	if errPayload != nil {
		status := http.StatusInternalServerError
		if errors.Is(errPayload, errCallBodyTooLarge) {
			status = http.StatusRequestEntityTooLarge
		}
		r.fail(c, errPayload, nil, status, "Failed to encode realtime media offer", "server_error", "realtime_media_unavailable", nil, nil)
		return callPayload{}, false
	}
	return payload, true
}

func (s *nativeCallSetup) exchange(c *gin.Context, r *liveRequest, payload callPayload, headers http.Header) (*http.Response, []byte) {
	lease := s.lease
	request, errRequest := http.NewRequestWithContext(r.ctx, http.MethodPost, s.handler.callURL, bytes.NewReader(payload.body))
	if errRequest != nil {
		r.fail(c, errRequest, nil, http.StatusInternalServerError, "Realtime call target is unavailable", "server_error", "realtime_setup_unavailable", nil, nil)
		return nil, nil
	}
	request.Header = headers
	if errActive := r.active(); errActive != nil {
		r.fail(c, errActive, nil, http.StatusServiceUnavailable, "Realtime setup is unavailable", "server_error", "realtime_setup_unavailable", nil, nil)
		return nil, nil
	}
	if errCommit := lease.CommitUpstream(); errCommit != nil {
		r.fail(c, errCommit, lease, http.StatusServiceUnavailable, "Realtime credential is unavailable", "server_error", "codex_auth_unavailable", nil, nil)
		return nil, nil
	}
	started := time.Now()
	response, errRequest := lease.HttpRequest(request)
	if response != nil && response.StatusCode >= 400 {
		s.handler.rejectedSession(r.ctx, lease, s.handler.callURL, false, response.StatusCode, started)
	}
	if response != nil && response.StatusCode >= 200 && response.StatusCode < 300 {
		// Do not retain the upstream Location header for the entire session.
		s.allocatedID = strings.Clone(callIDFromLocation(response.Header.Get("Location")))
		if s.allocatedID != "" && s.reservation != nil && !s.reservation.holdID(s.allocatedID) {
			s.allocatedID = ""
			closeRealtimeResponse(response)
			r.fail(c, errCallIDConflict, nil, http.StatusServiceUnavailable, "Realtime call could not be reserved", "server_error", "realtime_setup_unavailable", nil, nil)
			return nil, nil
		}
	}
	if errRequest != nil || response == nil || response.Body == nil {
		closeRealtimeResponse(response)
		r.fail(c, errRequest, lease, realtimeErrorStatus(errRequest, http.StatusBadGateway), "Realtime call upstream is unavailable", "api_error", "realtime_upstream_unavailable", nil, nil)
		return nil, nil
	}
	responseBody, errResponse := readCallBody(response.Body)
	closeRealtimeResponse(response)
	if errResponse != nil {
		r.fail(c, errResponse, lease, http.StatusBadGateway, "Failed to read realtime call response", "api_error", "realtime_upstream_unavailable", nil, nil)
		return nil, nil
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		r.fail(c, nil, lease, response.StatusCode, "Realtime call was rejected by the upstream", "api_error", "realtime_upstream_unavailable", responseBody, response.Header)
		return nil, nil
	}
	if s.allocatedID == "" || len(bytes.TrimSpace(responseBody)) == 0 {
		r.fail(c, nil, lease, http.StatusBadGateway, "Realtime response is missing an answer or valid call ID", "api_error", "invalid_realtime_response", nil, nil)
		return nil, nil
	}
	return response, responseBody
}

func (s *nativeCallSetup) publish(c *gin.Context, r *liveRequest, call *liveCall, headers http.Header) bool {
	h, media := s.handler, s.media
	// Retain only known protocol constants for the sideband, never arbitrary headers.
	switch headers.Get("OpenAI-Alpha") {
	case realtimeAlphaV1:
		call.alpha = realtimeAlphaV1
	case realtimeAlphaV2:
		call.alpha = realtimeAlphaV2
	}
	register := func() error {
		if s.reservation != nil {
			return s.reservation.publish(call)
		}
		return h.calls.put(call)
	}
	publish := register
	if media != nil {
		call.mediaDone = media.ctx.Done()
		call.onClose = func() { _ = media.Close() }
		publish = func() error { return media.Commit(register) }
	}
	if errCommit := r.commitWith(publish); errCommit != nil {
		if errors.Is(errCommit, errCallIDConflict) {
			// An upstream duplicate must not hang up a previously established call.
			s.allocatedID = ""
		}
		r.fail(c, errCommit, nil, http.StatusServiceUnavailable, "Realtime call could not be registered", "server_error", "realtime_setup_unavailable", nil, nil)
		return false
	}
	s.retained = true
	if media != nil {
		// Installing after publication also delivers a failure that won the race
		// immediately after Commit. Cleanup owns only this exact stored call.
		media.SetCloseHandler(func(error) {
			if call.usage.upstreamClosed() {
				h.calls.finishClosed(call)
				return
			}
			if h.calls.detach(call, true) {
				h.rollbackCall(call.lease, call.id)
			}
		})
	}
	return true
}

func writeRealtimeAnswer(c *gin.Context, r *liveRequest, id string, response *http.Response, responseBody []byte, relayed bool) bool {
	if handlers.PassthroughHeadersEnabled(r.base.Cfg) {
		headers := handlers.FilterUpstreamHeaders(response.Header)
		headers.Del("Location")
		handlers.WriteUpstreamHeaders(c.Writer.Header(), headers)
	}
	location := "/v1/realtime/calls/" + id
	if c.Request.URL.Path == "/v1/live" {
		location = "/v1/live/" + id
	}
	c.Header("Location", location)
	contentType := response.Header.Get("Content-Type")
	if contentType == "" || relayed {
		contentType = "application/sdp"
	}
	c.Header("Content-Type", contentType)
	c.Status(response.StatusCode)
	n, errWrite := c.Writer.Write(responseBody)
	return errWrite == nil && n == len(responseBody)
}

func realtimeCallHeaders(source http.Header, selected *auth.Auth) http.Header {
	headers := realtimeProtocolHeaders(source)
	if alpha := source.Get("OpenAI-Alpha"); alpha != "" {
		headers.Set("OpenAI-Alpha", alpha)
	}
	if account, ok := selected.Metadata["account_id"].(string); ok && strings.TrimSpace(account) != "" {
		headers.Set("Chatgpt-Account-Id", strings.TrimSpace(account))
	}
	return headers
}

// rollbackCall owns the lease until cleanup finishes. It keeps no Gin context,
// obeys process/credential cancellation, and never holds a configuration lock.
func (h *Handler) rollbackCall(lease *auth.CodexLiveLease, id string) {
	if !h.calls.beginRollback(id) {
		lease.Close()
		return
	}
	go func() {
		defer lease.Close()
		defer h.calls.finishRollback(id)
		status, _, _, errHangup := h.hangupCall(h.root, lease, id, nil, nil)
		if errHangup != nil || status < 200 || status >= 300 {
			log.WithField("status", status).Debug("codex realtime: allocated call rollback did not complete")
		}
	}()
}

func (h *Handler) hangupCall(ctx context.Context, lease *auth.CodexLiveLease, id string, body []byte, headers http.Header) (int, []byte, http.Header, error) {
	base := strings.TrimRight(h.websocketBaseURL, "/")
	base = strings.Replace(base, "wss://", "https://", 1)
	base = strings.Replace(base, "ws://", "http://", 1)
	request, errRequest := http.NewRequestWithContext(ctx, http.MethodPost, base+"/realtime/calls/"+id+"/hangup", bytes.NewReader(body))
	if errRequest != nil {
		return 0, nil, nil, errRequest
	}
	request.Header = realtimeCallHeaders(headers, lease.CloneAuth())
	if kind := headers.Get("Content-Type"); kind != "" {
		request.Header.Set("Content-Type", kind)
	}
	response, errRequest := lease.HttpRequest(request)
	if errRequest != nil {
		closeRealtimeResponse(response)
		return 0, nil, nil, errRequest
	}
	if response == nil || response.Body == nil {
		return 0, nil, nil, errors.New("realtime hangup returned no response")
	}
	defer closeRealtimeResponse(response)
	payload, errRead := readCallBody(response.Body)
	return response.StatusCode, payload, response.Header, errRead
}
