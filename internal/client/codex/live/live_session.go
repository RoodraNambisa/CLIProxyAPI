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
	"time"

	"github.com/gin-gonic/gin"
	"github.com/pion/sdp/v3"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// HandleLiveSession exchanges one WebRTC offer with the public Live API.
// One offer may be billable. Bind its exact lease before opening a control
// connection, and never create a replacement offer after a failed attach.
func (h *Handler) HandleLiveSession(c *gin.Context) {
	h.projectLiveWebRTC(c, false)
}
func (h *Handler) projectLiveWebRTC(c *gin.Context, fork bool) {
	runtime, admission, owner, src := h.beginLiveStart(c, fork)
	if admission == nil {
		return
	}
	defer admission.close()
	ctx, cancel := runtime.base.GetContextWithCancel(h, c, admission.ctx)
	defer cancel()
	fail := func(status int, code, message string) { liveSessionError(c, ctx, status, code, message) }
	if fork && c.Request.URL.RawQuery != "" {
		fail(400, "invalid_live_request", "Use a Live endpoint without query parameters")
		return
	}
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
		payload, err = src.parseOffer(body, runtime.features)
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
	if err := payload.policy.permissions(payload.session); err != nil {
		fail(400, "invalid_live_permissions", err.Error())
		return
	}
	if runtime.mode == config.LiveMediaDirect && !h.directProjects.available() {
		fail(503, "live_media_capacity", "Direct Live registry is at capacity")
		return
	}
	if payload.policy.stored && !h.archive.available() {
		fail(503, "live_archive_full", "Stored session registry is at capacity")
		return
	}
	if !validLiveTrackModel(clientOffer, payload.model) {
		fail(http.StatusBadRequest, "live_video_unsupported", "Live 1.1 accepts audio only")
		return
	}
	if runtime.mediaError != nil {
		fail(http.StatusServiceUnavailable, "live_media_unavailable", "Live media configuration is unavailable")
		return
	}
	lease, failure := h.acquireProjectMedia(c, ctx, src.request(payload.model, payload.delegation, body))
	if failure != nil {
		if failure.retry != "" && ctx.Err() == nil {
			c.Header("Retry-After", failure.retry)
		}
		fail(failure.status, failure.code, failure.message)
		return
	}
	setup := &projectRTCSetup{src: src, runtime: runtime, admission: admission, owner: owner, lease: lease}
	h.exchangeLive(c, ctx, setup, payload, clientOffer)
}

type projectRTCSetup struct {
	src       projectSource
	runtime   *handlerRuntime
	admission *liveAdmission
	owner     callOwner
	lease     *auth.CodexLiveLease
}

// exchangeLive owns the single paid offer until successful delivery hands its
// resources to either the media registry or a detached, expiring reference.
func (h *Handler) exchangeLive(c *gin.Context, ctx context.Context, session *projectRTCSetup, payload liveSessionPayload, clientOffer *sdp.SessionDescription) {
	runtime, admission, owner, lease := session.runtime, session.admission, session.owner, session.lease
	fail := func(status int, code, message string) { liveSessionError(c, ctx, status, code, message) }
	var err error
	var valid bool
	var media *pionMediaSession
	var registered *liveCall
	var detached, stored *projectReference
	delivered := false
	defer func() {
		if !delivered && stored != nil {
			h.archive.remove(stored)
		}
		if !delivered && detached != nil {
			h.directProjects.remove(detached)
		}
		if registered == nil {
			_ = media.Close()
			lease.Close()
		} else if !delivered {
			h.liveSessions.remove(registered)
		}
	}()
	selected := lease.CloneAuth()
	target, ok := projectURL(selected.Attributes["base_url"], session.src.path())
	if !ok {
		fail(http.StatusServiceUnavailable, "live_provider_unavailable", "Invalid Live provider base URL")
		return
	}
	setup := lease.Context()
	offer := clientOffer
	automatic := runtime.mode == config.LiveMediaAuto && h.projectControl.supports(selected)
	var reservation *callReservation
	if runtime.mode != config.LiveMediaDirect {
		reservation = h.liveSessions.reserve()
		if reservation == nil {
			fail(http.StatusServiceUnavailable, "live_media_capacity", "Live session registry is at capacity")
			return
		}
		defer reservation.release()
	}
	if runtime.media != nil && !automatic {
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
	if session.src.ref == nil {
		payload.session["model"], _ = json.Marshal(lease.Model())
	}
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
	meter := h.newSessionUsage(ctx, selected, payload.model, usage.TransportHTTP, true)
	meter.target(target)
	meter.rtc = webRTCUsage{mode: runtime.mode, relay: media != nil}
	if runtime.mode == config.LiveMediaAuto && !automatic {
		meter.rtc.fallback = "single_offer"
	}
	meter.delegation = newDelegationModel(payload.delegation)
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
	call := &liveCall{id: liveSessionKey(id), owner: owner, lease: lease, usage: meter, project: &projectCall{policy: payload.policy, model: payload.model, delegation: meter.delegation}}
	h.bindProject(call)
	releaseID, ok := h.holdProjectID(call.id, reservation)
	if !ok {
		fail(503, "live_session_conflict", "Session ID already in use")
		return
	}
	defer releaseID()
	stored, err = h.rememberStored(id, call)
	if err != nil {
		fail(503, "live_session_conflict", "Stored session could not be registered")
		return
	}
	if automatic && callIDPattern.MatchString(id) {
		target := h.liveControlTarget(lease, id, runtime.mediaProxyURL)
		link, _ := target.open(ctx, false)
		meter.rtc.automatic = true
		if link != nil {
			call.control = newAutoControl(target, link)
		} else {
			// The SDP has already been accepted. A failed attach cannot
			// safely turn this into a second, relay-backed paid session.
			meter.rtc.failed = true
		}
	}
	if media == nil && call.control == nil {
		err = admission.commitWith(func() error {
			if cause := context.Cause(lease.Context()); cause != nil {
				return cause
			}
			if !callIDPattern.MatchString(id) {
				return nil
			}
			detached = newProjectReference(id, owner, lease, call.project)
			detached.meter = meter
			return h.directProjects.put(detached, callSessionLifetime)
		})
	} else {
		registered, err = commitProjectCall(h.liveSessions, admission, call, media, reservation)
	}
	if err != nil {
		call.control.stop()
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
	if delivered && registered == nil && detached == nil {
		meter.finish()
	}
	if delivered && registered != nil && registered.control != nil {
		registered.control.start(h.liveSessions, registered)
	}
}

// Use a separate store so legacy sideband and hangup cannot reach public
// sessions. Only a successful commit transfers cleanup to the store.
func commitProjectCall(store *callStore, admission *liveAdmission, call *liveCall, media *pionMediaSession, reservation *callReservation) (*liveCall, error) {
	if media != nil {
		call.onClose = func() { _ = media.Close() }
	}
	err := admission.commitWith(func() error {
		if media == nil {
			return reservation.publish(call)
		}
		return media.Commit(func() error { return reservation.publish(call) })
	})
	if err != nil {
		return nil, err
	}
	if media != nil {
		media.SetCloseHandler(func(error) { store.remove(call) })
	}
	return call, nil
}

// Store only a fixed-size key for the opaque session ID.
func liveSessionKey(id string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(id)))
}

func liveSessionURL(base string) (string, bool) {
	return projectURL(base, "/live/sessions")
}

func projectURL(base, path string) (string, bool) {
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
	return strings.TrimRight(u.String(), "/") + path, true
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
	if ctx.Err() != nil {
		return nil, http.StatusServiceUnavailable
	}
	started := time.Now()
	resp, status := h.dispatchProjectHTTP(req, proxyURL, lease, selected)
	if resp == nil {
		return nil, status
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 400 && resp.StatusCode <= 599 {
		h.rejectedSession(ctx, lease, target, true, resp.StatusCode, started)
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
	if code == "provider_not_allowed" {
		kind = "permission_error"
	}
	if status == http.StatusBadRequest || status == http.StatusUnsupportedMediaType || status == http.StatusRequestEntityTooLarge {
		kind = "invalid_request_error"
	}
	writeRealtimeError(c, status, message, kind, code)
}
