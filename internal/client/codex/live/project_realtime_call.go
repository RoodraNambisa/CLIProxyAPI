package live

import (
	"crypto/rand"
	"encoding/hex"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func (h *Handler) HandleProjectRealtimeCall(c *gin.Context)    { h.createProjectCall(c, false) }
func (h *Handler) HandleProjectTranslationCall(c *gin.Context) { h.createProjectCall(c, true) }

func (h *Handler) createProjectCall(c *gin.Context, translate bool) {
	p := h.projectRequest(c, projectRealtime)
	if p == nil {
		return
	}
	defer p.finish()
	o, status := readProjectOffer(c.Request, translate)
	if status != 0 {
		p.fail(c, status, "invalid_realtime_offer", "Expected audio SDP and a matching project Realtime session")
		return
	}
	slot := h.realtimeCalls.reserve()
	if slot == nil {
		p.fail(c, 503, "realtime_capacity", "Realtime call registry is full")
		return
	}
	defer slot.release()
	l := p.acquire(c, auth.ProjectMediaRequest{Model: o.model})
	if l == nil {
		return
	}
	if !o.permitted(h, p.ctx, l) {
		l.Close()
		p.fail(c, 403, "project_not_allowed", "Session requires an additional model on the same project")
		return
	}
	p.deliverRealtime(c, l, o, slot)
}

// Retain the same lease for the entire call, including control reconnections.
// Only a unique returned ID may be rolled back after a failed delivery.
func (p *projectRequest) deliverRealtime(c *gin.Context, l *auth.CodexLiveLease, o projectOffer, slot *callReservation) {
	h := p.handler
	selected := l.CloneAuth()
	automatic := p.mode == config.LiveMediaAuto && o.protocol == registry.RealtimeConversation && h.realtimeControl.supports(selected)
	var media *pionMediaSession
	var call *liveCall
	var rollback string
	var retained bool
	defer func() {
		if retained {
			return
		}
		if call != nil {
			call.control.stop()
			call.usage.markFailed()
			call.usage.finish()
		}
		_ = media.Close()
		if rollback != "" {
			h.endProjectCall(h.root, l, rollback, p.mediaProxyURL)
		}
		l.Close()
	}()
	client := o.description
	if p.mode == config.LiveMediaRelay || p.mode == config.LiveMediaAuto && !automatic {
		var ok bool
		media, ok = p.prepareRealtimeRelay(c, l, &o)
		if !ok {
			return
		}
	}
	id, answer, status := p.exchangeRealtimeSDP(c, l, o)
	if id != "" {
		if !slot.holdID(id) {
			if status != 0 {
				p.fail(c, 502, "realtime_call_conflict", "Provider returned a duplicate call ID")
			}
			return
		}
		rollback = id
	}
	if status == 0 {
		return
	}
	if _, ok := audioSDP(answer, o.description); !ok {
		p.fail(c, 502, "invalid_realtime_answer", "Incompatible upstream SDP")
		return
	}
	target, _ := projectURL(selected.Attributes["base_url"], o.path()+"/calls")
	selection := o.realtimeSelection
	meter := h.newProjectMeter(p.ctx, l, selection, usage.TransportHTTP, target)
	meter.rtc = webRTCUsage{mode: p.mode, relay: media != nil, automatic: automatic}
	if p.mode == config.LiveMediaAuto && !automatic {
		meter.rtc.fallback = "single_offer"
	}
	call = &liveCall{lease: l, usage: meter, owner: p.owner, id: id, project: &projectCall{model: o.model, realtime: &selection}}
	if media != nil {
		meter.dataChannel = media.upToDown != nil
		media.usage.Store(meter)
		var err error
		answer, err = media.AcceptUpstreamAnswer(p.ctx, answer)
		if _, ok := audioSDP(answer, client); err != nil || !ok {
			p.fail(c, 502, "invalid_realtime_answer", "Cannot complete the relay SDP")
			return
		}
	}
	if automatic {
		target := h.realtimeControlTarget(l, id, p.mediaProxyURL)
		if link, _ := target.open(p.ctx, false); link != nil {
			call.control = newAutoControl(target, link)
		} else {
			meter.rtc.failed = true
		}
	}
	// Some provider-token exchanges return SDP without a call reference.
	// An internal relay handle is never sent to the client or upstream.
	if id == "" && media != nil {
		var key [24]byte
		rand.Read(key[:])
		call.id = hex.EncodeToString(key[:])
		if !slot.holdID(call.id) {
			p.fail(c, 503, "realtime_call_conflict", "Relay registration unavailable")
			return
		}
	}
	if call.id != "" {
		if _, err := commitProjectCall(h.realtimeCalls, p.admission, call, media, slot); err != nil {
			p.fail(c, 503, "realtime_setup_error", "Cannot register Realtime session")
			return
		}
		retained = true
	} else if p.admission.commit() != nil {
		p.fail(c, 503, "realtime_setup_error", "Cannot finish Realtime setup")
		return
	}
	if id != "" {
		c.Header("Location", "/v1/realtime/calls/"+id)
	}
	c.Header("Content-Type", "application/sdp")
	c.Header("Cache-Control", "no-store")
	c.Status(status)
	n, err := c.Writer.Write([]byte(answer))
	if err != nil || n != len(answer) || p.ctx.Err() != nil {
		if retained {
			meter.markFailed()
			if h.realtimeCalls.detach(call, true) {
				retained = false
			}
		}
		return
	}
	if call.control != nil {
		call.control.start(h.realtimeCalls, call)
	}
	if !retained {
		meter.finish()
		call = nil
	}
}
