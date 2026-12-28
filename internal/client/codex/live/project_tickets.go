package live

import (
	"bytes"
	"encoding/json"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/pion/sdp/v3"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Preparing a relay peer would itself activate a ticket via ICE. A ticket
// is not a session ID, so automatic sideband ownership cannot be inferred.
// Only direct, automatic-at-activation startup is supported.
func (h *Handler) HandleProjectConnection(c *gin.Context) {
	p := h.projectRequest(c, projectTickets)
	if p == nil {
		return
	}
	defer p.finish()
	c.Header("Cache-Control", "private, no-store")
	if p.mode != config.LiveMediaDirect {
		p.fail(c, 409, "live_direct_required", "Instant Connect requires direct WebRTC media")
		return
	}
	id := c.Param("connection_id")
	if c.Request.URL.RawQuery != "" || id != "" && !callIDPattern.MatchString(id) {
		p.fail(c, 400, "invalid_live_connection", "Invalid connection ticket path")
		return
	}
	raw := p.readJSON(c)
	if raw == nil {
		return
	}
	payload, err := (projectSource{}).parseOffer(raw, p.features)
	if err != nil || payload.policy.stored {
		p.fail(c, 400, "invalid_live_connection", "Provide a Live session for automatic startup without recording")
		return
	}
	desc, ok := parseLiveSDP(payload.offer, nil)
	if !ok || !validLiveTrackModel(desc, payload.model) || payload.policy.permissions(payload.session) != nil {
		p.fail(c, 400, "invalid_live_offer", "Invalid ticket media or event permissions")
		return
	}
	path := "/live/connections"
	request := auth.ProjectMediaRequest{Model: payload.model, Delegation: payload.delegation}
	var old *projectReference
	if id != "" {
		var busy bool
		old, busy = h.tickets.claim(liveSessionKey(id), p.owner)
		if busy {
			p.fail(c, 409, "live_ticket_busy", "Connection refresh already in progress")
			return
		}
		if old == nil {
			p.fail(c, 404, "live_ticket_missing", "Connection not found or expired")
			return
		}
		defer h.tickets.releaseTicket(old)
		if old.project.model != payload.model {
			p.fail(c, 400, "invalid_live_model", "Refresh requires the original Live model")
			return
		}
		request.AuthID, request.Instance = old.authID, old.instance
		path += "/" + id
	} else if !h.tickets.available() {
		p.fail(c, 503, "live_ticket_capacity", "Too many outstanding tickets")
		return
	}
	lease := p.acquire(c, request)
	if lease == nil {
		return
	}
	defer lease.Close()
	payload.session["model"], _ = json.Marshal(lease.Model())
	body, err := marshalLiveSession(payload.session, payload.offer)
	if err != nil {
		p.fail(c, 413, "invalid_live_offer", "Connection settings too large")
		return
	}
	resp, done := p.send(c, lease, projectHTTP{method: http.MethodPost, path: path, body: bytes.NewReader(body), contentType: "application/json", accept: "application/json", timeout: projectStartupTimeout})
	if resp == nil {
		return
	}
	defer done()
	result, err := readLiveEnvelope(resp.Body)
	ticket, valid := readTicket(result, desc, id, resp.StatusCode)
	if err != nil || !valid {
		p.fail(c, 502, "invalid_live_ticket", "Unexpected connection response")
		return
	}
	project := &projectCall{model: payload.model, policy: payload.policy, delegation: newDelegationModel(payload.delegation)}
	ref := newProjectReference(ticket.ID, p.owner, lease, project)
	if p.admission.commitWith(func() error {
		if lease.Context().Err() != nil {
			return errCallIDConflict
		}
		return h.tickets.replaceTicket(old, ref, time.Unix(ticket.Expires, 0))
	}) != nil {
		p.fail(c, 503, "live_ticket_conflict", "Ticket could not be registered")
		return
	}
	c.JSON(resp.StatusCode, ticket)
}

func validLiveTrackModel(d *sdp.SessionDescription, model string) bool {
	if model != auth.OpenAILiveVoiceModel {
		return true
	}
	for _, m := range d.MediaDescriptions {
		if m.MediaName.Media == "video" {
			return false
		}
	}
	return true
}

type ticketAnswer struct {
	ID        string            `json:"id"`
	Expires   int64             `json:"expires_at"`
	Transport map[string]string `json:"transport,omitempty"`
}

func readTicket(data []byte, offer *sdp.SessionDescription, previous string, status int) (ticketAnswer, bool) {
	obj := liveFields(data)
	var out ticketAnswer
	if json.Unmarshal(obj["expires_at"], &out.Expires) != nil || out.Expires <= time.Now().Unix() || out.Expires > time.Now().Add(24*time.Hour).Unix() {
		return out, false
	}
	out.ID = liveString(obj["id"])
	if status == 200 && previous != "" {
		if obj["id"] == nil {
			out.ID = previous
		}
		// A refresh never replaces the answer on the original peer.
		return out, out.ID == previous
	}
	if status != 201 || !callIDPattern.MatchString(out.ID) || out.ID == previous {
		return out, false
	}
	transport := liveFields(obj["transport"])
	answer := liveString(transport["sdp"])
	if _, ok := parseLiveSDP(answer, offer); !ok || liveString(transport["type"]) != "webrtc" {
		return out, false
	}
	out.Transport = map[string]string{"type": "webrtc", "sdp": answer}
	return out, true
}

// A failed refresh retains only the unexpired remainder of the original
// ticket. A concurrent shutdown or replacement cannot resurrect it.
func (s *projectReferences) releaseTicket(old *projectReference) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.items[old.key] != old {
		return
	}
	ttl := time.Until(old.expires)
	if ttl <= 0 {
		delete(s.items, old.key)
		return
	}
	old.claimed = false
	old.timer.Reset(ttl)
}

func (s *projectReferences) replaceTicket(old, ref *projectReference, expires time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ttl := time.Until(expires)
	if s.closed || ttl <= 0 || ref.instance == "" || ref.owner == (callOwner{}) ||
		(old == nil && len(s.items) >= maxStoredCalls) || (old != nil && (s.items[old.key] != old || !old.claimed)) ||
		s.items[ref.key] != nil && s.items[ref.key] != old {
		return errCallIDConflict
	}
	if old != nil {
		delete(s.items, old.key)
	}
	if s.items == nil {
		s.items = make(map[string]*projectReference)
	}
	s.items[ref.key] = ref
	ref.expires = expires
	ref.timer = time.AfterFunc(ttl, func() { s.remove(ref) })
	return nil
}
