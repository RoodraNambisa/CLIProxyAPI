package live

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Call IDs supplied by a client are looked up locally, never used as a
// provider URL or as an instruction to select a fresh account.
func (h *Handler) HandleProjectRealtimeControl(c *gin.Context) {
	runtime, admission, owner := h.beginProject(c, projectRealtime)
	if admission == nil {
		return
	}
	defer admission.close()
	q, err := url.ParseQuery(c.Request.URL.RawQuery)
	id := c.Param("call_id")
	if id == "" && len(q["call_id"]) == 1 {
		id = q.Get("call_id")
		q.Del("call_id")
	}
	if err != nil || len(q) != 0 || !callIDPattern.MatchString(id) || !websocket.IsWebSocketUpgrade(c.Request) || !validRealtimeHandshake(c.Request) {
		liveSessionError(c, admission.ctx, 400, "invalid_realtime_request", "Expected a sideband WebSocket and one Realtime call ID")
		return
	}
	call, busy := h.realtimeCalls.claim(id, owner)
	if busy {
		liveSessionError(c, admission.ctx, 409, "call_busy", "Realtime control already in use")
		return
	}
	if call == nil {
		liveSessionError(c, admission.ctx, 404, "call_not_found", "Realtime call not found")
		return
	}
	defer h.realtimeCalls.release(call)
	ctx, finish := runtime.base.GetContextWithCancel(h, c, c.Request.Context())
	defer finish()
	h.serveProjectControl(c, ctx, runtime, admission, call, h.realtimeControlTarget(call.lease, id, runtime.mediaProxyURL))
}

func (h *Handler) realtimeControlTarget(lease *auth.CodexLiveLease, id, proxy string) controlTarget {
	return controlTarget{lease: lease, projectDial: func(ctx context.Context) (*controlLink, int) {
		selected := lease.CloneAuth()
		target, ok := projectURL(selected.Attributes["base_url"], "/realtime?call_id="+url.QueryEscape(id))
		if !ok || !callIDPattern.MatchString(id) {
			return nil, 400
		}
		conn, f := h.dialProjectAt(ctx, proxy, lease, selected, target)
		if f != nil {
			if f.status == 404 || f.status == 405 || f.status == 501 {
				h.realtimeControl.remember(selected, false)
			}
			return nil, f.status
		}
		h.realtimeControl.remember(selected, true)
		return &controlLink{conn: conn}, http.StatusSwitchingProtocols
	}}
}

func (h *Handler) HandleProjectRealtimeHangup(c *gin.Context) {
	// Disabling new sessions must not prevent an existing owner from
	// closing a billable call. Cleanup can only use the pinned live lease.
	owner, ok := requestCallOwner(c)
	_, temporary := c.Get(clientSecretContextKey)
	if !ok || temporary {
		c.AbortWithStatus(401)
		return
	}
	id := c.Param("call_id")
	call := h.realtimeCalls.find(id, owner)
	runtime := h.runtime.Load()
	ctx, finish := runtime.base.GetContextWithCancel(h, c, c.Request.Context())
	defer finish()
	p := &projectRequest{handlerRuntime: runtime, ctx: ctx}
	if call == nil || !handlers.ExecutionProviderAllowedForGin(c, call.lease.CloneAuth().ExecutionProvider()) || !h.manager.ClientAPIKeyAllowsCredential(ctx, call.lease.CloneAuth()) {
		p.fail(c, 404, "call_not_found", "Realtime call not found")
		return
	}
	body, err := io.ReadAll(io.LimitReader(c.Request.Body, 1025))
	if err != nil || len(body) > 1024 || c.Request.URL.RawQuery != "" || len(bytes.TrimSpace(body)) != 0 && !bytes.Equal(bytes.TrimSpace(body), []byte("{}")) {
		p.fail(c, 400, "invalid_realtime_request", "Expected an empty hangup request")
		return
	}
	if !h.realtimeCalls.beginHangup(call) {
		p.fail(c, 409, "call_busy", "Hangup already in progress")
		return
	}
	status := h.endProjectCall(p.ctx, call.lease, id, p.mediaProxyURL)
	ended := status >= 200 && status < 300
	h.realtimeCalls.finishHangup(call, ended || status == 404 && h.realtimeCalls.missingIsTerminal(call))
	if !ended {
		if status < 400 || status > 599 {
			status = 502
		}
		p.fail(c, status, "project_hangup_failed", "Upstream hangup failed")
		return
	}
	c.Status(http.StatusNoContent)
}

func (h *Handler) endProjectCall(ctx context.Context, lease *auth.CodexLiveLease, id, proxy string) int {
	if !callIDPattern.MatchString(id) {
		return 400
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	stop := context.AfterFunc(lease.Context(), cancel)
	defer stop()
	selected := lease.CloneAuth()
	target, ok := projectURL(selected.Attributes["base_url"], "/realtime/calls/"+id+"/hangup")
	if !ok {
		return 503
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, nil)
	if err != nil || lease.PrepareHttpRequest(req) != nil {
		return 503
	}
	resp, status := h.dispatchProjectHTTP(req, proxy, lease, selected)
	if resp != nil {
		_ = resp.Body.Close()
	}
	return status
}
