package live

import (
	"context"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func (h *Handler) HandleProjectRealtimeWebsocket(c *gin.Context) {
	if c.Request.URL.Query().Has("call_id") {
		h.HandleProjectRealtimeControl(c)
		return
	}
	h.projectWebsocket(c, false)
}
func (h *Handler) HandleProjectTranslationWebsocket(c *gin.Context) { h.projectWebsocket(c, true) }

func (h *Handler) projectWebsocket(c *gin.Context, translation bool) {
	p := h.projectRequest(c, projectRealtime)
	if p == nil {
		return
	}
	defer p.finish()
	if !websocket.IsWebSocketUpgrade(c.Request) || !validRealtimeHandshake(c.Request) {
		c.Header("Upgrade", "websocket")
		p.fail(c, 426, "websocket_upgrade_required", "Expected a Realtime WebSocket handshake")
		return
	}
	q, err := url.ParseQuery(c.Request.URL.RawQuery)
	selection, ok := selectProjectSocket(q, translation)
	if err != nil || !ok {
		p.fail(c, 400, "invalid_realtime_request", "Invalid project model or Realtime protocol")
		return
	}
	lease := p.acquire(c, auth.ProjectMediaRequest{Model: selection.model})
	if lease == nil {
		return
	}
	defer lease.Close()
	selected := lease.CloneAuth()
	target, ok := projectURL(selected.Attributes["base_url"], selection.socketPath())
	if !ok || !selection.permitted(h, p.ctx, lease) {
		p.fail(c, 403, "project_not_allowed", "Project cannot use the requested model")
		return
	}
	ctx, cancel := context.WithCancel(p.ctx)
	defer cancel()
	stop := context.AfterFunc(lease.Context(), cancel)
	defer stop()
	started := time.Now()
	conn, failure := h.dialProjectWithID(ctx, p.mediaProxyURL, lease, selected, target, safetyIdentifier(c))
	if failure != nil {
		h.rejectedSession(ctx, lease, "ws"+strings.TrimPrefix(target, "http"), true, failure.upstreamStatus, started)
		p.reject(c, failure)
		return
	}
	defer closeRealtimeSocket(conn)
	if p.admission.commitWith(func() error { return context.Cause(lease.Context()) }) != nil {
		p.fail(c, 503, "project_unavailable", "Realtime admission cancelled")
		return
	}
	// Only negotiate the public protocol name. Never echo browser key protocols.
	headers := http.Header{}
	if slices.Contains(websocket.Subprotocols(c.Request), "realtime") {
		headers.Set("Sec-WebSocket-Protocol", "realtime")
	}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	peer, err := upgrader.Upgrade(c.Writer, c.Request, headers)
	if err != nil {
		return
	}
	meter := h.newProjectMeter(ctx, lease, selection, usage.TransportWebSocket, "ws"+strings.TrimPrefix(target, "http"))
	defer meter.finish()
	capture := &realtimeCapture{usage: meter}
	if selection.protocol == registry.RealtimeTranscription {
		capture.transcription = &transcriptionInput{model: selection.model, requested: selection.model}
		if !q.Has("model") {
			capture.transcription.allow = func(m string) bool { return h.manager.ProjectTranscriptionAllowed(ctx, lease, m) }
		}
	} else {
		capture.projectInput = func(data []byte) bool {
			return selection.allows(data, func(m string) bool { return h.manager.ProjectTranscriptionAllowed(ctx, lease, m) })
		}
	}
	_ = relayWebsockets(ctx, peer, conn, p.keepalive, capture)
}

func (h *Handler) newProjectMeter(ctx context.Context, l *auth.CodexLiveLease, s realtimeSelection, transport usage.Transport, target string) *sessionUsage {
	m := h.newSessionUsage(ctx, l.CloneAuth(), s.model, transport, true)
	m.realtime = true
	m.target(target)
	if s.protocol != registry.RealtimeConversation {
		m.speech = &speechUsage{}
	}
	return m
}
