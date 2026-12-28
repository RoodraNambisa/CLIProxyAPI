package live

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
)

const projectStartupTimeout = 30 * time.Second

// HandleProjectLiveWebsocket serves the primary audio connection. The CPA
// caller authenticates before upgrade. A project key is not selected until
// the client's session.start names a model and an optional backend.
func (h *Handler) HandleProjectLiveWebsocket(c *gin.Context) {
	runtime, admission, _ := h.beginProjectSession(c)
	if admission == nil {
		return
	}
	defer admission.close()
	if !websocket.IsWebSocketUpgrade(c.Request) {
		c.Header("Upgrade", "websocket")
		liveSessionError(c, admission.ctx, http.StatusUpgradeRequired, "websocket_upgrade_required", "WebSocket upgrade required")
		return
	}
	if !validRealtimeHandshake(c.Request) || c.Request.URL.RawQuery != "" || c.Request.URL.ForceQuery {
		liveSessionError(c, admission.ctx, 400, "invalid_live_request", "Use a WebSocket handshake without query parameters and send session.start")
		return
	}
	base, finish := runtime.base.GetContextWithCancel(h, c, admission.ctx)
	defer finish()
	ctx, cancel := context.WithCancel(base)
	defer cancel()
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	peer, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		return
	}
	defer closeRealtimeSocket(peer)
	stopPeer := context.AfterFunc(ctx, func() { closeRealtimeSocket(peer) })
	defer stopPeer()

	start, err := readProjectStart(peer)
	if err != nil {
		(&projectFailure{status: 400, code: "invalid_live_request", message: err.Error()}).send(ctx, peer, start.eventID)
		return
	}
	// Keep reading while queued or dialing. Losing the client cancels
	// setup before a paid start, even after net/http has handed us the socket.
	ready := make(chan *websocket.Conn, 1)
	var workers sync.WaitGroup
	bound := start.delegation
	workers.Go(func() { defer cancel(); forwardProjectInput(peer, ready, bound) })
	defer func() { cancel(); closeRealtimeSocket(peer); workers.Wait() }()

	lease, failure := h.acquireLiveSession(c, ctx, bound, start.body)
	if failure != nil {
		failure.send(ctx, peer, start.eventID)
		return
	}
	defer lease.Close()
	stopLease := context.AfterFunc(lease.Context(), cancel)
	defer stopLease()
	body, err := start.forModel(lease.Model())
	if err != nil {
		(&projectFailure{status: 400, code: "invalid_live_request", message: "Invalid Live start event"}).send(ctx, peer, start.eventID)
		return
	}
	selected := lease.CloneAuth()
	upstream, failure := h.dialProject(ctx, runtime.mediaProxyURL, lease, selected)
	if failure != nil {
		failure.send(ctx, peer, start.eventID)
		return
	}
	defer closeRealtimeSocket(upstream)
	stopUpstream := context.AfterFunc(ctx, func() { closeRealtimeSocket(upstream) })
	defer stopUpstream()
	// Do not replay this command after an uncertain write or a rejection.
	if ctx.Err() != nil || lease.Context().Err() != nil {
		return
	}
	meter := h.newSessionUsage(ctx, selected, auth.OpenAILiveModel, usage.TransportWebSocket, true)
	meter.delegation = bound
	defer meter.finish()
	ack := requestProjectStart(ctx, peer, upstream, body, start.eventID)
	if ack == nil || ctx.Err() != nil || admission.commitWith(func() error { return context.Cause(lease.Context()) }) != nil {
		meter.base.Failed = true
		return
	}
	meter.observe(ack)
	ready <- upstream
	if err := peer.WriteMessage(websocket.TextMessage, ack); err != nil {
		meter.base.Failed = true
		return
	}

	var activity chan struct{}
	if runtime.keepalive > 0 {
		activity = make(chan struct{}, 1)
		workers.Go(func() { websocketHeartbeat(ctx, func(error) { cancel() }, peer, activity, runtime.keepalive) })
	}
	_ = copyWebsocket(peer, upstream, activity, func(error) { cancel() }, &realtimeCapture{usage: meter}, false)
	if meter.upstreamClosed() {
		_ = peer.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
	}
}

func (h *Handler) dialProject(ctx context.Context, proxy string, lease *auth.CodexLiveLease, selected *auth.Auth) (*websocket.Conn, *projectFailure) {
	unavailable := &projectFailure{status: 503, code: "live_provider_unavailable", message: "Invalid Live project configuration"}
	target, ok := liveSessionURL(selected.Attributes["base_url"])
	if !ok {
		return nil, unavailable
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil || lease.PrepareHttpRequest(req) != nil {
		return nil, unavailable
	}
	// Use only executor-generated credentials and configured project
	// headers. Caller cookies, subprotocols and organization do not cross.
	for _, key := range []string{"Connection", "Upgrade", "Sec-WebSocket-Key", "Sec-WebSocket-Version", "Sec-WebSocket-Extensions", "Sec-WebSocket-Protocol"} {
		req.Header.Del(key)
	}
	if req.URL.Scheme == "https" {
		req.URL.Scheme = "wss"
	} else {
		req.URL.Scheme = "ws"
	}
	if override := selected.EffectiveProxyURL(); override != "" {
		proxy = override
	}
	dial, _, err := proxyutil.BuildContextDialer(proxy)
	if err != nil {
		return nil, unavailable
	}
	dialer := websocket.Dialer{HandshakeTimeout: projectStartupTimeout, Proxy: http.ProxyFromEnvironment}
	if dial != nil {
		dialer.Proxy = nil
		dialer.NetDialContext = dial.DialContext
	}
	if ctx.Err() != nil || lease.CommitUpstream() != nil {
		return nil, unavailable
	}
	conn, resp, err := helps.DialWebsocketHandshake(ctx, &dialer, req.URL.String(), req.Header)
	closeRealtimeResponse(resp)
	if err == nil {
		return conn, nil
	}
	status := http.StatusBadGateway
	if resp != nil && resp.StatusCode >= 400 && resp.StatusCode <= 599 {
		status = resp.StatusCode
	} else if resp == nil && ctx.Err() == nil {
		_ = h.manager.ReportProxyFailure(ctx, selected, err)
	}
	return nil, &projectFailure{status: status, code: "live_upstream_error", message: "Live project WebSocket upgrade failed"}
}

var errInvalidStart = errors.New("Expected one JSON text session.start event of at most 256 KiB")

func readProjectStart(peer *websocket.Conn) (projectStart, error) {
	if err := peer.SetReadDeadline(time.Now().Add(projectStartupTimeout)); err != nil {
		return projectStart{}, errInvalidStart
	}
	kind, r, err := peer.NextReader()
	if err != nil || kind != websocket.TextMessage {
		return projectStart{}, errInvalidStart
	}
	data, err := readLiveEnvelope(r)
	if err != nil || peer.SetReadDeadline(time.Time{}) != nil {
		return projectStart{}, errInvalidStart
	}
	return parseProjectStart(data)
}

// Admission stays cancellable until the provider actually confirms the
// session. Dialing successfully does not establish a Live conversation.
func requestProjectStart(ctx context.Context, peer, upstream *websocket.Conn, body []byte, id string) []byte {
	failed := func() []byte {
		(&projectFailure{status: 502, code: "live_start_failed", message: "Live session could not be started"}).send(ctx, peer, id)
		return nil
	}
	deadline := time.Now().Add(projectStartupTimeout)
	if upstream.SetWriteDeadline(deadline) != nil || upstream.WriteMessage(websocket.TextMessage, body) != nil {
		return failed()
	}
	if upstream.SetWriteDeadline(time.Time{}) != nil || upstream.SetReadDeadline(deadline) != nil {
		return failed()
	}
	kind, r, err := upstream.NextReader()
	if err != nil || kind != websocket.TextMessage {
		return failed()
	}
	event, err := readLiveEnvelope(r)
	if err != nil || ctx.Err() != nil || upstream.SetReadDeadline(time.Time{}) != nil {
		return failed()
	}
	switch liveString(liveFields(event)["type"]) {
	case "error":
		_ = peer.SetWriteDeadline(time.Now().Add(time.Second))
		_ = peer.WriteMessage(websocket.TextMessage, event)
		return nil
	case "session.started":
		return event
	default:
		return failed()
	}
}

func forwardProjectInput(peer *websocket.Conn, ready <-chan *websocket.Conn, bound string) {
	const maxFrame = 24 << 20
	var frame bytes.Buffer
	var upstream *websocket.Conn
	for {
		kind, r, err := peer.NextReader()
		if err != nil {
			return
		}
		if upstream == nil {
			select {
			case upstream = <-ready:
			default:
				_ = peer.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "Wait for session.started"), time.Now().Add(time.Second))
				return
			}
		}
		n, err := frame.ReadFrom(io.LimitReader(r, maxFrame+1))
		if err != nil {
			return
		}
		if kind != websocket.TextMessage || n > maxFrame || !validProjectCommand(frame.Bytes(), bound) {
			_ = peer.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "Invalid Live command or session change"), time.Now().Add(time.Second))
			return
		}
		err = upstream.WriteMessage(websocket.TextMessage, frame.Bytes())
		clear(frame.Bytes())
		if err != nil {
			return
		}
		if frame.Cap() > MaxLiveEnvelope {
			frame = bytes.Buffer{}
		} else {
			frame.Reset()
		}
	}
}

func (p *projectFailure) send(ctx context.Context, peer *websocket.Conn, id string) {
	// Disabling admission or retiring a credential closes both sockets.
	// A read interrupted by that cancellation is not an upstream rejection.
	if ctx.Err() != nil {
		return
	}
	kind := "api_error"
	closeCode := websocket.CloseInternalServerErr
	if p.status < 500 {
		kind = "invalid_request_error"
		closeCode = websocket.ClosePolicyViolation
	}
	if p.status == 403 {
		kind = "permission_error"
	}
	detail := map[string]any{"type": kind, "message": p.message, "code": p.code, "status": p.status}
	if id != "" {
		detail["client_event_id"] = id
	}
	if p.retry != "" {
		detail["retry_after"] = p.retry
	}
	data, _ := json.Marshal(map[string]any{"type": "error", "error": detail})
	_ = peer.SetWriteDeadline(time.Now().Add(time.Second))
	_ = peer.WriteMessage(websocket.TextMessage, data)
	_ = peer.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(closeCode, p.code), time.Now().Add(time.Second))
}
