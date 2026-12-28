package live

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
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
	h.projectLiveSocket(c, false)
}
func (h *Handler) projectLiveSocket(c *gin.Context, fork bool) {
	runtime, admission, owner, src := h.beginLiveStart(c, fork)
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

	start, err := readProjectStart(peer, src, runtime)
	if err != nil {
		(&projectFailure{status: 400, code: "invalid_live_request", message: err.Error()}).send(ctx, peer, start.eventID)
		return
	}
	// Keep reading while queued or dialing. Losing the client cancels
	// setup before a paid start, even after net/http has handed us the socket.
	slot := h.liveSessions.reserve()
	if slot == nil || start.policy.stored && !h.archive.available() {
		if slot != nil {
			slot.release()
		}
		(&projectFailure{status: 503, code: "live_media_capacity", message: "Live registry is at capacity"}).send(ctx, peer, start.eventID)
		return
	}
	defer slot.release()
	ready := make(chan projectWriter, 1)
	var workers sync.WaitGroup
	bound := start.delegation
	workers.Go(func() { defer cancel(); forwardProjectInput(peer, ready) })
	defer func() { cancel(); closeRealtimeSocket(peer); workers.Wait() }()

	lease, failure := h.acquireProjectMedia(c, ctx, src.request(start.model, bound, start.body))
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
	target, ok := projectURL(selected.Attributes["base_url"], src.path())
	if !ok {
		(&projectFailure{status: 503, code: "live_provider_unavailable", message: "Invalid Live project configuration"}).send(ctx, peer, start.eventID)
		return
	}
	started := time.Now()
	upstream, failure := h.dialProjectWithID(ctx, runtime.mediaProxyURL, lease, selected, target, safetyIdentifier(c))
	if failure != nil {
		h.rejectedSession(ctx, lease, "ws"+strings.TrimPrefix(target, "http"), true, failure.upstreamStatus, started)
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
	meter := h.newSessionUsage(ctx, selected, start.model, usage.TransportWebSocket, true)
	meter.target("ws" + strings.TrimPrefix(target, "http"))
	meter.delegation = newDelegationModel(bound)
	defer meter.finish()
	ack := requestProjectStart(ctx, peer, upstream, body, start.eventID)
	if ack == nil || ctx.Err() != nil || admission.commitWith(func() error { return context.Cause(lease.Context()) }) != nil {
		meter.markFailed()
		return
	}
	meter.observe(ack)
	id := liveString(liveFields(liveFields(ack)["session"])["id"])
	call := &liveCall{id: liveSessionKey(id), owner: owner, lease: lease, usage: meter, project: &projectCall{policy: start.policy, primary: true, model: start.model, delegation: meter.delegation}}
	h.bindProject(call)
	if callIDPattern.MatchString(id) {
		releaseID, ok := h.holdProjectID(call.id, slot)
		if !ok || slot.publish(call) != nil {
			meter.markFailed()
			(&projectFailure{status: 503, code: "live_session_conflict", message: "Live session could not be registered"}).send(ctx, peer, start.eventID)
			return
		}
		defer releaseID()
		defer h.liveSessions.remove(call)
	}
	stored, err := h.rememberStored(id, call)
	if err != nil {
		meter.markFailed()
		(&projectFailure{status: 503, code: "live_session_conflict", message: "Stored session could not be registered"}).send(ctx, peer, start.eventID)
		return
	}
	ready <- projectWriter{upstream, call}
	if err := peer.WriteMessage(websocket.TextMessage, ack); err != nil {
		if stored != nil {
			h.archive.remove(stored)
		}
		meter.markFailed()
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

func (h *Handler) dialProjectAt(ctx context.Context, proxy string, lease *auth.CodexLiveLease, selected *auth.Auth, target string) (*websocket.Conn, *projectFailure) {
	return h.dialProjectWithID(ctx, proxy, lease, selected, target, "")
}

func (h *Handler) dialProjectWithID(ctx context.Context, proxy string, lease *auth.CodexLiveLease, selected *auth.Auth, target, safety string) (*websocket.Conn, *projectFailure) {
	unavailable := &projectFailure{status: 503, code: "live_provider_unavailable", message: "Invalid media project configuration"}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil || lease.PrepareHttpRequest(req) != nil {
		return nil, unavailable
	}
	// Use only executor-generated credentials and configured project
	// headers. Caller cookies, subprotocols and organization do not cross.
	for _, key := range []string{"Connection", "Upgrade", "Sec-WebSocket-Key", "Sec-WebSocket-Version", "Sec-WebSocket-Extensions", "Sec-WebSocket-Protocol"} {
		req.Header.Del(key)
	}
	if safety != "" && req.Header.Get("OpenAI-Safety-Identifier") == "" {
		req.Header.Set("OpenAI-Safety-Identifier", safety)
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
	status, upstreamStatus := http.StatusBadGateway, 0
	if resp != nil && resp.StatusCode >= 400 && resp.StatusCode <= 599 {
		status = resp.StatusCode
		upstreamStatus = status
	} else if resp == nil && ctx.Err() == nil {
		_ = h.manager.ReportProxyFailure(ctx, selected, err)
	}
	return nil, &projectFailure{status: status, upstreamStatus: upstreamStatus, code: "live_upstream_error", message: "Live project WebSocket upgrade failed"}
}

var errInvalidStart = errors.New("Expected one JSON text session.start event of at most 256 KiB")

func readProjectStart(peer *websocket.Conn, src projectSource, runtime *handlerRuntime) (projectStart, error) {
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
	return src.parseStart(data, runtime.features)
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

type projectWriter struct {
	conn *websocket.Conn
	call *liveCall
}

func forwardProjectInput(peer *websocket.Conn, ready <-chan projectWriter) {
	var target projectWriter
	_ = readProjectCommands(peer, func(data []byte) error { return target.conn.WriteMessage(websocket.TextMessage, data) }, func(data []byte) bool {
		if target.conn == nil {
			select {
			case target = <-ready:
			default:
				return false
			}
		}
		return target.call.allows(data)
	})
}

func readProjectCommands(peer *websocket.Conn, send func([]byte) error, valid func([]byte) bool) error {
	const maxFrame = 24 << 20
	var frame bytes.Buffer
	for {
		kind, r, err := peer.NextReader()
		if err != nil {
			return err
		}
		n, err := frame.ReadFrom(io.LimitReader(r, maxFrame+1))
		if err != nil {
			return err
		}
		if kind != websocket.TextMessage || n > maxFrame || !valid(frame.Bytes()) {
			_ = peer.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "Invalid media command or session change"), time.Now().Add(time.Second))
			return errInvalidStart
		}
		err = send(frame.Bytes())
		clear(frame.Bytes())
		if err != nil {
			return err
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
