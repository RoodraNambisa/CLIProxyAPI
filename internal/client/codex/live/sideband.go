package live

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
)

func (h *Handler) HandleRealtimeWebsocket(c *gin.Context) {
	if q := c.Request.URL.Query(); q.Has("call_id") {
		h.HandleSideband(c)
		return
	}
	h.HandleDirectWebsocket(c)
}

// HandleSideband creates a new connection to an owned call. Ending the
// sideband releases its claim; the WebRTC call remains available for hangup.
func (h *Handler) HandleSideband(c *gin.Context) {
	r := h.begin(c)
	if r == nil {
		return
	}
	defer r.finish()
	if !websocket.IsWebSocketUpgrade(c.Request) {
		c.Header("Upgrade", "websocket")
		r.fail(c, nil, nil, http.StatusUpgradeRequired, "WebSocket upgrade required", "invalid_request_error", "websocket_upgrade_required", nil, nil)
		return
	}
	if !validRealtimeHandshake(c.Request) {
		r.fail(c, nil, nil, http.StatusBadRequest, "Invalid WebSocket handshake", "invalid_request_error", "invalid_websocket_handshake", nil, nil)
		return
	}
	query, err := url.ParseQuery(c.Request.URL.RawQuery)
	id := strings.TrimSpace(c.Param("call_id"))
	if err != nil || len(query["intent"]) > 1 || len(query["call_id"]) > 1 ||
		(query.Has("intent") && query.Get("intent") != quicksilverIntent) ||
		query.Has("model") || (id != "" && query.Has("call_id")) {
		r.fail(c, nil, nil, http.StatusBadRequest, "Invalid realtime call selection", "invalid_request_error", "invalid_realtime_request", nil, nil)
		return
	}
	if id == "" {
		id = strings.TrimSpace(query.Get("call_id"))
	}
	if !callIDPattern.MatchString(id) {
		r.fail(c, nil, nil, http.StatusBadRequest, "Invalid realtime call ID", "invalid_request_error", "invalid_call_id", nil, nil)
		return
	}
	owner, _ := requestCallOwner(c)
	secretPrincipal := ""
	if grant, temporary := clientSecretAuthorization(c); temporary {
		secretPrincipal = grant.principal
	}
	call, busy := h.calls.claimForGrant(id, owner, secretPrincipal)
	if busy {
		r.fail(c, nil, nil, http.StatusConflict, "Realtime call is busy or ending", "invalid_request_error", "realtime_call_busy", nil, nil)
		return
	}
	if call == nil {
		r.fail(c, nil, nil, http.StatusNotFound, "Realtime call not found", "invalid_request_error", "realtime_call_not_found", nil, nil)
		return
	}
	defer h.calls.release(call)
	selected := call.lease.CloneAuth()
	if !h.manager.ClientAPIKeyAllowsCredential(r.ctx, selected) {
		r.fail(c, nil, nil, http.StatusServiceUnavailable, "Realtime call credential does not match this API key's priority restrictions", "server_error", "auth_not_available", nil, nil)
		return
	}
	// Cover the handshake too: the data channel can deliver session.closed
	// while the first sideband messages are still buffered upstream.
	if meter := call.usage; meter != nil && meter.dataChannel {
		meter.dual.Store(true)
		defer meter.dual.Store(false)
	}
	relayCtx, cancelRelay := context.WithCancelCause(r.ctx)
	stopLease := context.AfterFunc(call.lease.Context(), func() { cancelRelay(context.Cause(call.lease.Context())) })
	defer func() { stopLease(); cancelRelay(nil) }()
	if errLease := context.Cause(call.lease.Context()); errLease != nil {
		cancelRelay(errLease)
	}
	requestHeaders := realtimeCallHeaders(c.Request.Header, call.lease.CloneAuth())
	if call.alpha != "" {
		requestHeaders.Set("OpenAI-Alpha", call.alpha)
	}
	r.capture.setup(h.CaptureStore, requestcapture.SocketSeed(logging.GetGinRequestID(c), c.FullPath(), c.GetString("apiKey")), call.lease.Model(), selected.Index, selected.Provider, call.lease.Model(), c.Request.Header, requestHeaders)
	if r.capture.current != nil {
		defer r.capture.setupFailed(c.Writer)
	}
	if call.control != nil && call.control.serve(c, r, relayCtx, call) {
		return
	}
	upstream, response, errDial := call.lease.DialSessionWebsocket(relayCtx, h.sidebandURL(c, id, requestHeaders.Get("OpenAI-Alpha")), requestHeaders, websocket.Subprotocols(c.Request))
	if errDial != nil {
		status := realtimeErrorStatus(errDial, http.StatusBadGateway)
		var body []byte
		var headers http.Header
		if response != nil {
			headers = response.Header
			if response.StatusCode >= 400 {
				status = response.StatusCode
			}
			if response.Body != nil {
				var errRead error
				body, errRead = io.ReadAll(io.LimitReader(response.Body, maxRealtimeErrorBody+1))
				errDial = errors.Join(errDial, errRead)
				if len(body) > maxRealtimeErrorBody {
					body = nil
				}
			}
		}
		r.capture.handshake(response, body, errDial)
		closeRealtimeResponse(response)
		r.fail(c, errDial, call.lease, status, "Realtime sideband upstream is unavailable", "api_error", "realtime_sideband_unavailable", body, headers)
		return
	}
	r.capture.handshake(response, nil, nil)
	closeRealtimeResponse(response)
	defer closeRealtimeSocket(upstream)
	if errCommit := r.commitWith(func() error { return context.Cause(call.lease.Context()) }); errCommit != nil {
		r.fail(c, errCommit, nil, http.StatusServiceUnavailable, "Realtime setup is unavailable", "server_error", "realtime_setup_unavailable", nil, nil)
		return
	}
	headers := make(http.Header)
	if upstream.Subprotocol() == "realtime" {
		headers.Set("Sec-WebSocket-Protocol", "realtime")
	}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	downstream, errUpgrade := upgrader.Upgrade(c.Writer, c.Request, headers)
	if errUpgrade != nil {
		return
	}
	r.capture.upgraded(headers)
	call.usage.clientJoined()
	r.capture.usage = call.usage
	_ = relayWebsockets(relayCtx, downstream, upstream, r.keepalive, &r.capture)
}

func (h *Handler) sidebandURL(c *gin.Context, id, protocol string) string {
	base := strings.TrimRight(h.websocketBaseURL, "/")
	// The same call may be rejoined through any local route alias. Match
	// Codex's negotiated control transport, falling back for custom protocols.
	if protocol == realtimeAlphaV2 || (protocol != realtimeAlphaV1 && strings.HasPrefix(c.Request.URL.Path, "/v1/live/")) {
		return base + "/live/" + id
	}
	if protocol != realtimeAlphaV1 && c.Param("call_id") != "" {
		return base + "/realtime/calls/" + id
	}
	return base + "/realtime?intent=quicksilver&call_id=" + url.QueryEscape(id)
}
