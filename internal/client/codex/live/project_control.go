package live

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// A primary socket already owns the lease. For WebRTC the call store owns
// it. An attach is always subordinate to that ownership and is never a start.
type projectCall struct {
	primary    bool
	policy     livePolicy
	realtime   *realtimeSelection
	model      string
	delegation *delegationModel
}

func (h *Handler) bindProject(call *liveCall) {
	m := h.manager
	lease, model := call.lease, call.project.model
	call.allowBackend = func(backend string) bool {
		return m.ProjectMediaAllowed(lease.Context(), lease, model, backend)
	}
}

func (call *liveCall) allows(data []byte) bool {
	p := call.project
	if p == nil {
		return false
	}
	if p.realtime != nil {
		return p.realtime.allows(data, nil)
	}
	return p.policy.allowsCommand(data, p.delegation.current(), call.allowBackend)
}

type controlEvidence struct {
	until     time.Time
	available bool
}
type projectControlCache struct {
	mu      sync.Mutex
	entries map[string]controlEvidence
}

// Avoid trial calls on unknown gateways. A successful manual attach proves
// that the selected credential instance supports automatic control.
func (s *projectControlCache) supports(a *auth.Auth) bool {
	s.mu.Lock()
	item, ok := s.entries[a.RuntimeInstanceID()]
	s.mu.Unlock()
	if ok && time.Now().Before(item.until) {
		return item.available
	}
	u, err := url.Parse(a.Attributes["base_url"])
	if err != nil || u.Scheme != "https" {
		return false
	}
	host := strings.ToLower(u.Hostname())
	label, region := strings.CutSuffix(host, ".api.openai.com")
	return host == "api.openai.com" || region && label != "" && !strings.Contains(label, ".")
}
func (s *projectControlCache) remember(a *auth.Auth, available bool) {
	id := a.RuntimeInstanceID()
	if id == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		s.entries = make(map[string]controlEvidence)
	}
	if len(s.entries) >= maxStoredCalls {
		for key, item := range s.entries {
			if time.Now().After(item.until) {
				delete(s.entries, key)
			}
		}
		if len(s.entries) >= maxStoredCalls {
			return
		}
	}
	s.entries[id] = controlEvidence{until: time.Now().Add(15 * time.Minute), available: available}
}

func (h *Handler) liveControlTarget(lease *auth.CodexLiveLease, id, proxy string) controlTarget {
	return controlTarget{lease: lease, projectDial: func(ctx context.Context) (*controlLink, int) {
		selected := lease.CloneAuth()
		base, ok := liveSessionURL(selected.Attributes["base_url"])
		if !ok || !callIDPattern.MatchString(id) {
			return nil, 400
		}
		conn, err := h.dialProjectAt(ctx, proxy, lease, selected, base+"/"+id+"/attach")
		if err != nil {
			if err.status == 404 || err.status == 405 || err.status == 501 {
				h.projectControl.remember(selected, false)
			}
			return nil, err.status
		}
		h.projectControl.remember(selected, true)
		// A sideband begins with replay or silence. It need not send a greeting.
		return &controlLink{conn: conn}, http.StatusSwitchingProtocols
	}}
}

// HandleProjectAttach authorizes the caller and the exact installed project.
// Neither the path nor the handshake can supply an endpoint or API key.
func (h *Handler) HandleProjectAttach(c *gin.Context) {
	runtime, admission, owner := h.beginProjectSession(c)
	if admission == nil {
		return
	}
	defer admission.close()
	id := c.Param("session_id")
	fail := func(status int, code, message string) { liveSessionError(c, admission.ctx, status, code, message) }
	if !validRealtimeHandshake(c.Request) || !websocket.IsWebSocketUpgrade(c.Request) || c.Request.URL.RawQuery != "" || c.Request.URL.ForceQuery || !callIDPattern.MatchString(id) {
		fail(400, "invalid_live_request", "Expected a Live sideband WebSocket with an existing session ID")
		return
	}
	ctx, finish := runtime.base.GetContextWithCancel(h, c, c.Request.Context())
	defer finish()
	call, release, failure := h.claimProject(c, ctx, id, owner)
	if failure != nil {
		fail(failure.status, failure.code, failure.message)
		return
	}
	defer release()
	h.serveProjectControl(c, ctx, runtime, admission, call, h.liveControlTarget(call.lease, id, runtime.mediaProxyURL))
}
func (h *Handler) projectCallAllowed(c *gin.Context, ctx context.Context, call *liveCall) bool {
	selected := call.lease.CloneAuth()
	return call.project != nil && handlers.ExecutionProviderAllowedForGin(c, selected.ExecutionProvider()) && h.manager.ClientAPIKeyAllowsCredential(ctx, selected) && h.manager.ProjectMediaAllowed(ctx, call.lease, call.project.model, call.project.delegation.current())
}

func (h *Handler) serveProjectControl(c *gin.Context, ctx context.Context, runtime *handlerRuntime, admission *liveAdmission, call *liveCall, target controlTarget) {
	fail := func(status int, code, message string) { liveSessionError(c, admission.ctx, status, code, message) }
	if !h.projectCallAllowed(c, ctx, call) {
		fail(403, "project_not_allowed", "Project access is no longer available")
		return
	}
	if call.usage.upstreamClosed() {
		fail(404, "live_session_not_found", "Live session has ended")
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(call.lease.Context(), cancel)
	defer stop()
	if call.control != nil {
		req := &liveRequest{handlerRuntime: runtime, ctx: ctx, admission: admission, stopSetup: func() bool { return false }}
		if call.control.serve(c, req, ctx, call) {
			return
		}
	}
	dialCtx, stopDial := context.WithCancel(ctx)
	stopAdmission := context.AfterFunc(admission.ctx, stopDial)
	link, status := target.open(dialCtx, false)
	stopAdmission()
	stopDial()
	if link == nil {
		fail(status, "live_attach_failed", "Live sideband unavailable")
		return
	}
	defer closeRealtimeSocket(link.conn)
	if admission.commitWith(func() error { return context.Cause(call.lease.Context()) }) != nil {
		return
	}
	upgrader := websocket.Upgrader{}
	peer, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		return
	}
	defer closeRealtimeSocket(peer)
	call.usage.clientJoined()
	if call.usage.dataChannel || call.project.primary {
		call.usage.dual.Store(true)
		defer call.usage.dual.Store(false)
	}
	pipeProjectControl(ctx, peer, link.conn, call)
}

func pipeProjectControl(ctx context.Context, peer, upstream *websocket.Conn, call *liveCall) {
	ctx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(ctx, func() { closeRealtimeSocket(peer); closeRealtimeSocket(upstream) })
	done := make(chan struct{})
	go func() {
		defer close(done)
		cancel(readProjectCommands(peer, func(data []byte) error { return upstream.WriteMessage(websocket.TextMessage, data) }, call.allows))
	}()
	err := copyWebsocket(peer, upstream, nil, cancel, &realtimeCapture{usage: call.usage}, false)
	cancel(err)
	closeRealtimeSocket(peer)
	<-done
	stop()
}
