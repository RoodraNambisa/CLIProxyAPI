package live

import (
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
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

const (
	controlHandshakeTimeout = 6 * time.Second
	controlRetryDelay       = 250 * time.Millisecond
	controlReleaseTimeout   = 5 * time.Second
	maxControlGreeting      = 32 << 10
)

type controlTarget struct {
	projectDial func(context.Context) (*controlLink, int)
	lease       *auth.CodexLiveLease
	url         string
	headers     http.Header
}

type controlLink struct {
	writer   sync.Mutex
	conn     *websocket.Conn
	greeting []byte
}

// Called only after reserving a unique upstream call ID and before delivering
// its SDP. The client cannot switch peers once it starts using that answer.
func (s *nativeCallSetup) chooseControl(c *gin.Context, r *liveRequest, headers http.Header) bool {
	target := controlTarget{lease: s.lease, url: strings.TrimRight(s.handler.websocketBaseURL, "/") + "/live/" + s.allocatedID, headers: make(http.Header)}
	// Keep only protocol metadata. The lease supplies the credential on every dial.
	for _, key := range []string{"OpenAI-Alpha", "Originator", "Version", "User-Agent", "Chatgpt-Account-Id", "Voice-Session-Id", "X-Session-Id", "Session-Id", "Session_id", "Thread-Id", "X-Codex-Turn-Metadata"} {
		if value := headers.Get(key); value != "" {
			target.headers.Set(key, strings.Clone(value))
		}
	}
	link, status := target.open(r.ctx, true)
	if link != nil {
		s.control = newAutoControl(target, link)
		return true
	}
	if r.active() != nil || s.lease.Context().Err() != nil || controlDenied(status) {
		r.fail(c, nil, s.lease, status, "Realtime control connection is unavailable", "api_error", "realtime_sideband_unavailable", nil, nil)
		return false
	}

	// A second offer is safe only after confirmed cleanup. A timeout, missing
	// endpoint or ambiguous response does not prove the old session was released.
	id := s.allocatedID
	s.allocatedID = "" // This path owns cleanup, including on failure.
	ctx, cancel := context.WithTimeout(s.handler.root, controlReleaseTimeout)
	code, _, _, err := s.handler.hangupCall(ctx, s.lease, id, nil, nil)
	cancel()
	if err != nil || (code != http.StatusOK && code != http.StatusNoContent) {
		r.fail(c, err, s.lease, http.StatusBadGateway, "Could not confirm closure of the direct call; relay was not started", "api_error", "realtime_cleanup_unconfirmed", nil, nil)
		return false
	}
	if err := r.active(); err != nil || s.lease.Context().Err() != nil {
		r.fail(c, err, s.lease, http.StatusServiceUnavailable, "Realtime setup cancelled", "server_error", "realtime_setup_unavailable", nil, nil)
		return false
	}
	s.relay = true
	s.fallback = "control_unavailable"
	return true
}

func controlDenied(status int) bool {
	return status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusTooManyRequests
}

// Retry only the attach handshake, never a failed offer or a policy denial.
func (t controlTarget) open(ctx context.Context, initial bool) (*controlLink, int) {
	for attempt := 0; ; attempt++ {
		link, status := t.dial(ctx, initial)
		if link != nil || attempt >= 1 || controlDenied(status) || status == http.StatusBadRequest || status == http.StatusNotImplemented {
			return link, status
		}
		select {
		case <-ctx.Done():
			return nil, http.StatusServiceUnavailable
		case <-t.lease.Context().Done():
			return nil, http.StatusServiceUnavailable
		case <-time.After(controlRetryDelay):
		}
	}
}

func (t controlTarget) dial(ctx context.Context, initial bool) (*controlLink, int) {
	ctx, cancel := context.WithTimeout(ctx, controlHandshakeTimeout)
	defer cancel()
	if t.projectDial != nil {
		return t.projectDial(ctx)
	}
	conn, response, err := t.lease.DialSessionWebsocket(ctx, t.url, t.headers, nil)
	closeRealtimeResponse(response)
	if err != nil {
		status := realtimeErrorStatus(err, http.StatusBadGateway)
		if response != nil && response.StatusCode >= 400 && response.StatusCode <= 599 {
			status = response.StatusCode
		}
		return nil, status
	}
	link := &controlLink{conn: conn}
	if initial {
		// An upgrade alone does not establish control. Only the first attachment
		// receives session.started. A rejoin can start with a normal usage event.
		stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
		retire := context.AfterFunc(t.lease.Context(), func() { _ = conn.Close() })
		link.greeting = controlGreeting(conn)
		stop()
		retire()
		if len(link.greeting) == 0 || ctx.Err() != nil || t.lease.Context().Err() != nil {
			_ = conn.Close()
			return nil, http.StatusBadGateway
		}
	}
	return link, http.StatusSwitchingProtocols
}

func controlGreeting(conn *websocket.Conn) []byte {
	kind, reader, err := conn.NextReader()
	if err != nil || kind != websocket.TextMessage {
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(reader, maxControlGreeting+1))
	if err != nil || len(raw) > maxControlGreeting || !json.Valid(raw) || gjson.GetBytes(raw, "type").Str != "session.started" {
		return nil
	}
	return raw
}

var errControlUnavailable = errors.New("realtime control connection unavailable")
