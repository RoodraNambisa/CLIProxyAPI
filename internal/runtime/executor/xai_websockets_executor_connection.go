package executor

import (
	"compress/flate"
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func (e *XAIWebsocketsExecutor) prepareResponsesWebsocketRequest(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*xaiPreparedRequest, error) {
	baseURL, err := helps.XAIModelAPIOnlyBaseURL(auth, e.cfg, req.Model)
	if err != nil {
		return nil, statusErr{code: http.StatusBadRequest, msg: err.Error()}
	}
	prepared, err := e.prepareResponsesRequestTo(ctx, auth, req, opts, true, sdktranslator.FormatCodex, baseURL)
	if err != nil {
		return nil, err
	}
	if previousResponseID := strings.TrimSpace(gjson.GetBytes(req.Payload, "previous_response_id").String()); previousResponseID != "" {
		prepared.body, _ = sjson.SetBytes(prepared.body, "previous_response_id", previousResponseID)
	}
	return prepared, nil
}

func (e *XAIWebsocketsExecutor) dialXAIWebsocket(ctx context.Context, auth *cliproxyauth.Auth, wsURL string, headers http.Header) (*websocket.Conn, *http.Response, *helps.XAITransmission, error) {
	dialer := newProxyAwareWebsocketDialer(ctx, e.cfg, auth)
	dialer.HandshakeTimeout = codexResponsesWebsocketHandshakeTO
	// An unset option preserves legacy negotiation with uncompressed writes.
	writeCompression := false
	if e.cfg != nil && e.cfg.Codex.WebsocketCompression != nil {
		writeCompression = *e.cfg.Codex.WebsocketCompression
		dialer.EnableCompression = writeCompression
	}
	if ctx == nil {
		ctx = context.Background()
	}
	handshake := helps.CaptureXAIWebsocketHandshake(ctx, wsURL, headers, auth, e.cfg)
	conn, resp, err := dialer.DialContext(ctx, wsURL, headers)
	if resp != nil {
		helps.CompleteXAITransmission(ctx, handshake, resp.StatusCode)
		if handshake != nil {
			handshake.Status = resp.StatusCode
		}
	}
	helps.ObserveUpstreamWebsocketDial(ctx, resp, err)
	if conn != nil {
		conn.EnableWriteCompression(writeCompression)
		if writeCompression {
			// Avoid the fast flate path's tail validation issues on large frames.
			if errLevel := conn.SetCompressionLevel(flate.DefaultCompression); errLevel != nil {
				conn.EnableWriteCompression(false)
				log.WithError(errLevel).Warn("xai websockets executor: disabled write compression")
			}
		}
	}
	return conn, resp, handshake, err
}

func (e *XAIWebsocketsExecutor) getOrCreateSession(sessionID string) *codexWebsocketSession {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" || e == nil {
		return nil
	}
	store, _ := e.sessionStores()
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.sessions == nil {
		store.sessions = make(map[string]*codexWebsocketSession)
	}
	if sess, ok := store.sessions[sessionID]; ok && sess != nil {
		return sess
	}
	sess := &codexWebsocketSession{
		sessionID:            sessionID,
		upstreamDisconnectCh: make(chan error, 1),
	}
	store.sessions[sessionID] = sess
	return sess
}

func (e *XAIWebsocketsExecutor) UpstreamDisconnectChan(sessionID string) <-chan error {
	sess := e.getOrCreateSession(sessionID)
	if sess == nil {
		return nil
	}
	return sess.upstreamDisconnectCh
}

func (e *XAIWebsocketsExecutor) ensureUpstreamConn(ctx context.Context, auth *cliproxyauth.Auth, sess *codexWebsocketSession, authID string, wsURL string, headers http.Header) (*websocket.Conn, *http.Response, error) {
	if !xaiAuthExecutionCurrent(auth) {
		return nil, nil, errXAIWebsocketSessionTerminated
	}
	if sess == nil {
		if cliproxyexecutor.RequiredUpstreamWebsocket(ctx) {
			return nil, nil, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
		}
		conn, resp, _, errDial := e.dialXAIWebsocket(ctx, auth, wsURL, headers)
		if errDial != nil || xaiAuthExecutionCurrent(auth) {
			return conn, resp, errDial
		}
		if conn != nil {
			if errClose := conn.Close(); errClose != nil {
				log.Errorf("xai websockets executor: close websocket error: %v", errClose)
			}
		}
		closeHTTPResponseBody(resp, "xai websockets executor: close stale handshake response body error")
		return nil, nil, errXAIWebsocketSessionTerminated
	}

	sess.connMu.Lock()
	if sess.terminated || !xaiAuthExecutionCurrent(auth) {
		sess.connMu.Unlock()
		return nil, nil, errXAIWebsocketSessionTerminated
	}
	conn := sess.conn
	readerConn := sess.readerConn
	currentAuthID := sess.authID
	currentAuthInstanceID := sess.authInstanceID
	currentProxyBindingID := sess.proxyBindingID
	currentProxyIdentity := sess.proxyIdentity
	currentWSURL := sess.wsURL
	currentHeaderDigest := sess.xaiHeaderDigest
	currentHandshake := sess.xaiHandshake
	sess.connMu.Unlock()
	requestedAuthID := strings.TrimSpace(authID)
	requestedAuthInstanceID := auth.RuntimeInstanceID()
	requestedProxyBindingID := auth.EffectiveProxyBindingID()
	requestedProxyIdentity := websocketProxyIdentity(e.cfg, auth)
	requestedWSURL := strings.TrimSpace(wsURL)
	requestedHeaderDigest := helps.XAIWebsocketHeaderDigest(headers)
	targetChanged := strings.TrimSpace(currentAuthID) != requestedAuthID || strings.TrimSpace(currentAuthInstanceID) != requestedAuthInstanceID ||
		strings.TrimSpace(currentProxyBindingID) != requestedProxyBindingID || strings.TrimSpace(currentProxyIdentity) != requestedProxyIdentity ||
		strings.TrimSpace(currentWSURL) != requestedWSURL
	if cliproxyexecutor.RequiredUpstreamWebsocket(ctx) && (conn == nil || targetChanged || currentHeaderDigest != requestedHeaderDigest) {
		return nil, nil, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
	}
	if conn != nil && currentHeaderDigest != requestedHeaderDigest {
		e.invalidateUpstreamConnWithoutDisconnectNotify(sess, conn, "headers_changed", nil)
		conn, readerConn = nil, nil
	}
	if conn != nil && targetChanged {
		e.invalidateUpstreamConnWithoutDisconnectNotify(sess, conn, "auth_changed", nil)
		conn = nil
		readerConn = nil
	}
	if conn != nil {
		helps.EmitXAIWebsocketReuse(ctx, currentHandshake)
		if readerConn != conn {
			sess.connMu.Lock()
			sess.readerConn = conn
			sess.connMu.Unlock()
			configureXAIWebsocketConn(sess, conn)
			go e.readUpstreamLoop(sess, conn)
		}
		return conn, nil, nil
	}

	sess.connMu.Lock()
	if sess.terminated || !xaiAuthExecutionCurrent(auth) {
		sess.connMu.Unlock()
		return nil, nil, errXAIWebsocketSessionTerminated
	}
	if sess.conn != nil {
		previous := sess.conn
		handshake := sess.xaiHandshake
		sess.connMu.Unlock()
		helps.EmitXAIWebsocketReuse(ctx, handshake)
		return previous, nil, nil
	}
	sess.dialGeneration++
	dialGeneration := sess.dialGeneration
	sess.pendingAuthID = requestedAuthID
	sess.pendingAuthInstanceID = requestedAuthInstanceID
	sess.pendingProxyBindingID = requestedProxyBindingID
	sess.pendingProxyIdentity = requestedProxyIdentity
	sess.connMu.Unlock()

	conn, resp, handshake, errDial := e.dialXAIWebsocket(ctx, auth, wsURL, headers)
	if errDial != nil {
		clearXAIPendingWebsocketDial(sess, dialGeneration)
		return nil, resp, errDial
	}

	sess.connMu.Lock()
	if sess.terminated || !xaiAuthExecutionCurrent(auth) || sess.dialGeneration != dialGeneration || sess.pendingAuthID != requestedAuthID || sess.pendingAuthInstanceID != requestedAuthInstanceID || sess.pendingProxyBindingID != requestedProxyBindingID || sess.pendingProxyIdentity != requestedProxyIdentity {
		sess.connMu.Unlock()
		if errClose := conn.Close(); errClose != nil {
			log.Errorf("xai websockets executor: close websocket error: %v", errClose)
		}
		closeHTTPResponseBody(resp, "xai websockets executor: close terminated handshake response body error")
		return nil, nil, errXAIWebsocketSessionTerminated
	}
	if sess.conn != nil {
		previous := sess.conn
		sess.pendingAuthID = ""
		sess.pendingAuthInstanceID = ""
		sess.pendingProxyBindingID = ""
		sess.pendingProxyIdentity = ""
		previousHandshake := sess.xaiHandshake
		sess.connMu.Unlock()
		closeHTTPResponseBody(resp, "xai websockets executor: close unused handshake response body")
		if errClose := conn.Close(); errClose != nil {
			log.Errorf("xai websockets executor: close websocket error: %v", errClose)
		}
		helps.EmitXAIWebsocketReuse(ctx, previousHandshake)
		return previous, nil, nil
	}
	sess.conn = conn
	sess.wsURL = wsURL
	sess.xaiHeaderDigest = requestedHeaderDigest
	sess.xaiHandshake = handshake
	sess.authID = authID
	sess.authInstanceID = requestedAuthInstanceID
	sess.proxyBindingID = requestedProxyBindingID
	sess.proxyIdentity = requestedProxyIdentity
	sess.pendingAuthID = ""
	sess.pendingAuthInstanceID = ""
	sess.pendingProxyBindingID = ""
	sess.pendingProxyIdentity = ""
	sess.readerConn = conn
	sess.connMu.Unlock()

	configureXAIWebsocketConn(sess, conn)
	go e.readUpstreamLoop(sess, conn)
	logXAIWebsocketConnected(sess.sessionID, authID, wsURL)
	return conn, resp, nil
}

func clearXAIPendingWebsocketDial(sess *codexWebsocketSession, generation uint64) {
	if sess == nil || generation == 0 {
		return
	}
	sess.connMu.Lock()
	if sess.dialGeneration == generation {
		sess.pendingAuthID = ""
		sess.pendingAuthInstanceID = ""
		sess.pendingProxyBindingID = ""
		sess.pendingProxyIdentity = ""
	}
	sess.connMu.Unlock()
}

func xaiWebsocketConversationIdentityChanged(sess *codexWebsocketSession, authID, authInstanceID, wsURL string) bool {
	if sess == nil {
		return false
	}
	sess.connMu.Lock()
	currentAuthID := strings.TrimSpace(sess.authID)
	currentAuthInstanceID := strings.TrimSpace(sess.authInstanceID)
	currentWSURL := strings.TrimSpace(sess.wsURL)
	sess.connMu.Unlock()
	authID = strings.TrimSpace(authID)
	authInstanceID = strings.TrimSpace(authInstanceID)
	wsURL = strings.TrimSpace(wsURL)
	return currentAuthID != "" && currentAuthID != authID || currentAuthInstanceID != "" && currentAuthInstanceID != authInstanceID || currentWSURL != "" && currentWSURL != wsURL
}

func configureXAIWebsocketConn(sess *codexWebsocketSession, conn *websocket.Conn) {
	if sess == nil || conn == nil {
		return
	}
	sess.activeMu.Lock()
	sess.terminalConn, sess.terminalErr = nil, nil
	sess.activeMu.Unlock()
	conn.SetPingHandler(func(appData string) error {
		// WriteControl may run concurrently with payload writes. Holding writeMu
		// here starves pongs while a large request is being transmitted.
		return conn.WriteControl(websocket.PongMessage, []byte(appData), time.Time{})
	})
}

func readXAIWebsocketMessage(ctx context.Context, sess *codexWebsocketSession, conn *websocket.Conn, readCh chan codexWebsocketRead) (int, []byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if sess == nil {
		if conn == nil {
			return 0, nil, fmt.Errorf("xai websockets executor: websocket conn is nil")
		}
		msgType, payload, errRead := conn.ReadMessage()
		return msgType, payload, errRead
	}
	if conn == nil {
		return 0, nil, fmt.Errorf("xai websockets executor: websocket conn is nil")
	}
	if readCh == nil {
		return 0, nil, fmt.Errorf("xai websockets executor: session read channel is nil")
	}
	for {
		select {
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		case ev, ok := <-readCh:
			if !ok {
				return 0, nil, fmt.Errorf("xai websockets executor: session read channel closed")
			}
			if ev.conn != conn {
				continue
			}
			if ev.err != nil {
				return 0, nil, ev.err
			}
			return ev.msgType, ev.payload, nil
		}
	}
}

func (e *XAIWebsocketsExecutor) readUpstreamLoop(sess *codexWebsocketSession, conn *websocket.Conn) {
	if e == nil || sess == nil || conn == nil {
		return
	}
	for {
		msgType, payload, errRead := conn.ReadMessage()
		if errRead != nil || msgType == websocket.BinaryMessage {
			reason := "upstream_disconnected"
			if errRead == nil {
				reason = "unexpected_binary"
				errRead = fmt.Errorf("xai websockets executor: unexpected binary message")
			}
			sess.connMu.Lock()
			if sess.conn == conn {
				sess.activeMu.Lock()
				sess.terminalConn, sess.terminalErr = conn, errRead
				sess.activeMu.Unlock()
			}
			sess.connMu.Unlock()
			invalidate := func() { e.invalidateUpstreamConn(sess, conn, reason, errRead) }
			if ch, done := sess.activeForConn(conn); ch != nil {
				if helps.SendTerminalWebsocketRead(ch, done, codexWebsocketRead{conn: conn, err: errRead}, invalidate) {
					invalidate = nil
				}
				if sess.clearActiveForConn(ch, conn) {
					close(ch)
				}
			}
			if invalidate != nil {
				invalidate()
			}
			return
		}
		if msgType != websocket.TextMessage {
			continue
		}
		ch, done := sess.activeForConn(conn)
		if ch == nil {
			continue
		}
		select {
		case ch <- codexWebsocketRead{conn: conn, msgType: msgType, payload: payload}:
		case <-done:
		}
	}
}

func (e *XAIWebsocketsExecutor) invalidateUpstreamConn(sess *codexWebsocketSession, conn *websocket.Conn, reason string, err error) {
	e.invalidateUpstreamConnWithNotify(sess, conn, reason, err, true)
}

func (e *XAIWebsocketsExecutor) invalidateUpstreamConnWithoutDisconnectNotify(sess *codexWebsocketSession, conn *websocket.Conn, reason string, err error) {
	e.invalidateUpstreamConnWithNotify(sess, conn, reason, err, false)
}

func (e *XAIWebsocketsExecutor) invalidateUpstreamConnWithNotify(sess *codexWebsocketSession, conn *websocket.Conn, reason string, err error, notify bool) {
	if sess == nil || conn == nil {
		return
	}

	sess.connMu.Lock()
	current := sess.conn
	authID := sess.authID
	wsURL := sess.wsURL
	sessionID := sess.sessionID
	if current == nil || current != conn {
		sess.connMu.Unlock()
		return
	}
	sess.conn = nil
	if sess.readerConn == conn {
		sess.readerConn = nil
	}
	sess.connMu.Unlock()

	logXAIWebsocketDisconnected(sessionID, authID, wsURL, reason, err)
	if notify {
		sess.notifyUpstreamDisconnect(err)
	}
	if errClose := conn.Close(); errClose != nil {
		log.Errorf("xai websockets executor: close websocket error: %v", errClose)
	}
}
