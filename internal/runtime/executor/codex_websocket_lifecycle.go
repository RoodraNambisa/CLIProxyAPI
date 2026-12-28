package executor

import (
	"errors"
	"strings"

	"github.com/gorilla/websocket"
	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

func (e *CodexWebsocketsExecutor) readUpstreamLoop(sess *codexWebsocketSession, conn *websocket.Conn) {
	if e == nil || sess == nil || conn == nil {
		return
	}
	for {
		extendCodexWebsocketReadDeadline(conn)
		msgType, payload, errRead := conn.ReadMessage()
		if errRead != nil || msgType == websocket.BinaryMessage {
			reason := "upstream_disconnected"
			if errRead == nil {
				errRead = codexWebsocketBinaryError(len(payload))
				reason = "unexpected_binary"
			}
			sess.connMu.Lock()
			if sess.terminated && helps.IsCodexWebsocketTransportLoss(errRead) {
				errRead = errCodexWebsocketSessionTerminated
			}
			current := sess.conn == conn
			if current {
				sess.activeMu.Lock()
				sess.terminalConn, sess.terminalErr = conn, errRead
				sess.activeMu.Unlock()
			}
			lost := current && sess.recoverTransport && helps.IsCodexWebsocketTransportLoss(errRead)
			sess.connMu.Unlock()

			invalidate := func() { e.invalidateUpstreamConn(sess, conn, reason, errRead) }
			if lost {
				// Fence queued input before the turn can report its error.
				invalidate()
				invalidate = nil
			}
			ch, done := sess.activeForConn(conn)
			if ch != nil {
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

func (e *CodexWebsocketsExecutor) invalidateUpstreamConn(sess *codexWebsocketSession, conn *websocket.Conn, reason string, err error) {
	e.invalidateUpstreamConnWithNotify(sess, conn, reason, err, true)
}

func (e *CodexWebsocketsExecutor) invalidateUpstreamConnWithoutDisconnectNotify(sess *codexWebsocketSession, conn *websocket.Conn, reason string, err error) {
	e.invalidateUpstreamConnWithNotify(sess, conn, reason, err, false)
}

func (e *CodexWebsocketsExecutor) invalidateUpstreamConnWithNotify(sess *codexWebsocketSession, conn *websocket.Conn, reason string, err error, notify bool) {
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
	if sess.recoverTransport && !sess.terminated {
		var replay *cliproxyexecutor.UpstreamWebsocketReplayRequiredError
		if reason == "send_error" && helps.CanRedialCodexWebsocket(err) {
			notify = false
		}
		if reason == "upstream_disconnected" && helps.IsCodexWebsocketTransportLoss(err) ||
			reason == "send_error" && (errors.As(err, &replay) || helps.IsCodexWebsocketTransportLoss(err)) {
			// Publish the loss before a new turn can observe a vacant session.
			sess.inputEpoch.Lost()
			notify = false
		}
	}
	sess.reconnectReason = cliproxyexecutor.ParseWSRecoveryReason(reason)
	sess.conn = nil
	sess.multiAgentResponse = helps.CodexMultiAgentResponsePolicy{}
	sess.usageTurns = nil
	sess.softwareIdentity = codexauth.SoftwareIdentity{}
	sess.managedStateUse = helps.CodexManagedStateUse{}
	sess.responseGuardHandshake = config.CodexResponseEvidence{}
	sess.managedStateRejected = false
	if sess.readerConn == conn {
		sess.readerConn = nil
	}
	sess.authID = ""
	sess.authInstanceID = ""
	sess.proxyBindingID = ""
	sess.proxyIdentity = ""
	sess.wsURL = ""
	bootstrapDisconnect := sess.bootstrapDisconnectGate
	logRedactor := sess.logRedactor
	sess.connMu.Unlock()

	logCodexWebsocketDisconnected(sessionID, authID, wsURL, reason, err, logRedactor)
	if notify {
		if bootstrapDisconnect != nil {
			bootstrapDisconnect.Notify(err)
		} else {
			sess.notifyUpstreamDisconnect(err)
		}
	}
	if errClose := conn.Close(); errClose != nil {
		log.Errorf("codex websockets executor: close websocket error: %v", errClose)
	}
}

func (e *CodexWebsocketsExecutor) CloseExecutionSession(sessionID string) {
	sessionID = strings.TrimSpace(sessionID)
	if e == nil {
		return
	}
	if sessionID == "" {
		return
	}
	if sessionID == cliproxyauth.CloseAllExecutionSessionsID {
		// A hot reload retires the wrapper, not the service-owned sockets.
		if !e.sharedSessions && e.store != nil {
			for _, sess := range e.store.detachAll(nil, false) {
				closeCodexWebsocketSession(sess, "executor_shutdown")
			}
		}
		return
	}

	store := e.store
	if store == nil {
		return
	}
	store.mu.Lock()
	sess := store.sessions[sessionID]
	delete(store.sessions, sessionID)
	store.mu.Unlock()

	e.closeExecutionSession(sess, "session_closed")
}

// CloseAuthExecutionSessions closes all websocket sessions using an auth ID.
func (e *CodexWebsocketsExecutor) CloseAuthExecutionSessions(authID string, reason string) {
	store := e.store
	if store == nil {
		return
	}
	closeCodexWebsocketSessionsForAuth(store, authID, "", reason)
}

// CloseAuthInstanceExecutionSessions closes websocket sessions using one runtime auth instance.
func (e *CodexWebsocketsExecutor) CloseAuthInstanceExecutionSessions(authID string, authInstanceID string, reason string) {
	store := e.store
	if store == nil {
		return
	}
	closeCodexWebsocketSessionsForAuth(store, authID, authInstanceID, reason)
}

func (e *CodexWebsocketsExecutor) closeExecutionSession(sess *codexWebsocketSession, reason string) {
	closeCodexWebsocketSession(sess, reason)
}

func closeCodexWebsocketSession(sess *codexWebsocketSession, reason string) {
	if sess == nil {
		return
	}
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "session_closed"
	}

	sess.connMu.Lock()
	conn := sess.conn
	authID := sess.authID
	wsURL := sess.wsURL
	sess.conn = nil
	sess.multiAgentResponse = helps.CodexMultiAgentResponsePolicy{}
	sess.usageTurns = nil
	sess.softwareIdentity = codexauth.SoftwareIdentity{}
	if !sess.terminated {
		sess.terminated = true
		sess.dialGeneration++
	}
	sess.pendingAuthID = ""
	sess.pendingAuthInstanceID = ""
	sess.pendingProxyBindingID = ""
	sess.pendingProxyIdentity = ""
	if sess.readerConn == conn {
		sess.readerConn = nil
	}
	sessionID := sess.sessionID
	logRedactor := sess.logRedactor
	sess.connMu.Unlock()

	if conn == nil {
		return
	}
	logCodexWebsocketDisconnected(sessionID, authID, wsURL, reason, nil, logRedactor)
	if errClose := conn.Close(); errClose != nil {
		log.Errorf("codex websockets executor: close websocket error: %v", errClose)
	}
}

func logCodexWebsocketConnected(sessionID string, authID string, wsURL string, redactors ...*util.PromptCacheLogRedactor) {
	if !log.IsLevelEnabled(log.InfoLevel) {
		return
	}
	var redactor *util.PromptCacheLogRedactor
	if len(redactors) > 0 {
		redactor = redactors[0]
	}
	log.Infof("codex websockets: upstream connected session=%s auth=%s url=%s", helps.CodexWebsocketSessionLogID(sessionID), redactor.Redact(strings.TrimSpace(authID)), redactor.Redact(strings.TrimSpace(wsURL)))
}

func logCodexWebsocketDisconnected(sessionID string, authID string, wsURL string, reason string, err error, redactors ...*util.PromptCacheLogRedactor) {
	if !log.IsLevelEnabled(log.InfoLevel) {
		return
	}
	var redactor *util.PromptCacheLogRedactor
	if len(redactors) > 0 {
		redactor = redactors[0]
	}
	sessionID = helps.CodexWebsocketSessionLogID(sessionID)
	authID = redactor.Redact(strings.TrimSpace(authID))
	wsURL = redactor.Redact(strings.TrimSpace(wsURL))
	reason = redactor.Redact(strings.TrimSpace(reason))
	if err != nil {
		log.Infof("codex websockets: upstream disconnected session=%s auth=%s url=%s reason=%s err=%s", sessionID, authID, wsURL, reason, helps.CodexWebsocketLogError(err, redactor))
		return
	}
	log.Infof("codex websockets: upstream disconnected session=%s auth=%s url=%s reason=%s", sessionID, authID, wsURL, reason)
}

func closeCodexWebsocketSessionsForAuth(store *codexWebsocketSessionStore, authID string, authInstanceID string, reason string) {
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	authInstanceID = strings.TrimSpace(authInstanceID)
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "auth_removed"
	}

	if store == nil {
		return
	}

	type sessionItem struct {
		sessionID string
		sess      *codexWebsocketSession
	}

	store.mu.Lock()
	items := make([]sessionItem, 0, len(store.sessions))
	for sessionID, sess := range store.sessions {
		items = append(items, sessionItem{sessionID: sessionID, sess: sess})
	}
	store.mu.Unlock()

	toClose := make([]*codexWebsocketSession, 0)
	for i := range items {
		store.mu.Lock()
		current, ok := store.sessions[items[i].sessionID]
		if !ok || current == nil || current != items[i].sess {
			store.mu.Unlock()
			continue
		}
		current.connMu.Lock()
		activeMatch := strings.TrimSpace(current.authID) == authID && (authInstanceID == "" || strings.TrimSpace(current.authInstanceID) == authInstanceID)
		pendingMatch := strings.TrimSpace(current.pendingAuthID) == authID && (authInstanceID == "" || strings.TrimSpace(current.pendingAuthInstanceID) == authInstanceID)
		if !activeMatch && !pendingMatch {
			current.connMu.Unlock()
			store.mu.Unlock()
			continue
		}
		current.terminated = true
		current.dialGeneration++
		current.pendingAuthID = ""
		current.pendingAuthInstanceID = ""
		current.pendingProxyBindingID = ""
		current.pendingProxyIdentity = ""
		delete(store.sessions, items[i].sessionID)
		current.connMu.Unlock()
		store.mu.Unlock()
		toClose = append(toClose, current)
	}

	for i := range toClose {
		closeCodexWebsocketSession(toClose[i], reason)
	}
}

// releaseForHTTP retires only the idle transport, not its downstream
// subscription. The next native attempt can bind a fresh connection. Do not
// create a session for HTTP-only callers or interrupt an in-flight exchange.
func (e *CodexWebsocketsExecutor) releaseForHTTP(id string) {
	if e == nil || e.store == nil || id == "" {
		return
	}
	e.store.mu.Lock()
	sess := e.store.sessions[id]
	e.store.mu.Unlock()
	if sess == nil {
		return
	}
	sess.reqMu.Lock()
	defer sess.reqMu.Unlock()
	e.clearIdleForHTTP(sess)
}

// The caller serializes this change with the previous websocket exchange.
func (e *CodexWebsocketsExecutor) clearIdleForHTTP(sess *codexWebsocketSession) {
	if sess == nil {
		return
	}
	sess.connMu.Lock()
	conn := sess.conn
	sess.connMu.Unlock()
	sess.instructionChain = helps.CodexInstructionChain{}
	if conn != nil {
		e.invalidateUpstreamConnWithoutDisconnectNotify(sess, conn, "http_fallback", nil)
	}
}
