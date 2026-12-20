package executor

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func (e *XAIWebsocketsExecutor) CloseExecutionSession(sessionID string) {
	sessionID = strings.TrimSpace(sessionID)
	if e == nil || sessionID == "" {
		return
	}
	store, idStore := e.sessionStores()
	if sessionID == cliproxyauth.CloseAllExecutionSessionsID {
		store.mu.Lock()
		idStore.mu.Lock()
		sessions := store.sessions
		store.sessions = nil
		for id := range idStore.sessions {
			idStore.removeLocked(id)
		}
		idStore.mu.Unlock()
		store.mu.Unlock()
		for _, sess := range sessions {
			closeXAIWebsocketSession(sess, "executor_shutdown")
		}
		return
	}

	sess := detachXAIWebsocketSession(store, idStore, sessionID)

	e.closeExecutionSession(sess, "session_closed")
}

// CloseAuthExecutionSessions closes all xAI websocket sessions using one auth.
func (e *XAIWebsocketsExecutor) CloseAuthExecutionSessions(authID string, reason string) {
	e.closeAuthExecutionSessions(authID, "", reason)
}

// CloseAuthInstanceExecutionSessions closes xAI websocket sessions for one auth runtime instance.
func (e *XAIWebsocketsExecutor) CloseAuthInstanceExecutionSessions(authID string, authInstanceID string, reason string) {
	e.closeAuthExecutionSessions(authID, authInstanceID, reason)
}

func (e *XAIWebsocketsExecutor) closeAuthExecutionSessions(authID string, authInstanceID string, reason string) {
	if e == nil {
		return
	}
	store, idStore := e.sessionStores()
	closeXAIWebsocketSessionsForAuth(store, idStore, authID, authInstanceID, reason)
}

func (e *XAIWebsocketsExecutor) closeExecutionSession(sess *codexWebsocketSession, reason string) {
	closeXAIWebsocketSession(sess, reason)
}

func closeXAIWebsocketSession(sess *codexWebsocketSession, reason string) {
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
	sess.connMu.Unlock()

	if conn == nil {
		return
	}
	logXAIWebsocketDisconnected(sessionID, authID, wsURL, reason, nil)
	if errClose := conn.Close(); errClose != nil {
		log.Errorf("xai websockets executor: close websocket error: %v", errClose)
	}
}

func buildXAIWebsocketRequestBody(body []byte) []byte {
	if len(body) == 0 {
		return nil
	}
	wsReqBody := bytes.Clone(body)
	wsReqBody, _ = sjson.SetBytes(wsReqBody, "type", "response.create")
	wsReqBody, _ = sjson.DeleteBytes(wsReqBody, "stream")
	wsReqBody, _ = sjson.DeleteBytes(wsReqBody, "stream_options")
	wsReqBody, _ = sjson.DeleteBytes(wsReqBody, "background")
	wsReqBody, _ = sjson.SetBytes(wsReqBody, "store", true)
	if strings.TrimSpace(gjson.GetBytes(wsReqBody, "previous_response_id").String()) != "" {
		wsReqBody, _ = sjson.DeleteBytes(wsReqBody, "instructions")
	}
	return wsReqBody
}

func buildXAIResponsesWebsocketURL(httpURL string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(httpURL))
	if err != nil {
		return "", err
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http":
		parsed.Scheme = "ws"
	case "https":
		parsed.Scheme = "wss"
	case "ws", "wss":
	default:
		return "", fmt.Errorf("xai websockets executor: unsupported responses websocket URL scheme %q", parsed.Scheme)
	}
	if strings.TrimSpace(parsed.Host) == "" {
		return "", fmt.Errorf("xai websockets executor: responses websocket URL host is empty")
	}
	return parsed.String(), nil
}

func applyXAIWebsocketHeaders(headers http.Header, auth *cliproxyauth.Auth, token string, sessionID string, configs ...*config.Config) http.Header {
	return applyXAIWebsocketRequestHeaders(context.Background(), "", headers, auth, token, sessionID, configs...)
}

func applyXAIWebsocketRequestHeaders(ctx context.Context, address string, headers http.Header, auth *cliproxyauth.Auth, token string, sessionID string, configs ...*config.Config) http.Header {
	if headers == nil {
		headers = http.Header{}
	}
	headers.Set("Content-Type", "application/json")
	if strings.TrimSpace(token) != "" {
		headers.Set("Authorization", "Bearer "+token)
	}
	if sessionID != "" {
		headers.Set("x-grok-conv-id", sessionID)
	}
	var cfg *config.Config
	if len(configs) > 0 {
		cfg = configs[0]
	}
	req := (&http.Request{Header: headers}).WithContext(ctx)
	if address != "" {
		req.URL, _ = url.Parse(address)
	}
	helps.ApplyXAIResourceHeaders(req, auth, cfg)
	return headers
}

func logXAIWebsocketConnected(sessionID string, authID string, wsURL string) {
	log.Infof("xai websockets: upstream connected session_digest=%s auth=%s url=%s", helps.XAIIdentityDigest(sessionID), strings.TrimSpace(authID), strings.TrimSpace(wsURL))
}

func logXAIWebsocketRequest(ctx context.Context, sessionID string, authID string, wsURL string, payload []byte) {
	if len(payload) == 0 {
		helps.LogWithRequestID(ctx).Infof("xai websockets: upstream request sent session_digest=%s auth=%s url=%s", helps.XAIIdentityDigest(sessionID), strings.TrimSpace(authID), strings.TrimSpace(wsURL))
		return
	}
	generateValue := "default"
	if generate := gjson.GetBytes(payload, "generate"); generate.Exists() {
		generateValue = strings.TrimSpace(generate.Raw)
	}
	helps.LogWithRequestID(ctx).Infof(
		"xai websockets: upstream request sent session_digest=%s auth=%s url=%s event=%s previous_response_id=%s generate=%s input_items=%d",
		helps.XAIIdentityDigest(sessionID),
		strings.TrimSpace(authID),
		strings.TrimSpace(wsURL),
		strings.TrimSpace(gjson.GetBytes(payload, "type").String()),
		strings.TrimSpace(gjson.GetBytes(payload, "previous_response_id").String()),
		generateValue,
		len(gjson.GetBytes(payload, "input").Array()),
	)
}

func logXAIWebsocketWarmupCompleted(ctx context.Context, sessionID string, authID string, wsURL string, payload []byte) {
	helps.LogWithRequestID(ctx).Infof(
		"xai websockets: upstream warmup completed session_digest=%s auth=%s url=%s response_id=%s",
		helps.XAIIdentityDigest(sessionID),
		strings.TrimSpace(authID),
		strings.TrimSpace(wsURL),
		strings.TrimSpace(gjson.GetBytes(payload, "response.id").String()),
	)
}

func logXAIWebsocketTerminalResponse(ctx context.Context, sessionID string, authID string, wsURL string, eventType string, payload []byte) {
	helps.LogWithRequestID(ctx).Infof(
		"xai websockets: upstream terminal response session_digest=%s auth=%s url=%s event=%s response_id=%s previous_response_id=%s",
		helps.XAIIdentityDigest(sessionID),
		strings.TrimSpace(authID),
		strings.TrimSpace(wsURL),
		strings.TrimSpace(eventType),
		strings.TrimSpace(gjson.GetBytes(payload, "response.id").String()),
		strings.TrimSpace(gjson.GetBytes(payload, "response.previous_response_id").String()),
	)
}

func logXAIWebsocketDisconnected(sessionID string, authID string, wsURL string, reason string, err error) {
	if err != nil {
		log.Infof("xai websockets: upstream disconnected session_digest=%s auth=%s url=%s reason=%s err=%v", helps.XAIIdentityDigest(sessionID), strings.TrimSpace(authID), strings.TrimSpace(wsURL), strings.TrimSpace(reason), err)
		return
	}
	log.Infof("xai websockets: upstream disconnected session_digest=%s auth=%s url=%s reason=%s", helps.XAIIdentityDigest(sessionID), strings.TrimSpace(authID), strings.TrimSpace(wsURL), strings.TrimSpace(reason))
}

type detachedXAIWebsocketSession struct {
	sessionID string
	authID    string
	wsURL     string
	conn      *websocket.Conn
}

func detachXAIWebsocketSession(store *codexWebsocketSessionStore, idStore *xaiWebsocketIDStateStore, sessionID string) *codexWebsocketSession {
	if store == nil || sessionID == "" {
		return nil
	}
	store.mu.Lock()
	if idStore != nil {
		idStore.mu.Lock()
	}
	sess := store.sessions[sessionID]
	if sess != nil {
		sess.connMu.Lock()
		sess.terminated = true
		sess.dialGeneration++
		sess.pendingAuthID = ""
		sess.pendingAuthInstanceID = ""
		sess.pendingProxyBindingID = ""
		sess.pendingProxyIdentity = ""
		sess.connMu.Unlock()
	}
	delete(store.sessions, sessionID)
	if idStore != nil {
		idStore.removeLocked(sessionID)
		idStore.mu.Unlock()
	}
	store.mu.Unlock()
	return sess
}

func detachXAIWebsocketSessionForAuth(store *codexWebsocketSessionStore, idStore *xaiWebsocketIDStateStore, sessionID string, expected *codexWebsocketSession, authID string, authInstanceID string) (detachedXAIWebsocketSession, bool) {
	if store == nil || expected == nil || sessionID == "" || authID == "" {
		return detachedXAIWebsocketSession{}, false
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if idStore != nil {
		idStore.mu.Lock()
		defer idStore.mu.Unlock()
	}
	current, ok := store.sessions[sessionID]
	if !ok || current == nil || current != expected {
		return detachedXAIWebsocketSession{}, false
	}
	current.connMu.Lock()
	defer current.connMu.Unlock()
	currentAuthID := strings.TrimSpace(current.authID)
	currentAuthInstanceID := strings.TrimSpace(current.authInstanceID)
	pendingAuthID := strings.TrimSpace(current.pendingAuthID)
	pendingAuthInstanceID := strings.TrimSpace(current.pendingAuthInstanceID)
	activeMatch := currentAuthID == authID && (authInstanceID == "" || currentAuthInstanceID == authInstanceID)
	pendingMatch := pendingAuthID == authID && (authInstanceID == "" || pendingAuthInstanceID == authInstanceID)
	if !activeMatch && !pendingMatch {
		return detachedXAIWebsocketSession{}, false
	}
	current.terminated = true
	current.dialGeneration++
	current.pendingAuthID = ""
	current.pendingAuthInstanceID = ""
	current.pendingProxyBindingID = ""
	current.pendingProxyIdentity = ""
	detached := detachedXAIWebsocketSession{
		sessionID: current.sessionID,
		authID:    currentAuthID,
		wsURL:     current.wsURL,
		conn:      current.conn,
	}
	current.conn = nil
	if current.readerConn == detached.conn {
		current.readerConn = nil
	}
	delete(store.sessions, sessionID)
	if idStore != nil {
		idStore.removeLocked(sessionID)
	}
	return detached, true
}

// CloseXAIWebsocketSessionsForAuthID closes all active xAI upstream websocket sessions
// associated with the supplied auth ID.
func CloseXAIWebsocketSessionsForAuthID(authID string, reason string) {
	closeXAIWebsocketSessionsForAuth(globalXAIWebsocketSessionStore, globalXAIWebsocketIDStates, authID, "", reason)
}

func closeXAIWebsocketSessionsForAuth(store *codexWebsocketSessionStore, idStore *xaiWebsocketIDStateStore, authID string, authInstanceID string, reason string) {
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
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

	toClose := make([]detachedXAIWebsocketSession, 0)
	for i := range items {
		detached, ok := detachXAIWebsocketSessionForAuth(store, idStore, items[i].sessionID, items[i].sess, authID, strings.TrimSpace(authInstanceID))
		if !ok {
			continue
		}
		toClose = append(toClose, detached)
	}

	for i := range toClose {
		if toClose[i].conn == nil {
			continue
		}
		logXAIWebsocketDisconnected(toClose[i].sessionID, toClose[i].authID, toClose[i].wsURL, reason, nil)
		if errClose := toClose[i].conn.Close(); errClose != nil {
			log.Errorf("xai websockets executor: close websocket error: %v", errClose)
		}
	}
}

// XAIAutoExecutor routes xAI stream requests to the websocket transport only
// when the downstream transport is websocket and the selected auth enables
// websockets. Non-stream requests keep using the HTTP implementation.
type XAIAutoExecutor struct {
	httpExec *XAIExecutor
	wsExec   *XAIWebsocketsExecutor
}

var _ cliproxyauth.AuthExecutionSessionCloser = (*XAIAutoExecutor)(nil)
var _ cliproxyauth.AuthInstanceExecutionSessionCloser = (*XAIAutoExecutor)(nil)

func NewXAIAutoExecutor(cfg *config.Config) *XAIAutoExecutor {
	return &XAIAutoExecutor{
		httpExec: NewXAIExecutor(cfg),
		wsExec:   NewXAIWebsocketsExecutor(cfg),
	}
}

func (e *XAIAutoExecutor) Identifier() string { return "xai" }

func (*XAIAutoExecutor) DeferAuthRequestCommitUntilUpstream() bool { return true }

func (e *XAIAutoExecutor) PrepareProviderRequest(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, operation cliproxyexecutor.RequestOperation) (any, error) {
	return e.httpExec.PrepareProviderRequest(ctx, req, opts, operation)
}

func (e *XAIAutoExecutor) ShouldPrepareRequestAuth(auth *cliproxyauth.Auth) bool {
	return e.httpExec.ShouldPrepareRequestAuth(auth)
}

func (e *XAIAutoExecutor) PrepareRequestAuth(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	return e.httpExec.PrepareRequestAuth(ctx, auth)
}

func (e *XAIAutoExecutor) PrepareRequest(req *http.Request, auth *cliproxyauth.Auth) error {
	if e == nil || e.httpExec == nil {
		return nil
	}
	return e.httpExec.PrepareRequest(req, auth)
}

func (e *XAIAutoExecutor) HttpRequest(ctx context.Context, auth *cliproxyauth.Auth, req *http.Request) (*http.Response, error) {
	if e == nil || e.httpExec == nil {
		return nil, fmt.Errorf("xai auto executor: http executor is nil")
	}
	return e.httpExec.HttpRequest(ctx, auth, req)
}

func (e *XAIAutoExecutor) Execute(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	if e == nil || e.httpExec == nil {
		return cliproxyexecutor.Response{}, fmt.Errorf("xai auto executor: executor is nil")
	}
	if err := e.wsExec.observeHTTP(ctx, req, opts); err != nil {
		return cliproxyexecutor.Response{}, err
	}
	return e.httpExec.Execute(ctx, auth, req, opts)
}

func (e *XAIAutoExecutor) ExecuteStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	if e == nil || e.httpExec == nil || e.wsExec == nil {
		return nil, fmt.Errorf("xai auto executor: executor is nil")
	}
	if !e.httpExec.usesDirectChat(opts) && cliproxyexecutor.DownstreamWebsocket(ctx) && xaiWebsocketsEnabled(auth) {
		return e.wsExec.ExecuteStream(ctx, auth, req, opts)
	}
	if err := e.wsExec.observeHTTP(ctx, req, opts); err != nil {
		return nil, err
	}
	return e.httpExec.ExecuteStream(ctx, auth, req, opts)
}

func (e *XAIAutoExecutor) Refresh(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	if e == nil || e.httpExec == nil {
		return nil, fmt.Errorf("xai auto executor: http executor is nil")
	}
	return e.httpExec.Refresh(ctx, auth)
}

func (e *XAIAutoExecutor) CountTokens(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	if e == nil || e.httpExec == nil {
		return cliproxyexecutor.Response{}, fmt.Errorf("xai auto executor: http executor is nil")
	}
	return e.httpExec.CountTokens(ctx, auth, req, opts)
}

func (e *XAIAutoExecutor) CloseExecutionSession(sessionID string) {
	if e == nil || e.wsExec == nil {
		return
	}
	// The local manager also sends this marker to the outgoing executor on
	// hot reload. Its replacement still owns the shared xAI sessions.
	if strings.TrimSpace(sessionID) == cliproxyauth.CloseAllExecutionSessionsID && e.wsExec.store == globalXAIWebsocketSessionStore {
		return
	}
	e.wsExec.CloseExecutionSession(sessionID)
}

// CloseAuthExecutionSessions closes all xAI websocket sessions using one auth.
func (e *XAIAutoExecutor) CloseAuthExecutionSessions(authID string, reason string) {
	if e == nil || e.wsExec == nil {
		return
	}
	e.wsExec.CloseAuthExecutionSessions(authID, reason)
}

// CloseAuthInstanceExecutionSessions closes xAI websocket sessions for one auth runtime instance.
func (e *XAIAutoExecutor) CloseAuthInstanceExecutionSessions(authID string, authInstanceID string, reason string) {
	if e == nil || e.wsExec == nil {
		return
	}
	e.wsExec.CloseAuthInstanceExecutionSessions(authID, authInstanceID, reason)
}

func (e *XAIAutoExecutor) UpstreamDisconnectChan(sessionID string) <-chan error {
	if e == nil || e.wsExec == nil {
		return nil
	}
	return e.wsExec.UpstreamDisconnectChan(sessionID)
}

func xaiWebsocketsEnabled(auth *cliproxyauth.Auth) bool {
	if auth == nil {
		return false
	}
	if len(auth.Attributes) > 0 {
		if raw := strings.TrimSpace(auth.Attributes["websockets"]); raw != "" {
			parsed, errParse := strconv.ParseBool(raw)
			if errParse == nil {
				return parsed
			}
		}
	}
	if len(auth.Metadata) == 0 {
		return false
	}
	raw, ok := auth.Metadata["websockets"]
	if !ok || raw == nil {
		return false
	}
	switch v := raw.(type) {
	case bool:
		return v
	case string:
		parsed, errParse := strconv.ParseBool(strings.TrimSpace(v))
		if errParse == nil {
			return parsed
		}
	default:
	}
	return false
}
