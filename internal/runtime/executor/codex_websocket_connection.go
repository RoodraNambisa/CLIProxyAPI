package executor

import (
	"context"
	"crypto/sha256"
	"net/http"
	"strings"

	"github.com/gorilla/websocket"
	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxyregion"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

func (e *CodexWebsocketsExecutor) ensureUpstreamConn(ctx context.Context, auth *cliproxyauth.Auth, sess *codexWebsocketSession, authID string, wsURL string, headers http.Header, models ...string) (*websocket.Conn, *http.Response, error) {
	if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent != nil {
		return nil, nil, errCurrent
	}
	input := helps.CodexWebsocketInputFromContext(ctx)
	recoverTransport := helps.RecoverCodexWebsocketTurn(ctx)
	if input.Stale() {
		cliproxyexecutor.ObserveWSRecovery(ctx, cliproxyexecutor.WSRecoveryReasonStaleInput, 0)
		return nil, nil, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
	}

	if sess == nil {
		return e.dialStandalone(ctx, auth, wsURL, headers, models)
	}
	sess.connMu.Lock()
	if err := sess.checkActiveLocked(ctx, auth, input); err != nil {
		sess.connMu.Unlock()
		return nil, nil, err
	}
	sess.recoverTransport, sess.inputEpoch = recoverTransport, input
	conn, reader := sess.conn, sess.readerConn
	lastClose := sess.reconnectReason
	current := sess.routeLocked()
	state, rejected := sess.managedStateUse, sess.managedStateRejected
	sess.connMu.Unlock()
	requested := e.websocketRoute(ctx, auth, authID, wsURL, headers, models)
	if conn == nil && cliproxyexecutor.RequiredUpstreamWebsocket(ctx) {
		cliproxyexecutor.ObserveWSRecovery(ctx, lastClose, 0)
		return nil, nil, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
	}
	if conn != nil {
		reason := requested.changeReason(&current, rejected || state.CookieNeedsReconnect())
		if reason != "" {
			if cliproxyexecutor.RequiredUpstreamWebsocket(ctx) {
				cliproxyexecutor.ObserveWSRecovery(ctx, cliproxyexecutor.ParseWSRecoveryReason(reason), 0)
				return nil, nil, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
			}
			e.invalidateUpstreamConnWithoutDisconnectNotify(sess, conn, reason, nil)
			conn = nil
		}
	}
	// Retire the previous connection before changing its diagnostic policy.
	sess.connMu.Lock()
	sess.logRedactor = helps.CodexPromptCacheLogRedactor(ctx)
	sess.connMu.Unlock()
	if conn == nil {
		return e.dialSession(ctx, auth, sess, authID, wsURL, headers, models, input, &requested)
	}
	if reader != conn {
		sess.connMu.Lock()
		sess.readerConn = conn
		sess.connMu.Unlock()
		sess.configureConn(conn)
		go e.readUpstreamLoop(sess, conn)
	}
	return conn, nil, nil
}

func (e *CodexWebsocketsExecutor) dialStandalone(ctx context.Context, auth *cliproxyauth.Auth, wsURL string, headers http.Header, models []string) (*websocket.Conn, *http.Response, error) {
	if cliproxyexecutor.RequiredUpstreamWebsocket(ctx) {
		return nil, nil, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
	}
	if len(models) > 0 {
		if errState := helps.ApplyManagedState(ctx, e.cfg, auth, models[0], headers, wsURL); errState != nil {
			return nil, nil, errState
		}
	}
	conn, resp, errDial := e.dialCodexWebsocket(ctx, auth, wsURL, headers)
	if len(models) > 0 && resp != nil {
		helps.ManagedStateUse(ctx, auth, models[0], headers).Observe(resp.Header, nil)
	}
	if errDial != nil {
		if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent != nil {
			return nil, resp, errCurrent
		}
		return nil, resp, errDial
	}

	if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent != nil {
		closeUnusedCodexWebsocket(conn)
		closeHTTPResponseBody(resp, "codex websockets executor: close terminated handshake response body error")
		return nil, nil, errCurrent
	}
	configureCodexKeepalive(conn, nil)
	return conn, resp, nil
}

// The same route comparison protects both the incremental (must reuse)
// and standalone (may reconnect) paths. No mutable credential is retained.
type codexWSRoute struct {
	authID, instance, proxyBinding, proxy, url string
	cacheSession, scope, identity              [sha256.Size]byte
	model, managedModel                        string
	software                                   codexauth.SoftwareIdentity
	enforceSoftware                            bool
}

func (s *codexWebsocketSession) routeLocked() codexWSRoute {
	return codexWSRoute{
		authID: strings.TrimSpace(s.authID), instance: strings.TrimSpace(s.authInstanceID),
		proxyBinding: strings.TrimSpace(s.proxyBindingID), proxy: strings.TrimSpace(s.proxyIdentity),
		url: strings.TrimSpace(s.wsURL), software: s.softwareIdentity,
		cacheSession: s.cacheSessionDigest, scope: s.requestScopeDigest, identity: s.identityPolicyDigest,
		model: s.requestModel, managedModel: s.managedStateModel,
	}
}

func (e *CodexWebsocketsExecutor) websocketRoute(ctx context.Context, auth *cliproxyauth.Auth, id, url string, headers http.Header, models []string) codexWSRoute {
	route := codexWSRoute{
		authID: strings.TrimSpace(id), instance: auth.RuntimeInstanceID(), proxyBinding: auth.EffectiveProxyBindingID(),
		proxy: websocketProxyIdentity(e.cfg, auth), url: strings.TrimSpace(url),
		cacheSession: helps.CodexCacheSessionDigest(ctx), scope: helps.CodexRequestScopeDigest(ctx), identity: helps.CodexIdentityConnectionDigest(ctx),
	}
	if len(models) > 0 {
		route.model = thinking.ParseSuffix(models[0]).ModelName
		if e.cfg != nil && e.cfg.Codex.StateOverride.Enabled {
			for _, candidate := range helps.ManagedStateModels(e.cfg, auth) {
				if candidate.Model == route.model {
					route.managedModel = candidate.Model
					break
				}
			}
		}
	}
	policies := cliproxyauth.CodexIdentityPoliciesFromContext(ctx)
	if policies == nil {
		policies = e.compiledIdentityPolicies()
	}
	policy := helps.ResolveCodexIdentityPolicy(policies, auth)
	route.enforceSoftware = len(models) > 0 && policy.EnforceSoftwareIdentity && !codexAuthUsesAPIKey(auth)
	// Use the request's prepared headers even if the live catalog changes.
	route.software = codexauth.SoftwareIdentity{UserAgent: headers.Get("User-Agent"), Version: headers.Get("Version"), Originator: headers.Get("Originator")}
	return route
}

func (r *codexWSRoute) changeReason(old *codexWSRoute, needsReconnect bool) string {
	switch {
	case r.enforceSoftware && old.software != r.software:
		return "software_version"
	case old.cacheSession != r.cacheSession:
		return "cache_session_changed"
	case old.scope != r.scope || old.identity != r.identity || old.model != "" && r.model != "" && old.model != r.model:
		return "request_scope_changed"
	case old.managedModel != r.managedModel || needsReconnect:
		return "managed_state_model_changed"
	case old.authID != r.authID || old.instance != r.instance || old.proxyBinding != r.proxyBinding || old.proxy != r.proxy || old.url != r.url:
		return "auth_changed"
	default:
		return ""
	}
}

func (s *codexWebsocketSession) checkActiveLocked(ctx context.Context, auth *cliproxyauth.Auth, input helps.CodexWebsocketInput) error {
	if s.terminated {
		return errCodexWebsocketSessionTerminated
	}
	if err := codexWebsocketExecutionStateError(ctx, auth); err != nil {
		return err
	}
	if input.Stale() {
		return cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
	}
	return nil
}

func closeUnusedCodexWebsocket(conn *websocket.Conn) {
	if conn != nil {
		if errClose := conn.Close(); errClose != nil {
			log.Errorf("codex websockets executor: close websocket error: %v", errClose)
		}
	}
}

func (s *codexWebsocketSession) clearPendingLocked() {
	s.pendingAuthID, s.pendingAuthInstanceID = "", ""
	s.pendingProxyBindingID, s.pendingProxyIdentity = "", ""
}

func (s *codexWebsocketSession) ownsDialLocked(generation uint64, r *codexWSRoute) bool {
	return !s.terminated && s.dialGeneration == generation && s.pendingAuthID == r.authID && s.pendingAuthInstanceID == r.instance &&
		s.pendingProxyBindingID == r.proxyBinding && s.pendingProxyIdentity == r.proxy
}

func (e *CodexWebsocketsExecutor) dialSession(ctx context.Context, auth *cliproxyauth.Auth, sess *codexWebsocketSession, authID, wsURL string, headers http.Header, models []string, input helps.CodexWebsocketInput, route *codexWSRoute) (*websocket.Conn, *http.Response, error) {
	sess.connMu.Lock()
	if err := sess.checkActiveLocked(ctx, auth, input); err != nil {
		sess.connMu.Unlock()
		return nil, nil, err
	}
	if sess.conn != nil {
		previous := sess.conn
		sess.connMu.Unlock()
		return previous, nil, nil
	}
	sess.dialGeneration++
	dialGeneration := sess.dialGeneration
	sess.pendingAuthID, sess.pendingAuthInstanceID = route.authID, route.instance
	sess.pendingProxyBindingID, sess.pendingProxyIdentity = route.proxyBinding, route.proxy
	sess.connMu.Unlock()

	if len(models) > 0 {
		if errState := helps.ApplyManagedState(ctx, e.cfg, auth, models[0], headers, wsURL); errState != nil {
			clearCodexPendingWebsocketDial(sess, dialGeneration)
			return nil, nil, errState
		}
	}
	conn, resp, errDial := e.dialCodexWebsocket(ctx, auth, wsURL, headers)
	var managedUse helps.CodexManagedStateUse
	if len(models) > 0 {
		managedUse = helps.ManagedStateUse(ctx, auth, models[0], headers)
	}
	rejected := resp != nil && managedUse.Observe(resp.Header, nil)
	if errDial != nil {
		clearCodexPendingWebsocketDial(sess, dialGeneration)
		if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent != nil {
			return nil, resp, errCurrent
		}
		return nil, resp, errDial
	}

	// Only the original reservation may publish this dial or clear its slot.
	sess.connMu.Lock()
	if !sess.ownsDialLocked(dialGeneration, route) {
		sess.connMu.Unlock()
		closeUnusedCodexWebsocket(conn)
		closeHTTPResponseBody(resp, "codex websockets executor: close terminated handshake response body error")
		return nil, nil, errCodexWebsocketSessionTerminated
	}
	sess.clearPendingLocked()
	if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent != nil {
		sess.connMu.Unlock()
		closeUnusedCodexWebsocket(conn)
		closeHTTPResponseBody(resp, "codex websockets executor: close retired handshake response body error")
		return nil, nil, errCurrent
	}
	if sess.conn != nil {
		previous := sess.conn
		sess.connMu.Unlock()
		closeUnusedCodexWebsocket(conn)
		return previous, nil, nil
	}
	reason := sess.reconnectReason
	sess.reconnectReason = 0
	sess.conn = conn
	sess.multiAgentResponse = helps.CodexMultiAgentResponsePolicy{}
	sess.usageTurns = nil
	sess.wsURL, sess.authID = wsURL, authID
	sess.authInstanceID = route.instance
	sess.proxyBindingID, sess.proxyIdentity = route.proxyBinding, route.proxy
	sess.timeContextRoute = e.timeContextRoute(auth, wsURL)
	sess.managedStateModel, sess.managedStateUse = route.managedModel, managedUse
	sess.responseGuardHandshake = config.CodexResponseEvidence{}
	if resp != nil {
		state := resp.Header.Get("X-Codex-Turn-State")
		sess.responseGuardHandshake = config.CodexResponseEvidence{StatePresent: state != "", StateLength: len(state)}
	}
	sess.managedStateRejected = rejected
	sess.cacheSessionDigest, sess.requestScopeDigest = route.cacheSession, route.scope
	sess.requestModel, sess.identityPolicyDigest = route.model, route.identity
	sess.softwareIdentity = route.software
	sess.readerConn = conn
	sess.connMu.Unlock()
	if cliproxyexecutor.WebsocketTurnFromContext(ctx) != nil {
		cliproxyexecutor.ObserveWSRecovery(ctx, reason, 0)
	}
	sess.configureConn(conn)
	go e.readUpstreamLoop(sess, conn)
	logCodexWebsocketConnected(sess.sessionID, authID, wsURL, helps.CodexPromptCacheLogRedactor(ctx))
	return conn, resp, nil
}

func codexWebsocketExecutionStateError(ctx context.Context, auth *cliproxyauth.Auth) error {
	if auth != nil && auth.RuntimeInstanceRetired() {
		return errCodexWebsocketSessionTerminated
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return nil
}

func clearCodexPendingWebsocketDial(sess *codexWebsocketSession, generation uint64) {
	if sess == nil || generation == 0 {
		return
	}
	sess.connMu.Lock()
	if sess.dialGeneration == generation {

		sess.clearPendingLocked()
	}
	sess.connMu.Unlock()
}

func (e *CodexWebsocketsExecutor) observeManagedWebsocketState(ctx context.Context, auth *cliproxyauth.Auth, sess *codexWebsocketSession, conn *websocket.Conn, model string, sent, response http.Header, payload []byte) {
	use := helps.ManagedStateUse(ctx, auth, model, sent)
	if sess != nil {
		sess.connMu.Lock()
		if sess.conn != conn {
			sess.connMu.Unlock()
			return
		}
		use = sess.managedStateUse
		response = nil // The stored observation already owns the original handshake headers.
		sess.connMu.Unlock()
	}
	if use.Observe(response, payload) && sess != nil {
		sess.connMu.Lock()
		if sess.conn == conn {
			// Let the current response finish. A later turn uses the normal replay boundary.
			sess.managedStateRejected = true
		}
		sess.connMu.Unlock()
	}
}

func (e *CodexWebsocketsExecutor) newWebsocketResponseGuard(ctx context.Context, auth *cliproxyauth.Auth, sess *codexWebsocketSession, conn *websocket.Conn, model string, opts cliproxyexecutor.Options, stream bool, sent, headers http.Header) *helps.CodexResponseGuard {
	use := helps.ManagedStateUse(ctx, auth, model, sent)
	var evidence config.CodexResponseEvidence
	if sess != nil {
		sess.connMu.Lock()
		if sess.conn == conn {
			use = sess.managedStateUse
			evidence = sess.responseGuardHandshake
		}
		sess.connMu.Unlock()
	}
	guard := helps.NewCodexResponseGuard(ctx, e.cfg, auth, model, opts, stream, "websocket", http.StatusSwitchingProtocols, headers, func(observed config.CodexResponseEvidence) { use.RejectGuardEvidence(headers, observed) })
	if sess != nil {
		guard.SetStateEvidence(evidence)
	}
	return guard
}

func (e *CodexWebsocketsExecutor) websocketTimeRoute(sess *codexWebsocketSession, conn *websocket.Conn, auth *cliproxyauth.Auth, target string) proxyregion.Route {
	if sess != nil {
		sess.connMu.Lock()
		defer sess.connMu.Unlock()
		if sess.conn == conn {
			return sess.timeContextRoute
		}
	}
	return e.timeContextRoute(auth, target)
}
