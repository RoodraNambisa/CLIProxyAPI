// Package executor provides runtime execution capabilities for various AI service providers.
// This file implements a Codex executor that uses the Responses API WebSocket transport.
package executor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/misc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxyregion"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const (
	codexResponsesWebsocketBetaHeaderValue = "responses_websockets=2026-02-06"
	codexResponsesWebsocketIdleTimeout     = 5 * time.Minute
	codexResponsesWebsocketHandshakeTO     = 30 * time.Second
)

var errCodexWebsocketSessionTerminated = errors.New("codex websockets executor: session terminated")

// CodexWebsocketsExecutor executes Codex Responses requests using a WebSocket transport.
//
// It preserves the existing CodexExecutor HTTP implementation as a fallback for endpoints
// not available over WebSocket (e.g. /responses/compact) and for websocket upgrade failures.
type CodexWebsocketsExecutor struct {
	*CodexExecutor

	store *codexWebsocketSessionStore
}

type codexWebsocketSessionStore struct {
	mu       sync.Mutex
	sessions map[string]*codexWebsocketSession
}

var globalCodexWebsocketSessionStore = &codexWebsocketSessionStore{
	sessions: make(map[string]*codexWebsocketSession),
}

type codexWebsocketSession struct {
	instructionChain helps.CodexInstructionChain
	timeContextRoute proxyregion.Route
	sessionID        string

	reqMu sync.Mutex

	connMu                 sync.Mutex
	conn                   *websocket.Conn
	wsURL                  string
	authID                 string
	authInstanceID         string
	proxyBindingID         string
	proxyIdentity          string
	softwareIdentity       codexauth.SoftwareIdentity
	identityPolicyDigest   [32]byte
	requestScopeDigest     [sha256.Size]byte
	requestModel           string
	cacheSessionDigest     [sha256.Size]byte
	managedStateModel      string
	managedStateUse        helps.CodexManagedStateUse
	responseGuardHandshake config.CodexResponseEvidence
	managedStateRejected   bool
	xaiHeaderDigest        string
	xaiHandshake           *helps.XAITransmission
	// multiAgentResponse describes only the tools committed on the current conn.
	// It is guarded by connMu and contains no request bodies or connection pointer.
	multiAgentResponse helps.CodexMultiAgentResponsePolicy
	usageTurns         *helps.CodexUsageTurns
	// pendingAuthID and dialGeneration identify an in-flight Codex dial before a
	// connection has been installed on the session.
	pendingAuthID         string
	pendingAuthInstanceID string
	pendingProxyBindingID string
	pendingProxyIdentity  string
	dialGeneration        uint64
	// terminated prevents Codex requests that already captured this session from
	// reconnecting after the session has been removed from its store.
	terminated bool
	// Guarded by connMu. Idle sockets retain only the input loss counter.
	recoverTransport bool
	inputEpoch       helps.CodexWebsocketInput

	writeMu sync.Mutex

	activeMu     sync.Mutex
	activeCh     chan codexWebsocketRead
	activeConn   *websocket.Conn
	activeDone   <-chan struct{}
	activeCancel context.CancelFunc
	terminalConn *websocket.Conn
	terminalErr  error

	readerConn *websocket.Conn
	// Guarded by connMu; limited to the current request's bootstrap probe.
	bootstrapDisconnectGate *helps.CodexBootstrapDisconnectGate

	upstreamDisconnectOnce sync.Once
	upstreamDisconnectCh   chan error
	upstreamCloseState     helps.WebsocketCloseState
	// logRedactor is protected by connMu.
	logRedactor *util.PromptCacheLogRedactor
}

func NewCodexWebsocketsExecutor(cfg *config.Config) *CodexWebsocketsExecutor {
	return &CodexWebsocketsExecutor{
		CodexExecutor: NewCodexExecutor(cfg),
		store:         globalCodexWebsocketSessionStore,
	}
}

type codexWebsocketRead struct {
	conn    *websocket.Conn
	msgType int
	payload []byte
	err     error
}

func (s *codexWebsocketSession) multiAgentResponseForConn(conn *websocket.Conn) helps.CodexMultiAgentResponsePolicy {
	if s == nil || conn == nil {
		return helps.CodexMultiAgentResponsePolicy{}
	}
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.terminated || s.conn != conn {
		return helps.CodexMultiAgentResponsePolicy{}
	}
	return s.multiAgentResponse
}

func (s *codexWebsocketSession) commitMultiAgentResponseForConn(conn *websocket.Conn, policy helps.CodexMultiAgentResponsePolicy) {
	if s == nil || conn == nil {
		return
	}
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if !s.terminated && s.conn == conn {
		s.multiAgentResponse = policy
	}
}

// reqMu serializes all access to a connection's turn history. The reader
// only detaches the pointer under connMu. Do not parse transcripts while
// holding connMu, which is also needed by the session store during cleanup.
func (s *codexWebsocketSession) usageHistory(conn *websocket.Conn, create bool) *helps.CodexUsageTurns {
	if s == nil {
		return nil
	}
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.terminated || s.conn != conn {
		return nil
	}
	if s.usageTurns == nil && create {
		s.usageTurns = &helps.CodexUsageTurns{}
	}
	return s.usageTurns
}

func (s *codexWebsocketSession) inheritUsageEffort(conn *websocket.Conn, r *helps.UsageReporter, body []byte, steerParent string) {
	if turns := s.usageHistory(conn, false); turns != nil {
		if steerParent != "" {
			turns.InheritFrom(r, steerParent)
		} else {
			turns.Inherit(r, body)
		}
	}
}

func (s *codexWebsocketSession) rememberUsageEffort(conn *websocket.Conn, r *helps.UsageReporter, payload []byte) {
	if turns := s.usageHistory(conn, true); turns != nil {
		turns.Remember(r, payload)
	}
}

func (s *codexWebsocketSession) setActive(ch chan codexWebsocketRead) {
	s.setActiveForConn(ch, nil)
}

func (s *codexWebsocketSession) setActiveForConn(ch chan codexWebsocketRead, conn *websocket.Conn) {
	if s == nil {
		return
	}
	s.activeMu.Lock()
	// The reader starts at upgrade and can exit before activation. Publish
	// its cause instead of installing a channel that nobody can service.
	if ch != nil && conn != nil && s.terminalConn == conn && s.terminalErr != nil {
		err := s.terminalErr
		s.activeMu.Unlock()
		select {
		case ch <- codexWebsocketRead{conn: conn, err: err}:
		default:
		}
		close(ch)
		return
	}
	if s.activeCancel != nil {
		s.activeCancel()
		s.activeCancel = nil
		s.activeDone = nil
	}
	s.activeCh = ch
	s.activeConn = conn
	if ch != nil {
		activeCtx, activeCancel := context.WithCancel(context.Background())
		s.activeDone = activeCtx.Done()
		s.activeCancel = activeCancel
	}
	s.activeMu.Unlock()
	if ch != nil {
		extendCodexWebsocketReadDeadline(conn)
	}
}

func (s *codexWebsocketSession) replaceActiveForConn(ch chan codexWebsocketRead, oldConn, newConn *websocket.Conn) chan codexWebsocketRead {
	if s == nil {
		return nil
	}
	s.clearActiveForConn(ch, oldConn)
	next := make(chan codexWebsocketRead, 4096)
	s.setActiveForConn(next, newConn)
	return next
}

func (s *codexWebsocketSession) clearActive(ch chan codexWebsocketRead) bool {
	return s.clearActiveForConn(ch, nil)
}

func (s *codexWebsocketSession) clearActiveForConn(ch chan codexWebsocketRead, conn *websocket.Conn) bool {
	if s == nil {
		return false
	}
	s.activeMu.Lock()
	cleared := s.activeCh == ch && (conn == nil || s.activeConn == conn)
	if cleared {
		s.activeCh = nil
		s.activeConn = nil
		if s.activeCancel != nil {
			s.activeCancel()
		}
		s.activeCancel = nil
		s.activeDone = nil
	}
	s.activeMu.Unlock()
	return cleared
}

func (s *codexWebsocketSession) activeForConn(conn *websocket.Conn) (chan codexWebsocketRead, <-chan struct{}) {
	if s == nil {
		return nil, nil
	}
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	if s.activeConn != nil && s.activeConn != conn {
		return nil, nil
	}
	return s.activeCh, s.activeDone
}

func (s *codexWebsocketSession) terminalError(conn *websocket.Conn) error {
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	if s.terminalConn == conn {
		return s.terminalErr
	}
	return nil
}

func (s *codexWebsocketSession) writeMessage(conn *websocket.Conn, msgType int, payload []byte) error {
	if s == nil {
		return fmt.Errorf("codex websockets executor: session is nil")
	}
	if conn == nil {
		return fmt.Errorf("codex websockets executor: websocket conn is nil")
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return conn.WriteMessage(msgType, payload)
}

// Only touch net.Conn deadlines from the writer. Gorilla has a single reader.
func extendCodexWebsocketReadDeadline(conn *websocket.Conn) {
	if conn != nil && conn.UnderlyingConn() != nil {
		_ = conn.UnderlyingConn().SetReadDeadline(time.Now().Add(codexResponsesWebsocketIdleTimeout))
	}
}

func (s *codexWebsocketSession) configureConn(conn *websocket.Conn) {
	if conn == nil {
		return
	}
	if s != nil {
		s.activeMu.Lock()
		s.terminalConn, s.terminalErr = nil, nil
		s.activeMu.Unlock()
		s.upstreamCloseState.Configure(conn)
	}
	renew := func() {
		if ch, _ := s.activeForConn(conn); s == nil || ch != nil {
			extendCodexWebsocketReadDeadline(conn)
		}
	}
	conn.SetPingHandler(func(appData string) error {
		renew()
		// Gorilla permits control writes concurrently with the application writer.
		return conn.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(10*time.Second))
	})
	conn.SetPongHandler(func(string) error { renew(); return nil })
}

func (s *codexWebsocketSession) notifyUpstreamDisconnect(err error) {
	if s == nil {
		return
	}
	s.upstreamDisconnectOnce.Do(func() {
		if s.upstreamDisconnectCh == nil {
			return
		}
		select {
		case s.upstreamDisconnectCh <- err:
		default:
		}
		close(s.upstreamDisconnectCh)
	})
}

func (e *CodexWebsocketsExecutor) Execute(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (resp cliproxyexecutor.Response, err error) {
	ctx = cliproxyexecutor.WithCodexStateSnapshot(ctx)
	if opts.SourceFormat == sdktranslator.FormatCodexLive {
		return resp, helps.CodexLiveNativeRouteError{}
	}
	if opts.SourceFormat == sdktranslator.FormatCodexAlphaSearch {
		return resp, statusErr{code: http.StatusNotImplemented, msg: "Codex search does not support WebSocket transport", skipAuthResult: true}
	}
	if auth == nil {
		return resp, statusErr{code: http.StatusServiceUnavailable, msg: "Codex WebSocket credential is unavailable", skipAuthResult: true}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = contextWithCodexFingerprintPersona(ctx, e.cfg, auth)
	opts, err = e.ensureCodexPreparedSessionIdentity(ctx, req, opts, cliproxyexecutor.RequestOperationExecute)
	if err != nil {
		return resp, err
	}
	ctx = helps.WithCodexPromptCacheLogRedaction(ctx, e.codexPreparedSessionIdentity(ctx, req, opts).PromptCacheLog)
	if opts.Alt == "responses/compact" {
		return e.CodexExecutor.executeCompact(ctx, auth, req, opts)
	}

	baseModel := thinking.ParseSuffix(req.Model).ModelName
	apiKey, baseURL := codexCreds(auth, e.cfg)

	reporter := helps.NewUsageReporter(ctx, e.Identifier(), baseModel, auth, false)
	// The fallback has its own reporter. Its HTTP evidence must settle last.
	handedToHTTP := false
	defer func(ctx context.Context) {
		if !handedToHTTP {
			reporter.TrackFailure(ctx, &err)
		}
	}(ctx)
	reporter.SetCodexClientRequest(req, opts, usage.TransportWebSocket)
	// HTTP fallback must re-prepare the original public tool and replay data.
	fallbackPayload, fallbackOriginal := req.Payload, opts.OriginalRequest
	videoBridge, err := helps.PrepareCodexVideo(ctx, e.cfg, auth, &req, &opts)
	if err != nil {
		return resp, err
	}

	from := opts.SourceFormat
	to := sdktranslator.FromString("codex")
	originalPayloadSource := req.Payload
	if len(opts.OriginalRequest) > 0 {
		originalPayloadSource = opts.OriginalRequest
	}
	originalPayload, originalTranslated, body := e.translateCodexRequestBodies(ctx, from, to, baseModel, req, opts, false)

	beforeThinking := body
	body, err = helps.ApplyRequestThinking(body, req, opts, from.String(), to.String(), e.Identifier())
	if err != nil {
		return resp, err
	}

	reporter.ObserveCodexThinking(req.Model, beforeThinking, body)
	requestedModel := helps.PayloadRequestedModel(opts, req.Model)
	body = normalizeCodexOutputLimit(body, auth)
	body, instructionTurn, err := helps.PrepareCodexSessionInstructions(ctx, e.cfg, auth, req, opts, body, true)
	if err != nil {
		return resp, err
	}
	searchReplay := helps.NewWebSearchReplay(ctx, e.cfg, auth, req, opts)
	body = searchReplay.Restore(body)
	if opts.Alt != "responses/compact" {
		body = searchReplay.RequestResults(body)
	}
	preparedTier := e.codexPreparedSessionIdentity(ctx, req, opts)
	payloadBody := helps.ApplyCodexPayloadConfigForSource(e.cfg, preparedTier.AllowClientServiceTier, baseModel, to.String(), opts.SourceFormat.String(), body, originalTranslated, requestedModel, preparedTier.ServiceTierRule)
	reporter.ObserveCodexPayload(e.cfg, body, payloadBody)
	body = helps.ApplyServiceTierPolicy(ctx, e.cfg, auth, baseModel, originalPayload, originalTranslated, payloadBody, preparedTier.ServiceTierRule, reporter)
	body, err = helps.SetStringIfDifferent(body, "model", baseModel)
	if err != nil {
		return resp, fmt.Errorf("codex websockets executor: set base model in request body: %w", err)
	}
	body, _ = helps.SetBoolIfDifferent(body, "stream", true)
	body, _ = sjson.DeleteBytes(body, "prompt_cache_retention")
	body, _ = sjson.DeleteBytes(body, "safety_identifier")
	if !gjson.GetBytes(body, "instructions").Exists() {
		body, _ = sjson.SetBytes(body, "instructions", "")
	}
	body, err = e.applyCodexImageToolPolicy(auth, body, opts)
	if err != nil {
		return resp, err
	}
	body = helps.SanitizeCodexInputItemIDs(body)
	body = helps.SanitizeCodexReasoningEncryptedContent(ctx, "codex websockets executor", body, helps.APIKeyModelIsCompat(req))
	body, err = helps.EnsureCodexWebSearchHistoryTool(body, auth, e.codexPreparedSessionIdentity(ctx, req, opts).ResponsesLite.Enabled)
	if err != nil {
		return resp, err
	}
	if err = instructionTurn.CheckFinal(body); err != nil {
		return resp, err
	}
	body = helps.FilterCodexInclude(body, baseURL)
	body = helps.NormalizeCodexToolArguments(body)
	body = helps.NormalizeCodexToolSelection(body)
	body = e.codexPreparedSessionIdentity(ctx, req, opts).ResponsesLite.ApplyBody(body, true)
	multiAgentDeclaresTools := helps.CodexMultiAgentDeclaresTools(body)
	body, multiAgentResponse := helps.OptimizeCodexMultiAgentV2Request(body, e.codexPreparedSessionIdentity(ctx, req, opts).MultiAgentV2, helps.APIKeyModelIsCompat(req))
	replayAuthID := ""
	if auth != nil {
		replayAuthID = auth.ID
	}
	replayNamespace := helps.ReasoningReplayNamespace(ctx, e.Identifier(), replayAuthID, auth.RuntimeInstanceID())
	body, replayScope := helps.ApplyCodexReasoningReplay(ctx, from.String(), replayNamespace, baseModel, originalPayload, body, req.Metadata, opts.Metadata, opts.Headers)
	if strings.TrimSpace(gjson.GetBytes(body, "previous_response_id").String()) != "" {
		ctx = cliproxyexecutor.WithRequiredUpstreamWebsocket(ctx)
	}

	httpURL := strings.TrimSuffix(baseURL, "/") + "/responses"
	wsURL, err := buildCodexResponsesWebsocketURL(httpURL)
	if err != nil {
		return resp, err
	}

	body, wsHeaders, err := applyCodexPromptCacheHeaders(ctx, from, req, body)
	if err != nil {
		return resp, err
	}
	clientBody := body
	preparedIdentity := e.codexPreparedSessionIdentity(ctx, req, opts).forAuth(auth)
	upstreamBody, identityState := applyCodexPreparedIdentityConfuseBody(e.cfg, auth, originalPayloadSource, body, preparedIdentity)
	wsHeaders, err = prepareCodexWebsocketHeadersForURL(ctx, wsHeaders, auth, apiKey, e.cfg, parsedURLOrNil(wsURL), preparedIdentity.Policy)
	if err != nil {
		return resp, err
	}
	if !codexAuthUsesAPIKey(auth) {
		helps.ApplyCodexSoftwarePolicy(wsHeaders, preparedIdentity.Policy, thinking.ParseSuffix(req.Model).ModelName)
	}
	fillCodexProtocolHeaders(wsHeaders, opts.Headers)
	applyCodexIdentityConfuseHeaders(wsHeaders, &identityState)
	upstreamBody, sessionIdentity, err := e.projectCodexSessionIdentity(ctx, auth, req, opts, upstreamBody, &identityState)
	if err != nil {
		return resp, err
	}
	applyCodexSessionIdentityHeaders(wsHeaders, sessionIdentity, true)
	if identityState.transform != nil {
		identityState.transform.MapHeaders(wsHeaders)
	}
	upstreamBody, err = preparedIdentity.PromptCacheKey.ApplyFinal(upstreamBody, wsHeaders)
	if err != nil {
		invalid := codexStreamStatusErr(http.StatusInternalServerError, err.Error(), "invalid_prompt_cache_key", "invalid_request_error", nil)
		invalid.skipAuthResult = true
		return resp, invalid
	}
	if err = helps.ValidateCodexVideo(ctx, auth, req, opts, nil, upstreamBody, nil, videoBridge); err != nil {
		return resp, err
	}
	reporter.SetCodexOutbound(upstreamBody, from.String())
	if err = e.validateCodexHostedImage(auth, upstreamBody, baseModel, wsHeaders, opts); err != nil {
		return resp, err
	}
	syncCodexFrameHeaders(wsHeaders, upstreamBody, auth, true)
	applyCodexRouteHint(wsHeaders, auth, upstreamBody)
	if !codexAuthUsesAPIKey(auth) || preparedIdentity.Policy.ConfuseEffective || helps.CodexHasHandshakeScope(wsHeaders) {
		ctx = helps.WithCodexIdentityConnection(ctx, preparedIdentity.Policy, wsHeaders)
	}
	ctx = helps.WithCodexCacheSession(ctx, preparedIdentity.PromptCacheKey)
	ctx = helps.WithCodexRequestScope(ctx, preparedIdentity.RequestScope, gjson.GetBytes(upstreamBody, "model").String())
	ensureCodexTurnStateHeader(wsHeaders, opts.Headers)
	guardCodexTurnStatePolicy(preparedIdentity.Policy.TurnStatePolicy, auth, wsHeaders)
	releasedOriginalPayload := slimCodexOriginalPayloadForTranslation(from, originalPayload)
	releasedClientBody := slimCodexBodyForStreamUsage(clientBody)
	originalRef, clientBodyRef, unregisterClientBodies := codexStreamBodyRefs(ctx, opts, originalPayload, clientBody, releasedOriginalPayload, releasedClientBody)
	_, upstreamRef, unregisterUpstreamBody := codexStreamBodyRefs(ctx, opts, nil, upstreamBody, nil, slimCodexBodyForStreamUsage(upstreamBody))
	fallbackPayloadRef, fallbackOriginalRef, unregisterFallbackBodies := codexStreamBodyRefs(ctx, opts, fallbackPayload, fallbackOriginal, nil, nil)
	fallbackPayload, fallbackOriginal = nil, nil
	dropCodexRawRequestCopies(&req, &opts)
	defer unregisterFallbackBodies()
	defer fallbackPayloadRef.Release()
	defer fallbackOriginalRef.Release()
	defer unregisterClientBodies()
	defer unregisterUpstreamBody()
	defer originalRef.Release()
	defer clientBodyRef.Release()
	defer upstreamRef.Release()
	originalPayloadSource = nil
	originalPayload = nil
	originalTranslated = nil
	body = nil
	clientBody = nil
	upstreamBody = nil

	var authID, authLabel, authType, authValue string
	if auth != nil {
		authID = auth.ID
		authLabel = auth.Label
		authType, authValue = auth.AccountInfo()
	}

	executionSessionID := executionSessionIDFromOptions(opts)
	var sess *codexWebsocketSession
	if executionSessionID != "" {
		sess = e.getOrCreateSession(executionSessionID)
		sess.reqMu.Lock()
		defer sess.reqMu.Unlock()
	}

	wsReqBody := buildCodexWebsocketRequestBody(upstreamRef.Bytes())
	wsReqLog := helps.UpstreamRequestLog{
		URL:       wsURL,
		Method:    "WEBSOCKET",
		Headers:   wsHeaders.Clone(),
		Body:      instructionTurn.LogBody(wsReqBody),
		Provider:  e.Identifier(),
		AuthID:    authID,
		AuthLabel: authLabel,
		AuthType:  authType,
		AuthValue: authValue,
	}

	conn, respHS, errDial := e.ensureUpstreamConn(ctx, auth, sess, authID, wsURL, wsHeaders, req.Model)
	if errDial != nil {
		helps.RecordAPIWebsocketRequest(ctx, e.cfg, wsReqLog)
		bodyErr := websocketHandshakeBody(respHS)
		captureCodexWebsocketHandshakeError(ctx, wsHeaders, respHS, videoBridge.SanitizeError(bodyErr), errDial)
		if respHS != nil && respHS.StatusCode >= 400 {
			reporter.ObserveHTTPResponse(respHS.StatusCode, respHS.Header)
			reporter.ObserveCodexResponse(bodyErr, "json")
		}
		bodyErr = codexauth.SanitizeAgentIdentityErrorBody(authMetadata(auth), bodyErr)
		if respHS != nil {
			helps.RecordAPIWebsocketUpgradeRejection(ctx, e.cfg, websocketUpgradeRequestLog(wsReqLog), respHS.StatusCode, respHS.Header.Clone(), videoBridge.SanitizeError(bodyErr))
		}
		if !cliproxyexecutor.SingleAttempt(ctx) && respHS != nil && respHS.StatusCode == http.StatusUpgradeRequired && helps.ClassifyCodexLimit(bodyErr) == helps.CodexNoLimit {
			fallbackReq, fallbackOpts := req, opts
			fallbackReq.Payload = fallbackPayloadRef.Bytes()
			fallbackOpts.OriginalRequest = fallbackOriginalRef.Bytes()
			if helps.RequestBodyReplayable(ctx, opts) {
				handedToHTTP = true
				return e.CodexExecutor.Execute(ctx, auth, fallbackReq, fallbackOpts)
			}
		}
		if respHS != nil && respHS.StatusCode > 0 {
			failure := newCodexWebsocketHandshakeStatusErr(respHS.StatusCode, bodyErr, respHS.Header)
			helps.SanitizeCodexVideoFailure(videoBridge, &failure.msg, &failure.responseBody)
			return resp, failure
		}
		helps.RecordAPIWebsocketError(ctx, e.cfg, "dial", errDial)
		return resp, errDial
	}
	var instructionChain *helps.CodexInstructionChain
	if sess != nil {
		instructionChain = &sess.instructionChain
	}
	if err = instructionTurn.Bind(instructionChain, conn); err != nil {
		captureCodexWebsocketHandshakeError(ctx, wsHeaders, respHS, nil, err)
		if sess == nil {
			_ = conn.Close()
		}

		return resp, err
	}
	wsReqBody = helps.ApplyCodexTimeContext(ctx, e.regions, auth, e.websocketTimeRoute(sess, conn, auth, httpURL), wsReqBody, preparedIdentity.TimeContext, false)
	wsReqLog.Body = instructionTurn.LogBody(wsReqBody)
	helps.RecordAPIWebsocketRequest(ctx, e.cfg, wsReqLog)
	recordAPIWebsocketHandshake(ctx, e.cfg, respHS)
	var upstreamHeaders http.Header
	if respHS != nil {
		upstreamHeaders = respHS.Header.Clone()
	}
	unregisterFallbackBodies()
	fallbackPayloadRef.Release()
	fallbackOriginalRef.Release()
	if sess == nil {
		logCodexWebsocketConnected(executionSessionID, authID, wsURL, helps.CodexPromptCacheLogRedactor(ctx))
		defer func() {
			reason := "completed"
			if err != nil {
				reason = "error"
			}
			logCodexWebsocketDisconnected(executionSessionID, authID, wsURL, reason, err, helps.CodexPromptCacheLogRedactor(ctx))
			if errClose := conn.Close(); errClose != nil {
				log.Errorf("codex websockets executor: close websocket error: %v", errClose)
			}
		}()
	}

	var readCh chan codexWebsocketRead
	if sess != nil {
		readCh = make(chan codexWebsocketRead, 4096)
		sess.setActiveForConn(readCh, conn)
		defer func() { sess.clearActiveForConn(readCh, conn) }()
	}

	if !multiAgentDeclaresTools {
		multiAgentResponse = sess.multiAgentResponseForConn(conn)
	}
	reporter.StartResponseTTFT()
	captured, errSend := writeCurrentCodexWebsocketMessage(ctx, auth, sess, conn, wsReqBody, wsHeaders, respHS)
	if errSend != nil {
		if cliproxyexecutor.RequiredUpstreamWebsocket(ctx) {
			if sess != nil {
				e.invalidateUpstreamConnWithoutDisconnectNotify(sess, conn, "send_error", errSend)
			}
			return resp, codexWebsocketContinuationError(ctx, auth, errSend)
		}
		if sess != nil {
			e.invalidateUpstreamConn(sess, conn, "send_error", errSend)
			if !helps.CanRedialCodexWebsocket(errSend) || cliproxyexecutor.SingleAttempt(ctx) || !helps.RequestBodyReplayable(ctx, opts) {
				helps.RecordAPIWebsocketError(ctx, e.cfg, "send", errSend)
				return resp, errSend
			}

			// Retry once with a fresh websocket connection. This is mainly to handle
			// upstream closing the socket between sequential requests within the same
			// execution session.
			connRetry, respHSRetry, errDialRetry := e.ensureUpstreamConn(ctx, auth, sess, authID, wsURL, wsHeaders, req.Model)
			if errDialRetry == nil && connRetry != nil {
				readCh = sess.replaceActiveForConn(readCh, conn, connRetry)
				wsReqBodyRetry := buildCodexWebsocketRequestBody(upstreamRef.Bytes())
				wsReqBodyRetry = helps.ApplyCodexTimeContext(ctx, e.regions, auth, e.websocketTimeRoute(sess, connRetry, auth, httpURL), wsReqBodyRetry, preparedIdentity.TimeContext, false)
				helps.RecordAPIWebsocketRequest(ctx, e.cfg, helps.UpstreamRequestLog{
					URL:       wsURL,
					Method:    "WEBSOCKET",
					Headers:   wsHeaders.Clone(),
					Body:      instructionTurn.LogBody(wsReqBodyRetry),
					Provider:  e.Identifier(),
					AuthID:    authID,
					AuthLabel: authLabel,
					AuthType:  authType,
					AuthValue: authValue,
				})
				recordAPIWebsocketHandshake(ctx, e.cfg, respHSRetry)
				if respHSRetry != nil {
					upstreamHeaders = respHSRetry.Header.Clone()
				}
				if !multiAgentDeclaresTools {
					multiAgentResponse = sess.multiAgentResponseForConn(connRetry)
				}
				var errSendRetry error
				captured, errSendRetry = writeCurrentCodexWebsocketMessage(ctx, auth, sess, connRetry, wsReqBodyRetry, wsHeaders, respHSRetry)
				if errSendRetry == nil {
					conn = connRetry
					wsReqBodyRetry = nil
				} else {
					e.invalidateUpstreamConn(sess, connRetry, "send_error", errSendRetry)
					helps.RecordAPIWebsocketError(ctx, e.cfg, "send_retry", errSendRetry)
					return resp, errSendRetry
				}
			} else {
				captureCodexWebsocketHandshakeError(ctx, wsHeaders, respHSRetry, nil, errDialRetry)
				closeHTTPResponseBody(respHSRetry, "codex websockets executor: close handshake response body error")
				helps.RecordAPIWebsocketError(ctx, e.cfg, "dial_retry", errDialRetry)
				return resp, errDialRetry
			}
		} else {
			helps.RecordAPIWebsocketError(ctx, e.cfg, "send", errSend)
			return resp, errSend
		}
	} else {
		// A redial above starts a new lineage. Only a successful send on
		// the original connection may use the previous response.
		sess.inheritUsageEffort(conn, reporter, wsReqBody, "")
	}
	reporter.MarkCodexFrameSent()
	wsReqBody = nil

	if captured != nil {
		defer func() { captured.Finish(err) }()
	}
	guard := e.newWebsocketResponseGuard(ctx, auth, sess, conn, req.Model, opts, false, wsHeaders, upstreamHeaders)
	defer func() { guard.Finish(err) }()
	streamEstablished := false
	outputItemsByIndex := make(map[int64][]byte)
	var outputItemsFallback [][]byte
	for {
		if ctx != nil && ctx.Err() != nil {
			return resp, ctx.Err()
		}
		msgType, payload, errRead := readCodexWebsocketFrame(ctx, sess, conn, readCh, captured)
		if errRead != nil {
			reporter.ObserveCodexReadError(ctx, errRead)
			mappedErr := mapCodexWebsocketReadError(errRead)
			helps.RecordAPIWebsocketError(ctx, e.cfg, "read", mappedErr)
			return resp, mappedErr
		}
		if msgType != websocket.TextMessage {
			if msgType == websocket.BinaryMessage {
				err = codexWebsocketBinaryError(len(payload))
				if sess != nil {
					e.invalidateUpstreamConn(sess, conn, "unexpected_binary", err)
				}
				helps.RecordAPIWebsocketError(ctx, e.cfg, "unexpected_binary", err)
				return resp, err
			}
			continue
		}

		payload = bytes.TrimSpace(payload)
		if len(payload) == 0 {
			continue
		}
		// Use the wire type before response.done or partial completions are renamed.
		eventType := gjson.GetBytes(payload, "type").String()
		reporter.ObserveCodexResponse(payload, eventType)
		if errGuard := guard.Observe(payload, false); errGuard != nil {
			if sess != nil {
				e.invalidateUpstreamConnWithoutDisconnectNotify(sess, conn, "response_guard", errGuard)
			} else {
				_ = conn.Close()
			}
			return resp, errGuard
		}
		helps.ObserveCodexWebsocketQuota(ctx, auth, payload)
		if isCodexSuccessfulCompletion(normalizeCodexCompletion(payload)) {
			e.observeManagedWebsocketState(ctx, auth, sess, conn, req.Model, wsHeaders, upstreamHeaders, payload)
		}
		helps.ObserveResponsesTokenEvent(reporter, payload)
		normalizedPayload := normalizeCodexCompletion(payload)
		clientPayload := applyCodexIdentityExposeResponsePayload(normalizedPayload, identityState)
		if originalWSErr, ok := parseCodexWebsocketError(clientPayload); ok {
			captureCodexWebsocketFailure(captured)
			helps.ClearCodexReasoningReplayOnInvalidSignature(replayScope, helps.CodexTerminalHTTPStatus(clientPayload), clientPayload)
			payload = codexauth.SanitizeAgentIdentityErrorBody(authMetadata(auth), payload)
			helps.AppendAPIWebsocketResponse(ctx, e.cfg, videoBridge.SanitizeError(payload))
			normalizedPayload = normalizeCodexCompletion(payload)
			clientPayload = applyCodexIdentityExposeResponsePayload(normalizedPayload, identityState)
			wsErr := codexWebsocketErrorWithSanitizedMessage(originalWSErr, payload)
			if sanitizedWSErr, parsed := parseCodexWebsocketError(clientPayload); parsed {
				wsErr = sanitizedWSErr
			}
			if failure, ok := wsErr.(statusErrWithHeaders); ok && videoBridge != nil {
				helps.SanitizeCodexVideoFailure(videoBridge, &failure.msg, &failure.responseBody)
				wsErr = failure
			}
			if sess != nil {
				e.invalidateUpstreamConn(sess, conn, "upstream_error", wsErr)
			}
			helps.RecordAPIWebsocketError(ctx, e.cfg, "upstream_error", wsErr)
			return resp, wsErr
		}
		if originalTerminalErr, ok := codexTerminalStreamError(clientPayload); ok {
			captureCodexWebsocketFailure(captured)
			helps.ClearCodexReasoningReplayOnInvalidSignature(replayScope, originalTerminalErr.code, clientPayload)
			payload = codexauth.SanitizeAgentIdentityErrorBody(authMetadata(auth), payload)
			helps.AppendAPIWebsocketResponse(ctx, e.cfg, videoBridge.SanitizeError(payload))
			normalizedPayload = normalizeCodexCompletion(payload)
			clientPayload = applyCodexIdentityExposeResponsePayload(normalizedPayload, identityState)
			terminalErr := originalTerminalErr
			if sanitizedTerminalErr, parsed := codexTerminalStreamError(clientPayload); parsed {
				terminalErr = sanitizedTerminalErr
			} else {
				terminalErr.msg = string(payload)
				terminalErr.responseBody = string(clientPayload)
			}
			helps.SanitizeCodexVideoFailure(videoBridge, &terminalErr.msg, &terminalErr.responseBody)
			helps.RecordAPIWebsocketError(ctx, e.cfg, "upstream_response_error", terminalErr)
			return resp, terminalErr
		}
		helps.AppendAPIWebsocketResponse(ctx, e.cfg, payload)
		payload = normalizedPayload

		if eventType == "response.created" {
			instructionTurn.Observe(instructionChain, conn, payload)
		}
		if !streamEstablished && eventType != "" && eventType != "error" {
			if !guard.Enforces() {
				helps.ReleaseRequestBodyAfterStreamEstablished(ctx, opts)
			}
			streamEstablished = true
		}
		if eventType == "response.output_item.done" {
			collectCodexOutputItemDone(payload, outputItemsByIndex, &outputItemsFallback)
		}
		completed := isCodexSuccessfulCompletion(payload)
		if completed || helps.IsCodexPartialResponse(payload) {
			if !completed {
				captured.Terminal("incomplete")
			}
			payload = patchCodexCompletedOutput(payload, outputItemsByIndex, outputItemsFallback)
			clientPayload = applyCodexIdentityExposeResponsePayload(payload, identityState)
			if videoBridge != nil {
				clientPayload, err = videoBridge.RestoreEvent(clientPayload)
				if err != nil {
					return resp, err
				}
			}
			if detail, ok := helps.ParseCodexUsage(payload); ok {
				reporter.Publish(ctx, detail)
			}
			reporter.EnsurePublished(ctx)
			publishCodexImageToolUsage(ctx, reporter, clientBodyRef.Bytes(), payload)
			var param any
			clientPayload = multiAgentResponse.Rewrite(clientPayload)
			out := sdktranslator.TranslateNonStream(ctx, to, from, req.Model, originalRef.Bytes(), clientBodyRef.Bytes(), clientPayload, &param)
			if from == sdktranslator.FormatOpenAIResponse {
				out = helps.EnsureResponsesUsageDetails(out)
			}
			if ctx.Err() == nil {
				sess.rememberUsageEffort(conn, reporter, payload)
			}
			if ctx.Err() == nil && isCodexSuccessfulCompletion(payload) {
				instructionTurn.Observe(instructionChain, conn, payload)
				sess.commitMultiAgentResponseForConn(conn, multiAgentResponse)
				searchReplay.Observe(ctx, payload)
				helps.CacheCodexReasoningReplayFromCompleted(replayScope, payload, ctx)
			}
			identityState.transform.ObserveReturned(out)
			resp = cliproxyexecutor.Response{Payload: out, Headers: codexSuccessfulResponseHeaders(auth, upstreamHeaders)}
			return resp, nil
		}
	}
}

func (e *CodexWebsocketsExecutor) ExecuteStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (_ *cliproxyexecutor.StreamResult, err error) {
	ctx = cliproxyexecutor.WithCodexStateSnapshot(ctx)
	if opts.SourceFormat == sdktranslator.FormatCodexLive {
		return nil, helps.CodexLiveNativeRouteError{}
	}
	if opts.SourceFormat == sdktranslator.FormatCodexAlphaSearch {
		return nil, statusErr{code: http.StatusNotImplemented, msg: "Codex search does not support streaming", skipAuthResult: true}
	}
	log.Debugf("Executing Codex WebSocket stream request for model: %s", req.Model)
	if auth == nil {
		return nil, statusErr{code: http.StatusServiceUnavailable, msg: "Codex WebSocket credential is unavailable", skipAuthResult: true}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = contextWithCodexFingerprintPersona(ctx, e.cfg, auth)
	opts, err = e.ensureCodexPreparedSessionIdentity(ctx, req, opts, cliproxyexecutor.RequestOperationStream)
	if err != nil {
		return nil, err
	}
	ctx = helps.WithCodexPromptCacheLogRedaction(ctx, e.codexPreparedSessionIdentity(ctx, req, opts).PromptCacheLog)
	if opts.Alt == "responses/compact" {
		return nil, statusErr{code: http.StatusBadRequest, msg: "streaming not supported for /responses/compact"}
	}

	turn := cliproxyexecutor.WebsocketTurnFromContext(ctx)
	cliproxyexecutor.ObserveWSTransport(ctx, "", "websocket", "", "", "")
	steering := turn != nil && turn.Steering
	if steering && (e.cfg == nil || !e.cfg.Codex.ResponseSteering || executionSessionIDFromOptions(opts) == "" || !cliproxyexecutor.DownstreamWebsocket(ctx)) {
		return nil, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
	}
	baseModel := thinking.ParseSuffix(req.Model).ModelName
	apiKey, baseURL := codexCreds(auth, e.cfg)

	reporter := helps.NewUsageReporter(ctx, e.Identifier(), baseModel, auth, true)
	// The fallback has its own reporter. Its HTTP evidence must settle last.
	handedToHTTP := false
	defer func(ctx context.Context) {
		if !handedToHTTP {
			reporter.TrackFailure(ctx, &err)
		}
	}(ctx)
	reporter.SetCodexClientRequest(req, opts, usage.TransportWebSocket)
	// HTTP fallback must re-prepare the original public tool and replay data.
	fallbackPayload, fallbackOriginal := req.Payload, opts.OriginalRequest
	videoBridge, err := helps.PrepareCodexVideo(ctx, e.cfg, auth, &req, &opts)
	if err != nil {
		return nil, err
	}

	from := opts.SourceFormat
	to := sdktranslator.FromString("codex")
	body := helps.RewriteCodexOrphanDelegationInput(req.Payload, e.codexPreparedSessionIdentity(ctx, req, opts).OrphanDelegationCompatibility)
	userPayload := req.Payload
	if len(opts.OriginalRequest) > 0 {
		userPayload = opts.OriginalRequest
	}

	beforeThinking := body
	body, err = helps.ApplyRequestThinking(body, req, opts, from.String(), to.String(), e.Identifier())
	if err != nil {
		return nil, err
	}

	reporter.ObserveCodexThinking(req.Model, beforeThinking, body)
	requestedModel := helps.PayloadRequestedModel(opts, req.Model)
	body = helps.DefaultCodexParallelToolCalls(body)
	body = normalizeCodexOutputLimit(body, auth)
	body, instructionTurn, err := helps.PrepareCodexSessionInstructions(ctx, e.cfg, auth, req, opts, body, true)
	if err != nil {
		return nil, err
	}
	searchReplay := helps.NewWebSearchReplay(ctx, e.cfg, auth, req, opts)
	body = searchReplay.Restore(body)
	if opts.Alt != "responses/compact" {
		body = searchReplay.RequestResults(body)
	}
	preparedTier := e.codexPreparedSessionIdentity(ctx, req, opts)
	// The working frame is already translated. Match HTTP defaults against
	// the original in the same wire format, before any timeline folding.
	payloadConfigSource := beforeThinking
	if e.cfg != nil && (len(e.cfg.Payload.Default) > 0 || len(e.cfg.Payload.DefaultRaw) > 0) && !bytes.Equal(userPayload, req.Payload) {
		original := userPayload
		if from == sdktranslator.FormatCodex || from == sdktranslator.FormatOpenAIResponse {
			original = helps.RewriteCodexOrphanDelegationInput(original, preparedTier.OrphanDelegationCompatibility)
		}
		payloadConfigSource = helps.TranslateRequestWithAPIKeyModelCompatibility(from, to, baseModel, original, true, helps.APIKeyModelIsCompat(req))
	}
	payloadBody := helps.ApplyCodexPayloadConfigForSource(e.cfg, preparedTier.AllowClientServiceTier, baseModel, to.String(), opts.SourceFormat.String(), body, payloadConfigSource, requestedModel, preparedTier.ServiceTierRule)
	reporter.ObserveCodexPayload(e.cfg, body, payloadBody)
	body = helps.ApplyServiceTierPolicy(ctx, e.cfg, auth, baseModel, userPayload, beforeThinking, payloadBody, preparedTier.ServiceTierRule, reporter)
	payloadConfigSource = nil
	body, err = helps.SetStringIfDifferent(body, "model", baseModel)
	if err != nil {
		return nil, fmt.Errorf("codex websockets executor: set base model in request body: %w", err)
	}
	body, err = e.applyCodexImageToolPolicy(auth, body, opts)
	if err != nil {
		return nil, err
	}
	body = helps.SanitizeCodexInputItemIDs(body)
	body = helps.SanitizeCodexReasoningEncryptedContent(ctx, "codex websockets executor", body, helps.APIKeyModelIsCompat(req))
	body, err = helps.EnsureCodexWebSearchHistoryTool(body, auth, e.codexPreparedSessionIdentity(ctx, req, opts).ResponsesLite.Enabled)
	if err != nil {
		return nil, err
	}
	if err = instructionTurn.CheckFinal(body); err != nil {
		return nil, err
	}
	body = helps.FilterCodexInclude(body, baseURL)
	body = helps.NormalizeCodexToolArguments(body)
	body = helps.NormalizeCodexToolSelection(body)
	body = e.codexPreparedSessionIdentity(ctx, req, opts).ResponsesLite.ApplyBody(body, true)
	multiAgentDeclaresTools := helps.CodexMultiAgentDeclaresTools(body)
	body, multiAgentResponse := helps.OptimizeCodexMultiAgentV2Request(body, e.codexPreparedSessionIdentity(ctx, req, opts).MultiAgentV2, helps.APIKeyModelIsCompat(req))
	replayAuthID := ""
	if auth != nil {
		replayAuthID = auth.ID
	}
	replayNamespace := helps.ReasoningReplayNamespace(ctx, e.Identifier(), replayAuthID, auth.RuntimeInstanceID())
	body, replayScope := helps.ApplyCodexReasoningReplay(ctx, from.String(), replayNamespace, baseModel, userPayload, body, req.Metadata, opts.Metadata, opts.Headers)
	replayOutput := helps.NewCodexReasoningReplayCollector(replayScope)
	if strings.TrimSpace(gjson.GetBytes(body, "previous_response_id").String()) != "" {
		ctx = cliproxyexecutor.WithRequiredUpstreamWebsocket(ctx)
	}

	httpURL := strings.TrimSuffix(baseURL, "/") + "/responses"
	wsURL, err := buildCodexResponsesWebsocketURL(httpURL)
	if err != nil {
		return nil, err
	}

	body, wsHeaders, err := applyCodexPromptCacheHeaders(ctx, from, req, body)
	if err != nil {
		return nil, err
	}
	clientBody := body
	preparedIdentity := e.codexPreparedSessionIdentity(ctx, req, opts).forAuth(auth)
	upstreamBody, identityState := applyCodexPreparedIdentityConfuseBody(e.cfg, auth, userPayload, body, preparedIdentity)
	wsHeaders, err = prepareCodexWebsocketHeadersForURL(ctx, wsHeaders, auth, apiKey, e.cfg, parsedURLOrNil(wsURL), preparedIdentity.Policy)
	if err != nil {
		return nil, err
	}
	if !codexAuthUsesAPIKey(auth) {
		helps.ApplyCodexSoftwarePolicy(wsHeaders, preparedIdentity.Policy, thinking.ParseSuffix(req.Model).ModelName)
	}
	fillCodexProtocolHeaders(wsHeaders, opts.Headers)
	applyCodexIdentityConfuseHeaders(wsHeaders, &identityState)
	upstreamBody, sessionIdentity, err := e.projectCodexSessionIdentity(ctx, auth, req, opts, upstreamBody, &identityState)
	if err != nil {
		return nil, err
	}
	applyCodexSessionIdentityHeaders(wsHeaders, sessionIdentity, true)
	if identityState.transform != nil {
		identityState.transform.MapHeaders(wsHeaders)
	}
	upstreamBody, err = preparedIdentity.PromptCacheKey.ApplyFinal(upstreamBody, wsHeaders)
	if err != nil {
		invalid := codexStreamStatusErr(http.StatusInternalServerError, err.Error(), "invalid_prompt_cache_key", "invalid_request_error", nil)
		invalid.skipAuthResult = true
		return nil, invalid
	}
	if err = helps.ValidateCodexVideo(ctx, auth, req, opts, nil, upstreamBody, nil, videoBridge); err != nil {
		return nil, err
	}
	reporter.SetCodexOutbound(upstreamBody, from.String())
	if err = e.validateCodexHostedImage(auth, upstreamBody, baseModel, wsHeaders, opts); err != nil {
		return nil, err
	}
	// Control frames share the active turn's negotiated route, including a
	// Lite hint originally supplied only in client_metadata.
	steerHeaders := wsHeaders
	if steering && preparedIdentity.ResponsesLite.Enabled {
		steerHeaders = http.Header{}
		steerHeaders.Set(helps.CodexResponsesLiteHeader, "true")
	}
	var tierSource string
	if steering {
		_, tierSource = cliproxyauth.ResolveServiceTierPolicy(ctx, e.cfg, auth, baseModel)
	}
	prepareSteer := func(control []byte) ([]byte, cliproxyexecutor.SteerReasoning, error) {
		prepared, errPrepare := cliproxyauth.PrepareWebsocketSteer(ctx, auth, e.cfg, func(policy cliproxyauth.CodexImageToolPolicy) ([]byte, error) {
			filtered, errPolicy := filterCodexChatImageTools(control, "", policy)
			if errPolicy != nil {
				return nil, errPolicy
			}
			if codexHostedImageOnLite(auth, filtered, baseModel, steerHeaders, "") {
				if errPolicy = validateCodexLiteImageMode(policy.Mode); errPolicy != nil {
					return nil, errPolicy
				}
			}
			// Ordinary controls keep their existing schema. A control explicitly
			// selecting a tier must respect the bound generation's policy.
			if tierSource != "" && gjson.GetBytes(control, "service_tier").Exists() {
				filtered = helps.ApplyServiceTierPolicy(ctx, e.cfg, auth, baseModel, control, nil, filtered, preparedTier.ServiceTierRule, nil)
			}
			return filtered, nil
		})
		if errPrepare != nil {
			return prepared, cliproxyexecutor.SteerReasoning{}, errPrepare
		}
		return prepared, helps.CodexSteerReasoning(prepared), nil
	}
	var initialSteer []byte
	var initialReasoning cliproxyexecutor.SteerReasoning
	if steering && len(turn.InitialSteer) > 0 {
		initialSteer, initialReasoning, err = prepareSteer(turn.InitialSteer)
		if err != nil {
			return nil, err
		}
		// The routing envelope is synthetic. Wait for explicit acceptance.
		reporter.SetCodexSteer(cliproxyexecutor.SteerReasoning{})
		if tierSource != "" && gjson.GetBytes(turn.InitialSteer, "service_tier").Exists() {
			reporter.SetSteerServiceTier(tierSource, &cliproxyexecutor.SteerServiceTier{Client: usage.PayloadServiceTier(turn.InitialSteer), Effective: usage.PayloadServiceTier(initialSteer)})
		}
	}
	syncCodexFrameHeaders(wsHeaders, upstreamBody, auth, true)
	applyCodexRouteHint(wsHeaders, auth, upstreamBody)
	if !codexAuthUsesAPIKey(auth) || preparedIdentity.Policy.ConfuseEffective || helps.CodexHasHandshakeScope(wsHeaders) {
		ctx = helps.WithCodexIdentityConnection(ctx, preparedIdentity.Policy, wsHeaders)
	}
	ctx = helps.WithCodexCacheSession(ctx, preparedIdentity.PromptCacheKey)
	ctx = helps.WithCodexRequestScope(ctx, preparedIdentity.RequestScope, gjson.GetBytes(upstreamBody, "model").String())
	ensureCodexTurnStateHeader(wsHeaders, opts.Headers)
	guardCodexTurnStatePolicy(preparedIdentity.Policy.TurnStatePolicy, auth, wsHeaders)
	releasedOriginalPayload := slimCodexOriginalPayloadForTranslation(from, userPayload)
	releasedClientBody := slimCodexBodyForStreamUsage(clientBody)
	originalRef, clientBodyRef, unregisterClientBodies := codexStreamBodyRefs(ctx, opts, userPayload, clientBody, releasedOriginalPayload, releasedClientBody)
	_, upstreamRef, unregisterUpstreamBody := codexStreamBodyRefs(ctx, opts, nil, upstreamBody, nil, slimCodexBodyForStreamUsage(upstreamBody))
	fallbackPayloadRef, fallbackOriginalRef, unregisterFallbackBodies := codexStreamBodyRefs(ctx, opts, fallbackPayload, fallbackOriginal, nil, nil)
	fallbackPayload, fallbackOriginal = nil, nil
	dropCodexRawRequestCopies(&req, &opts)
	cleanupBodies := func() {
		unregisterFallbackBodies()
		unregisterClientBodies()
		unregisterUpstreamBody()
		fallbackPayloadRef.Release()
		fallbackOriginalRef.Release()
		originalRef.Release()
		clientBodyRef.Release()
		upstreamRef.Release()
	}
	body = nil
	clientBody = nil
	upstreamBody = nil
	userPayload = nil

	var authID, authLabel, authType, authValue string
	authID = auth.ID
	authLabel = auth.Label
	authType, authValue = auth.AccountInfo()

	executionSessionID := executionSessionIDFromOptions(opts)
	var sess *codexWebsocketSession
	if executionSessionID != "" {
		sess = e.getOrCreateSession(executionSessionID)
		if sess != nil {
			sess.reqMu.Lock()
		}
	}

	var bootstrapDisconnect *helps.CodexBootstrapDisconnectGate
	if sess != nil && (preparedIdentity.StreamBootstrapBuffering || opts.ResponseGuard != nil && opts.ResponseGuard.Config.Enabled) {
		bootstrapDisconnect = helps.NewCodexBootstrapDisconnectGate(sess.notifyUpstreamDisconnect)
		sess.connMu.Lock()
		sess.bootstrapDisconnectGate = bootstrapDisconnect
		sess.connMu.Unlock()
		defer func() {
			sess.connMu.Lock()
			if sess.bootstrapDisconnectGate == bootstrapDisconnect {
				sess.bootstrapDisconnectGate = nil
			}
			sess.connMu.Unlock()
			bootstrapDisconnect.Finish(false)
		}()
	}
	wsReqBody := buildCodexWebsocketRequestBody(upstreamRef.Bytes())
	wsReqLog := helps.UpstreamRequestLog{
		URL:       wsURL,
		Method:    "WEBSOCKET",
		Headers:   wsHeaders.Clone(),
		Body:      instructionTurn.LogBody(wsReqBody),
		Provider:  e.Identifier(),
		AuthID:    authID,
		AuthLabel: authLabel,
		AuthType:  authType,
		AuthValue: authValue,
	}

	conn, respHS, errDial := e.ensureUpstreamConn(ctx, auth, sess, authID, wsURL, wsHeaders, req.Model)
	var upstreamHeaders http.Header
	if errDial != nil {
		if sess != nil {
			sess.reqMu.Unlock()
		}
		helps.RecordAPIWebsocketRequest(ctx, e.cfg, wsReqLog)
		bodyErr := websocketHandshakeBody(respHS)
		captureCodexWebsocketHandshakeError(ctx, wsHeaders, respHS, videoBridge.SanitizeError(bodyErr), errDial)
		if respHS != nil && respHS.StatusCode >= 400 {
			reporter.ObserveHTTPResponse(respHS.StatusCode, respHS.Header)
			reporter.ObserveCodexResponse(bodyErr, "json")
		}
		bodyErr = codexauth.SanitizeAgentIdentityErrorBody(authMetadata(auth), bodyErr)
		if respHS != nil {
			helps.RecordAPIWebsocketUpgradeRejection(ctx, e.cfg, websocketUpgradeRequestLog(wsReqLog), respHS.StatusCode, respHS.Header.Clone(), videoBridge.SanitizeError(bodyErr))
		}
		if !steering && !cliproxyexecutor.RequiredUpstreamWebsocket(ctx) && !cliproxyexecutor.SingleAttempt(ctx) && respHS != nil && respHS.StatusCode == http.StatusUpgradeRequired && helps.ClassifyCodexLimit(bodyErr) == helps.CodexNoLimit {
			fallbackReq, fallbackOpts := req, opts
			fallbackReq.Payload = fallbackPayloadRef.Bytes()
			fallbackOpts.OriginalRequest = fallbackOriginalRef.Bytes()
			if helps.RequestBodyReplayable(ctx, opts) {
				cleanupBodies()
				// WebSocket streaming receives an already translated Responses frame.
				handedToHTTP = true
				turn.MarkHTTPFallback()
				cliproxyexecutor.ObserveWSTransport(ctx, "", "http", "", "", "fallback")
				return e.CodexExecutor.executeStream(ctx, auth, fallbackReq, fallbackOpts, true)
			}
		}
		if respHS != nil && respHS.StatusCode > 0 {
			cleanupBodies()
			failure := newCodexWebsocketHandshakeStatusErr(respHS.StatusCode, bodyErr, respHS.Header)
			helps.SanitizeCodexVideoFailure(videoBridge, &failure.msg, &failure.responseBody)
			return nil, failure
		}
		helps.RecordAPIWebsocketError(ctx, e.cfg, "dial", errDial)
		cleanupBodies()
		return nil, errDial
	}
	var instructionChain *helps.CodexInstructionChain
	if sess != nil {
		instructionChain = &sess.instructionChain
	}
	if err = instructionTurn.Bind(instructionChain, conn); err != nil {
		captureCodexWebsocketHandshakeError(ctx, wsHeaders, respHS, nil, err)
		if sess == nil {
			_ = conn.Close()
		}
		if sess != nil {
			sess.reqMu.Unlock()
		}
		cleanupBodies()
		return nil, err
	}
	wsReqBody = helps.ApplyCodexTimeContext(ctx, e.regions, auth, e.websocketTimeRoute(sess, conn, auth, httpURL), wsReqBody, preparedIdentity.TimeContext, false)
	if len(initialSteer) > 0 {
		wsReqBody = initialSteer
	}
	wsReqLog.Body = instructionTurn.LogBody(wsReqBody)
	helps.RecordAPIWebsocketRequest(ctx, e.cfg, wsReqLog)
	recordAPIWebsocketHandshake(ctx, e.cfg, respHS)
	if respHS != nil {
		upstreamHeaders = respHS.Header.Clone()
	}
	unregisterFallbackBodies()
	fallbackPayloadRef.Release()
	fallbackOriginalRef.Release()

	if sess == nil {
		logCodexWebsocketConnected(executionSessionID, authID, wsURL, helps.CodexPromptCacheLogRedactor(ctx))
	}

	var readCh chan codexWebsocketRead
	if sess != nil {
		readCh = make(chan codexWebsocketRead, 4096)
		sess.setActiveForConn(readCh, conn)
	}

	if !multiAgentDeclaresTools {
		multiAgentResponse = sess.multiAgentResponseForConn(conn)
	}
	reporter.StartResponseTTFT()
	captured, errSend := writeCurrentCodexWebsocketMessage(ctx, auth, sess, conn, wsReqBody, wsHeaders, respHS)
	if errSend != nil {
		if steering || cliproxyexecutor.RequiredUpstreamWebsocket(ctx) {
			if sess != nil {
				e.invalidateUpstreamConnWithoutDisconnectNotify(sess, conn, "send_error", errSend)
				sess.clearActiveForConn(readCh, conn)
				sess.reqMu.Unlock()
			} else {
				_ = conn.Close()
			}
			cleanupBodies()
			return nil, codexWebsocketContinuationError(ctx, auth, errSend)
		}
		helps.RecordAPIWebsocketError(ctx, e.cfg, "send", errSend)
		if sess != nil {
			e.invalidateUpstreamConn(sess, conn, "send_error", errSend)
			if !helps.CanRedialCodexWebsocket(errSend) || cliproxyexecutor.SingleAttempt(ctx) || !helps.RequestBodyReplayable(ctx, opts) {
				sess.clearActiveForConn(readCh, conn)
				sess.reqMu.Unlock()
				cleanupBodies()
				return nil, errSend
			}

			// Retry once with a new websocket connection for the same execution session.
			connRetry, respHSRetry, errDialRetry := e.ensureUpstreamConn(ctx, auth, sess, authID, wsURL, wsHeaders, req.Model)
			if errDialRetry != nil || connRetry == nil {
				captureCodexWebsocketHandshakeError(ctx, wsHeaders, respHSRetry, nil, errDialRetry)
				closeHTTPResponseBody(respHSRetry, "codex websockets executor: close handshake response body error")
				helps.RecordAPIWebsocketError(ctx, e.cfg, "dial_retry", errDialRetry)
				sess.clearActiveForConn(readCh, conn)
				sess.reqMu.Unlock()
				cleanupBodies()
				return nil, errDialRetry
			}
			readCh = sess.replaceActiveForConn(readCh, conn, connRetry)
			wsReqBodyRetry := buildCodexWebsocketRequestBody(upstreamRef.Bytes())
			wsReqBodyRetry = helps.ApplyCodexTimeContext(ctx, e.regions, auth, e.websocketTimeRoute(sess, connRetry, auth, httpURL), wsReqBodyRetry, preparedIdentity.TimeContext, false)
			helps.RecordAPIWebsocketRequest(ctx, e.cfg, helps.UpstreamRequestLog{
				URL:       wsURL,
				Method:    "WEBSOCKET",
				Headers:   wsHeaders.Clone(),
				Body:      instructionTurn.LogBody(wsReqBodyRetry),
				Provider:  e.Identifier(),
				AuthID:    authID,
				AuthLabel: authLabel,
				AuthType:  authType,
				AuthValue: authValue,
			})
			recordAPIWebsocketHandshake(ctx, e.cfg, respHSRetry)
			if respHSRetry != nil {
				upstreamHeaders = respHSRetry.Header.Clone()
			}
			if !multiAgentDeclaresTools {
				multiAgentResponse = sess.multiAgentResponseForConn(connRetry)
			}
			var errSendRetry error
			captured, errSendRetry = writeCurrentCodexWebsocketMessage(ctx, auth, sess, connRetry, wsReqBodyRetry, wsHeaders, respHSRetry)
			if errSendRetry != nil {
				helps.RecordAPIWebsocketError(ctx, e.cfg, "send_retry", errSendRetry)
				e.invalidateUpstreamConn(sess, connRetry, "send_error", errSendRetry)
				sess.clearActiveForConn(readCh, connRetry)
				sess.reqMu.Unlock()
				cleanupBodies()
				return nil, errSendRetry
			}
			conn = connRetry
			wsReqBodyRetry = nil
		} else {
			logCodexWebsocketDisconnected(executionSessionID, authID, wsURL, "send_error", errSend, helps.CodexPromptCacheLogRedactor(ctx))
			if errClose := conn.Close(); errClose != nil {
				log.Errorf("codex websockets executor: close websocket error: %v", errClose)
			}
			cleanupBodies()
			return nil, errSend
		}
	} else if len(initialSteer) == 0 {
		sess.inheritUsageEffort(conn, reporter, wsReqBody, "")
	}
	if turn != nil {
		connection, recovery := "reused", ""
		if respHS != nil || errSend != nil {
			connection = "new"
			turn.MarkConnectionChanged()
			if errSend != nil || turn.PreviousAuthID == authID {
				recovery = "reconnected"
			}
		}
		cliproxyexecutor.ObserveWSTransport(ctx, "", "websocket", "", connection, recovery)
	}
	reporter.MarkCodexFrameSent()
	wsReqBody = nil

	// Bootstrap failures return synchronously. An established stream owns
	// its send until the reader exits, independently of this function's return.
	if captured != nil {
		defer func() {
			if err != nil {
				captured.Finish(err)
			}
		}()
	}
	out := make(chan cliproxyexecutor.StreamChunk, cliproxyexecutor.StreamBufferSize)
	guard := e.newWebsocketResponseGuard(ctx, auth, sess, conn, req.Model, opts, true, wsHeaders, upstreamHeaders)
	var bootstrapFrames []codexWebsocketRead
	bootstrapEnabled := preparedIdentity.StreamBootstrapBuffering && !cliproxyexecutor.RequiredUpstreamWebsocket(ctx)
	if !steering && (bootstrapEnabled && helps.RequestBodyReplayable(ctx, opts) || guard.Enforces()) {
		var probe helps.CodexBootstrapProbe
		if bootstrapEnabled {
			probe = helps.NewCodexBootstrapProbe(preparedIdentity.StreamBootstrapTimeout)
		}
		bufferedBytes := 0
		for guard.Enforces() || helps.RequestBodyReplayable(ctx, opts) {
			msgType, payload, errRead := readCodexWebsocketFrame(ctx, sess, conn, readCh, captured)
			if msgType == websocket.TextMessage && len(payload) > 0 {
				helps.ObserveCodexWebsocketQuota(ctx, auth, payload)
				if isCodexSuccessfulCompletion(normalizeCodexCompletion(payload)) {
					e.observeManagedWebsocketState(ctx, auth, sess, conn, req.Model, wsHeaders, upstreamHeaders, payload)
				}
				helps.ObserveResponsesTokenEvent(reporter, payload)
			}
			if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent != nil {
				errRead = errCurrent
			}
			bootstrapFrames = append(bootstrapFrames, codexWebsocketRead{msgType: msgType, payload: payload, err: errRead})
			bufferedBytes += len(payload)
			if errRead != nil || msgType != websocket.TextMessage {
				break
			}
			hold, overloadStatus := probe.Observe(payload)
			if overloadStatus != 0 && bootstrapEnabled && helps.RequestBodyReplayable(ctx, opts) {
				captureCodexWebsocketFailure(captured)
				_ = guard.Observe(payload, false)
				for _, frame := range bootstrapFrames {
					reporter.ObserveCodexResponse(frame.payload, "")
				}
				upstreamError := codexauth.SanitizeAgentIdentityErrorBody(authMetadata(auth), payload)
				helps.AppendAPIWebsocketResponse(ctx, e.cfg, videoBridge.SanitizeError(upstreamError))
				clientError := applyCodexIdentityExposeResponsePayload(upstreamError, identityState)
				bootstrapErr := newCodexBootstrapStatusErr(overloadStatus, clientError, parseCodexWebsocketErrorHeaders(payload))
				helps.SanitizeCodexVideoFailure(videoBridge, &bootstrapErr.msg, &bootstrapErr.responseBody)
				if bootstrapDisconnect != nil {
					bootstrapDisconnect.Finish(true)
				}
				if sess != nil {
					// This connection is discarded for an ordinary retry, not a
					// downstream lifecycle failure. Keep the downstream session open.
					e.invalidateUpstreamConnWithoutDisconnectNotify(sess, conn, "bootstrap_overload", bootstrapErr)
					sess.clearActiveForConn(readCh, conn)
					sess.reqMu.Unlock()
				} else if errClose := conn.Close(); errClose != nil {
					log.Errorf("codex websockets executor: close bootstrap connection error: %v", errClose)
				}
				cleanupBodies()
				return nil, bootstrapErr
			}
			boundary := !hold || bufferedBytes >= helps.CodexBootstrapMaxBytes
			if errGuard := guard.Observe(payload, boundary); errGuard != nil {
				if bootstrapDisconnect != nil {
					bootstrapDisconnect.Finish(true)
				}
				if sess != nil {
					e.invalidateUpstreamConnWithoutDisconnectNotify(sess, conn, "response_guard", errGuard)
					sess.clearActiveForConn(readCh, conn)
					sess.reqMu.Unlock()
				} else {
					_ = conn.Close()
				}
				cleanupBodies()
				return nil, errGuard
			}
			if probe.TimedOut() {
				out <- cliproxyexecutor.BootstrapCommitStreamChunk()
			}
			if boundary || !helps.RequestBodyReplayable(ctx, opts) {
				break
			}
		}
	}
	if turn != nil && sess != nil {
		turn.BindWithSteerUsage(cliproxyexecutor.WebsocketBinding{AuthID: auth.ID, InstanceID: auth.RuntimeInstanceID(), Model: baseModel}, prepareSteer, func(control []byte) error {
			if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent != nil {
				return errCurrent
			}
			if active, _ := sess.activeForConn(conn); active != readCh {
				return cliproxyexecutor.ErrNoActiveResponse
			}
			stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
			defer stop()
			extendCodexWebsocketReadDeadline(conn)
			// Controls are separate writes on the live connection. Their
			// asynchronous events remain part of this turn's incoming stream.
			controlSend := requestcapture.OpenControl(ctx, control)
			errWrite := sess.writeMessage(conn, websocket.TextMessage, control)
			if controlSend != nil {
				if errWrite == nil {
					controlSend.Response(http.StatusSwitchingProtocols, nil)
				}
				controlSend.Finish(errWrite)
			}
			return errWrite
		}, initialReasoning)
		if steering {
			helps.ReleaseRequestBodyAfterStreamEstablished(ctx, opts)
			out <- cliproxyexecutor.BootstrapCommitStreamChunk()
		}
	}
	go func() {
		if turn != nil {
			defer turn.Detach()
		}
		reporter, reportCtx := reporter, ctx
		terminateReason := "completed"
		var terminateErr error

		defer close(out)
		if captured != nil {
			defer func() { captured.Finish(terminateErr) }()
		}
		defer func() { guard.Finish(terminateErr) }()
		defer cleanupBodies()
		defer func() {
			if sess != nil {
				sess.clearActiveForConn(readCh, conn)
				sess.reqMu.Unlock()
				return
			}
			logCodexWebsocketDisconnected(executionSessionID, authID, wsURL, terminateReason, terminateErr, helps.CodexPromptCacheLogRedactor(ctx))
			if errClose := conn.Close(); errClose != nil {
				log.Errorf("codex websockets executor: close websocket error: %v", errClose)
			}
		}()

		send := func(chunk cliproxyexecutor.StreamChunk) bool {
			if chunk.Err != nil {
				captured.Finish(chunk.Err)
			}
			guard.Finish(chunk.Err)
			if ctx == nil {
				out <- chunk
				if chunk.Err == nil && len(chunk.Payload) > 0 {
					guard.Commit()
					identityState.transform.ObserveReturned(chunk.Payload)
				}
				return true
			}
			select {
			case out <- chunk:
				if chunk.Err == nil && len(chunk.Payload) > 0 {
					guard.Commit()
					identityState.transform.ObserveReturned(chunk.Payload)
				}
				return true
			case <-ctx.Done():
				reporter.PublishDeliveryFailure(reportCtx, ctx.Err())
				return false
			}
		}

		var param any
		claudeInputTokens := helps.ClaudeInputTokenState{Estimate: preparedIdentity.ClaudeInputTokensEstimate}
		streamEstablished := false
		initialSteer := steering && len(turn.InitialSteer) != 0
		detachedSteer := false
		observeUpstream := func(payload []byte) {
			helps.ObserveCodexWebsocketQuota(ctx, auth, payload)
			if isCodexSuccessfulCompletion(normalizeCodexCompletion(payload)) {
				e.observeManagedWebsocketState(ctx, auth, sess, conn, req.Model, wsHeaders, upstreamHeaders, payload)
			}
		}
		repairOutputIDs := from != sdktranslator.FormatOpenAIResponse || !metadataBool(opts.Metadata, cliproxyexecutor.TrustUpstreamSSEMetadataKey)
		outputIdentities := make(map[int64][]byte)
		for {
			if ctx != nil && ctx.Err() != nil {
				terminateReason = "context_done"
				terminateErr = ctx.Err()
				reporter.PublishFailure(reportCtx, ctx.Err())
				_ = send(cliproxyexecutor.StreamChunk{Err: ctx.Err()})
				return
			}
			var msgType int
			var payload []byte
			var errRead error
			if len(bootstrapFrames) > 0 {
				frame := bootstrapFrames[0]
				bootstrapFrames[0] = codexWebsocketRead{}
				bootstrapFrames = bootstrapFrames[1:]
				msgType, payload, errRead = frame.msgType, frame.payload, frame.err
			} else {
				msgType, payload, errRead = readCodexWebsocketFrame(ctx, sess, conn, readCh, captured)
				if !steering && errRead == nil && msgType == websocket.TextMessage {
					observeUpstream(payload)
				}
			}
			if errRead != nil {
				if sess != nil && ctx != nil && ctx.Err() != nil {
					terminateReason = "context_done"
					terminateErr = ctx.Err()
					reporter.PublishFailure(reportCtx, ctx.Err())
					_ = send(cliproxyexecutor.StreamChunk{Err: ctx.Err()})
					return
				}
				reporter.ObserveCodexReadError(reportCtx, errRead)
				mappedErr := mapCodexWebsocketReadError(errRead)
				terminateReason = "read_error"
				terminateErr = mappedErr
				helps.RecordAPIWebsocketError(ctx, e.cfg, "read", mappedErr)
				reporter.PublishFailure(reportCtx, mappedErr)
				_ = send(cliproxyexecutor.StreamChunk{Err: mappedErr})
				return
			}
			if msgType != websocket.TextMessage {
				if msgType == websocket.BinaryMessage {
					unexpectedErr := codexWebsocketBinaryError(len(payload))
					terminateReason = "unexpected_binary"
					terminateErr = unexpectedErr
					helps.RecordAPIWebsocketError(ctx, e.cfg, "unexpected_binary", unexpectedErr)
					reporter.PublishFailure(reportCtx, unexpectedErr)
					if sess != nil {
						e.invalidateUpstreamConn(sess, conn, "unexpected_binary", unexpectedErr)
					}
					_ = send(cliproxyexecutor.StreamChunk{Err: unexpectedErr})
					return
				}
				continue
			}

			payload = bytes.TrimSpace(payload)
			if len(payload) == 0 {
				continue
			}
			// A text message is one complete response event. Check it before
			// changing turn state or accepting a terminal for a reusable connection.
			if from == sdktranslator.FormatOpenAIResponse {
				event := codexWebsocketEventJSON(payload)
				if event == nil {
					failure := codexStreamStatusErr(http.StatusBadGateway, "invalid JSON in Codex WebSocket message", "invalid_response", "server_error", nil)
					if isCodexCompletionType(helps.CodexResponseEventType(payload)) {
						// Preserve the same terminal error contract as the SSE path.
						failure, _ = codexTerminalStreamError(payload)
					}
					failure.skipAuthResult = true
					terminateReason, terminateErr = "invalid_message", failure
					// A delayed completion from this turn must never reach the next one.
					if sess != nil {
						e.invalidateUpstreamConnWithoutDisconnectNotify(sess, conn, terminateReason, failure)
					}
					reporter.PublishFailure(reportCtx, failure)
					_ = send(cliproxyexecutor.StreamChunk{Err: failure})
					return
				}
				payload = event
			}
			eventType := helps.CodexResponseEventType(payload)
			progress, action := turn.ObserveFrame(eventType, payload)
			if action == cliproxyexecutor.WebsocketDuplicateTerminal {
				continue
			}
			if steering {
				observeUpstream(payload)
			}
			if progress.Control {
				if action == cliproxyexecutor.WebsocketLateSteerAccepted {
					// Keep the current reporter's timing and response evidence.
					// An idle steer already owns its dispatcher's diagnostics.
					if detachedSteer {
						diagnostics := turn.SteerDiagnostics()
						reportCtx = cliproxyexecutor.WithRequestExecutionDiagnostics(reportCtx, diagnostics)
						reporter.SetExecutionDiagnostics(diagnostics)
					}
					reporter.SetCodexSteer(progress.SteerReasoning)
					reporter.MarkCodexFrameSent()
					sess.inheritUsageEffort(conn, reporter, nil, turn.AcceptedSteerParent())
				}
				helps.AppendAPIWebsocketResponse(ctx, e.cfg, payload)
				if progress.Finished && eventType == "response.steer.failed" {
					captured.Terminal("failed")
				}
				if !send(cliproxyexecutor.StreamChunk{Payload: encodeCodexWebsocketFrame(payload)}) {
					terminateErr = ctx.Err()
					return
				}
				if progress.Finished {
					return
				}
				continue
			}
			if progress.Successor {
				if initialSteer {
					// The dispatcher already captured the idle steer, even if
					// connection metadata arrived before response.created.
					initialSteer = false
					reporter.SetCodexSteer(progress.SteerReasoning)
				} else {
					detachedSteer = true
					reportCtx = logging.WithRequestID(ctx, logging.GenerateRequestID())
					reportCtx = usage.WithCorrelation(reportCtx, progress.CorrelationIDs)
					// Scope both the reporter and its usage plugins to this successor.
					reportCtx = cliproxyexecutor.WithRequestExecutionDiagnostics(reportCtx, turn.SteerDiagnostics())
					reporter = helps.NewUsageReporter(reportCtx, e.Identifier(), baseModel, auth, true)
					reporter.SetRequestUsageOutcome(nil)
					reporter.SetCodexSteerSuccessor(clientBodyRef.Bytes(), progress.SteerReasoning)
					if tierSource != "" {
						reporter.SetSteerServiceTier(tierSource, progress.SteerTier)
					}
					reporter.StartResponseTTFT()
				}
				reporter.MarkCodexFrameSent()
				if parent := turn.AcceptedSteerParent(); parent != "" {
					sess.inheritUsageEffort(conn, reporter, nil, parent)
				}
				clear(outputIdentities)
				replayOutput = helps.NewCodexReasoningReplayCollector(replayScope)
				param = nil
			}
			reporter.ObserveCodexResponse(payload, eventType)
			if errGuard := guard.Observe(payload, steering && !streamEstablished); errGuard != nil {
				terminateReason, terminateErr = "response_guard", errGuard
				if sess != nil {
					e.invalidateUpstreamConnWithoutDisconnectNotify(sess, conn, "response_guard", errGuard)
				}
				reporter.PublishFailure(reportCtx, errGuard)
				_ = send(cliproxyexecutor.StreamChunk{Err: errGuard})
				return
			}
			helps.ObserveResponsesTokenEvent(reporter, payload)
			normalizedPayload := normalizeCodexCompletion(payload)
			clientPayload := applyCodexIdentityExposeResponsePayload(normalizedPayload, identityState)
			if originalWSErr, ok := parseCodexWebsocketError(clientPayload); ok {
				captureCodexWebsocketFailure(captured)
				helps.ClearCodexReasoningReplayOnInvalidSignature(replayScope, helps.CodexTerminalHTTPStatus(clientPayload), clientPayload)
				payload = codexauth.SanitizeAgentIdentityErrorBody(authMetadata(auth), payload)
				helps.AppendAPIWebsocketResponse(ctx, e.cfg, videoBridge.SanitizeError(payload))
				normalizedPayload = normalizeCodexCompletion(payload)
				clientPayload = applyCodexIdentityExposeResponsePayload(normalizedPayload, identityState)
				wsErr := codexWebsocketErrorWithSanitizedMessage(originalWSErr, payload)
				if sanitizedWSErr, parsed := parseCodexWebsocketError(clientPayload); parsed {
					wsErr = sanitizedWSErr
				}
				if failure, ok := wsErr.(statusErrWithHeaders); ok && videoBridge != nil {
					helps.SanitizeCodexVideoFailure(videoBridge, &failure.msg, &failure.responseBody)
					wsErr = failure
				}
				terminateReason = "upstream_error"
				terminateErr = wsErr
				helps.RecordAPIWebsocketError(ctx, e.cfg, "upstream_error", wsErr)
				helps.PublishCodexTerminalFailure(reportCtx, reporter, payload, progress, wsErr)
				if sess != nil {
					// A rejection is delivered through the stream. Notifying the
					// socket observer here would race the scheduler and close a
					// healthy downstream connection before failover or replay.
					if turn != nil && !steering {
						e.invalidateUpstreamConnWithoutDisconnectNotify(sess, conn, "upstream_error", wsErr)
					} else {
						e.invalidateUpstreamConn(sess, conn, "upstream_error", wsErr)
					}
				}
				_ = send(cliproxyexecutor.StreamChunk{Err: wsErr})
				return
			}
			controlEnd := helps.CodexControlTerminal(eventType, payload, progress)
			if originalTerminalErr, ok := codexTerminalStreamError(clientPayload); ok && !controlEnd {
				captureCodexWebsocketFailure(captured)
				helps.ClearCodexReasoningReplayOnInvalidSignature(replayScope, originalTerminalErr.code, clientPayload)
				payload = codexauth.SanitizeAgentIdentityErrorBody(authMetadata(auth), payload)
				helps.AppendAPIWebsocketResponse(ctx, e.cfg, videoBridge.SanitizeError(payload))
				normalizedPayload = normalizeCodexCompletion(payload)
				clientPayload = applyCodexIdentityExposeResponsePayload(normalizedPayload, identityState)
				terminalErr := originalTerminalErr
				if sanitizedTerminalErr, parsed := codexTerminalStreamError(clientPayload); parsed {
					terminalErr = sanitizedTerminalErr
				} else {
					terminalErr.msg = string(payload)
					terminalErr.responseBody = string(clientPayload)
				}
				helps.SanitizeCodexVideoFailure(videoBridge, &terminalErr.msg, &terminalErr.responseBody)
				terminateReason = "upstream_response_error"
				terminateErr = terminalErr
				if headers := parseCodexWebsocketErrorHeaders(clientPayload); len(headers) != 0 {
					terminalErr.applyCodexFailure(clientPayload, headers)
					terminateErr = statusErrWithHeaders{statusErr: terminalErr, headers: headers}
				}
				helps.RecordAPIWebsocketError(ctx, e.cfg, "upstream_response_error", terminateErr)
				helps.PublishCodexTerminalFailure(reportCtx, reporter, payload, progress, terminateErr)
				_ = send(cliproxyexecutor.StreamChunk{Err: terminateErr})
				return
			}
			helps.AppendAPIWebsocketResponse(ctx, e.cfg, payload)
			payload = normalizedPayload

			searchReplay.Observe(ctx, payload)
			replayOutput.Observe(payload)

			if eventType == "response.created" {
				instructionTurn.Observe(instructionChain, conn, payload)
			}
			if !streamEstablished && eventType != "" && eventType != "error" {
				helps.ReleaseRequestBodyAfterStreamEstablished(ctx, opts)
				streamEstablished = true
			}
			if videoBridge != nil {
				var errRestore error
				clientPayload, errRestore = videoBridge.RestoreEvent(clientPayload)
				if errRestore != nil {
					terminateReason, terminateErr = "client_video", errRestore
					if sess != nil {
						e.invalidateUpstreamConnWithoutDisconnectNotify(sess, conn, "client_video", errRestore)
					}
					reporter.PublishFailure(reportCtx, errRestore)
					_ = send(cliproxyexecutor.StreamChunk{Err: errRestore})
					return
				}
				if clientPayload == nil {
					continue
				}
			}
			if controlEnd || isCodexSuccessfulCompletion(payload) || helps.IsCodexPartialResponse(payload) {
				if captured != nil && !progress.Continue {
					switch {
					case controlEnd && progress.Interrupted:
						captured.Finish(context.Canceled)
					case gjson.GetBytes(payload, "type").Str == "response.incomplete":
						captured.Terminal("incomplete")
					}
				}
				if repairOutputIDs && videoBridge == nil {
					payload = helps.HydrateCodexOutputItemIDs(payload, outputIdentities)
					clientPayload = applyCodexIdentityExposeResponsePayload(payload, identityState)
				}
				if controlEnd {
					if detail, ok := helps.ParseCodexUsage(payload); ok {
						reporter.Observe(detail)
					}
					observeCodexImageToolUsage(reporter, clientBodyRef.Bytes(), payload)
					// The upstream has settled this turn even if downstream delivery blocks.
					reporter.EnsurePublished(reportCtx)
				} else {
					publishCodexStreamUsage(reporter, clientBodyRef.Bytes(), payload)
				}
			} else if repairOutputIDs && eventType == "response.output_item.done" {
				helps.CollectCodexOutputIdentity(payload, outputIdentities)
			}

			clientPayload = multiAgentResponse.Rewrite(clientPayload)
			if from == sdktranslator.FormatOpenAIResponse && !metadataBool(opts.Metadata, cliproxyexecutor.TrustUpstreamSSEMetadataKey) {
				clientPayload = helps.EnsureResponsesUsageDetails(clientPayload)
			}
			var line []byte
			if from == sdktranslator.FormatOpenAIResponse {
				line = encodeCodexWebsocketFrame(clientPayload)
			} else {
				line = encodeCodexWebsocketAsSSE(clientPayload)
			}
			chunks := sdktranslator.TranslateStream(ctx, to, from, req.Model, originalRef.Bytes(), clientBodyRef.Bytes(), line, &param)
			chunks = claudeInputTokens.Apply(chunks)
			for i := range chunks {
				if !send(cliproxyexecutor.StreamChunk{Payload: chunks[i]}) {
					terminateReason = "context_done"
					terminateErr = ctx.Err()
					return
				}
			}
			if controlEnd || isCodexSuccessfulCompletion(payload) || helps.IsCodexPartialResponse(payload) {
				// An interrupted parent is not reusable. A steered parent may
				// supply an update or observed deadline to its accepted successor.
				if (!controlEnd || progress.Continue) && ctx.Err() == nil {
					sess.rememberUsageEffort(conn, reporter, payload)
				}
				if ctx.Err() == nil && isCodexSuccessfulCompletion(payload) {
					instructionTurn.Observe(instructionChain, conn, payload)
					sess.commitMultiAgentResponseForConn(conn, multiAgentResponse)
				}
				if !controlEnd {
					reporter.EnsurePublished(reportCtx)
				}
				if progress.Continue {
					continue
				}
				if metadataBool(opts.Metadata, cliproxyexecutor.StreamTerminalMarkerMetadataKey) {
					if !send(cliproxyexecutor.SuccessfulStreamTerminalChunk()) {
						terminateReason = "context_done"
						terminateErr = ctx.Err()
						return
					}
				}
				if isCodexSuccessfulCompletion(payload) {
					replayOutput.Commit(ctx, payload)
				}
				return
			}
		}
	}()

	return &cliproxyexecutor.StreamResult{Headers: codexSuccessfulResponseHeaders(auth, upstreamHeaders), Chunks: out}, nil
}

func (e *CodexWebsocketsExecutor) dialCodexWebsocket(ctx context.Context, auth *cliproxyauth.Auth, wsURL string, headers http.Header) (*websocket.Conn, *http.Response, error) {
	if codexauth.IsAgentIdentityMetadata(authMetadata(auth)) {
		headers = headers.Clone()
		if headers == nil {
			headers = make(http.Header)
		}
		authorization, errAuthorization := codexauth.AuthorizationHeader(authMetadata(auth), "", time.Now())
		if errAuthorization != nil {
			return nil, nil, fmt.Errorf("codex websockets executor: build dial authorization: %w", errAuthorization)
		}
		headers.Set("Authorization", authorization)
	}
	dialer := newProxyAwareWebsocketDialer(ctx, e.cfg, auth)
	dialer.HandshakeTimeout = codexResponsesWebsocketHandshakeTO
	writeCompression := false
	if e.cfg != nil && e.cfg.Codex.WebsocketCompression != nil {
		writeCompression = *e.cfg.Codex.WebsocketCompression
		dialer.EnableCompression = writeCompression
	}
	if ctx == nil {
		ctx = context.Background()
	}
	headers, storeCookies, errCookies := helps.PrepareAutoCookieHandshake(ctx, e.cfg, auth, wsURL, headers)
	if errCookies != nil {
		return nil, nil, errCookies
	}
	conn, resp, err := dialer.DialContext(ctx, wsURL, headers)
	if err != nil && resp == nil {
		// No HTTP response exists. Record only an actual dial, never a
		// local policy or replay check rejected before DialContext.
		requestcapture.OpenSend(ctx, "WS", headers, []byte{}).Finish(err)
	}
	storeCookies(resp)
	if resp != nil {
		helps.ObserveCodexHTTPQuota(ctx, auth, resp.Header)
	}
	helps.ObserveUpstreamWebsocketDial(ctx, resp, err)
	if conn != nil {
		// Gorilla writes compressed frames only after successful negotiation.
		conn.EnableWriteCompression(writeCompression)
	}
	return conn, resp, err
}

// DialCodexLiveWebsocket keeps native realtime traffic outside Responses state.
// Browser credential-bearing subprotocols are never forwarded to the upstream.
func (e *CodexExecutor) DialCodexLiveWebsocket(ctx context.Context, auth *cliproxyauth.Auth, target string, headers http.Header, protocols []string) (*websocket.Conn, *http.Response, error) {
	if !cliproxyauth.SupportsCodexLive(auth) {
		return nil, nil, statusErr{code: http.StatusNotImplemented, msg: "Codex realtime requires standard OAuth", skipAuthResult: true}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if errCtx := ctx.Err(); errCtx != nil {
		return nil, nil, errCtx
	}
	ctx = contextWithCodexFingerprintPersona(ctx, e.cfg, auth)
	req, errRequest := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if errRequest != nil {
		return nil, nil, errRequest
	}
	req.Header = headers.Clone()
	if req.Header == nil {
		req.Header = make(http.Header)
	}
	if errPrepare := e.PrepareRequest(req, auth); errPrepare != nil {
		return nil, nil, errPrepare
	}
	for key := range req.Header {
		if strings.EqualFold(key, "Sec-WebSocket-Protocol") {
			delete(req.Header, key)
		}
	}
	dialer := newProxyAwareWebsocketDialer(ctx, e.cfg, auth)
	for _, protocol := range protocols {
		if protocol == "realtime" {
			dialer.Subprotocols = []string{"realtime"}
			break
		}
	}
	cookieHeaders, storeCookies, errCookies := helps.PrepareAutoCookieHandshake(ctx, e.cfg, auth, target, req.Header)
	if errCookies != nil {
		return nil, nil, errCookies
	}
	conn, resp, errDial := helps.DialWebsocketHandshake(ctx, dialer, target, cookieHeaders)
	storeCookies(resp)
	helps.ObserveUpstreamWebsocketDial(ctx, resp, errDial)
	if conn != nil {
		conn.EnableWriteCompression(false)
	}
	return conn, resp, errDial
}

func writeCodexWebsocketMessage(sess *codexWebsocketSession, conn *websocket.Conn, payload []byte) error {
	if sess != nil {
		return sess.writeMessage(conn, websocket.TextMessage, payload)
	}
	if conn == nil {
		return fmt.Errorf("codex websockets executor: websocket conn is nil")
	}
	return conn.WriteMessage(websocket.TextMessage, payload)
}

// A rejected upgrade has no application request. Observe only the existing
// handshake read, before sanitization and any fallback to HTTP.
func captureCodexWebsocketHandshakeError(ctx context.Context, headers http.Header, resp *http.Response, body []byte, err error) {
	if resp == nil {
		return
	}
	if send := requestcapture.OpenSend(ctx, "WS", headers, []byte{}); send != nil {
		send.Response(resp.StatusCode, resp.Header)
		send.Write(body)
		if resp.StatusCode >= http.StatusBadRequest && len(body) > 0 {
			// A fully observed HTTP rejection is not a partial WS stream.
			send.Finish(nil)
		} else {
			send.Finish(err)
		}
	}
}

func codexWebsocketContinuationError(ctx context.Context, auth *cliproxyauth.Auth, err error) error {
	if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent != nil {
		return errCurrent
	}
	var binary codexWebsocketBinaryError
	var closed *websocket.CloseError
	if errors.Is(err, errCodexWebsocketSessionTerminated) || errors.As(err, &binary) ||
		errors.As(err, &closed) && !helps.IsCodexWebsocketTransportLoss(err) {
		return err
	}
	return helps.CodexWebsocketReplayError(ctx, err)
}

// Check the binding under the writer lock. No application bytes have been
// submitted at this point, even if the reader has already invalidated conn.
func (s *codexWebsocketSession) beforeCreate(ctx context.Context, conn *websocket.Conn) error {
	if s != nil {
		s.connMu.Lock()
		defer s.connMu.Unlock()
		if s.terminated {
			return errCodexWebsocketSessionTerminated
		}
		if terminal := s.terminalError(conn); terminal != nil {
			if helps.IsCodexWebsocketTransportLoss(terminal) {
				return helps.CodexWebsocketNotSent{Cause: terminal}
			}
			return mapCodexWebsocketReadError(terminal)
		}
		if s.conn != conn {
			return helps.CodexWebsocketNotSent{Cause: net.ErrClosed}
		}
	}
	if helps.CodexWebsocketInputFromContext(ctx).Stale() {
		return cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
	}
	return nil
}

func writeCurrentCodexWebsocketMessage(ctx context.Context, auth *cliproxyauth.Auth, sess *codexWebsocketSession, conn *websocket.Conn, payload []byte, headers http.Header, handshake *http.Response) (*requestcapture.Send, error) {
	if sess != nil {
		sess.writeMu.Lock()
		defer sess.writeMu.Unlock()
	}
	if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent != nil {
		captureCodexWebsocketHandshakeError(ctx, headers, handshake, nil, errCurrent)
		return nil, errCurrent
	}
	if errBefore := sess.beforeCreate(ctx, conn); errBefore != nil {
		captureCodexWebsocketHandshakeError(ctx, headers, handshake, nil, errBefore)
		return nil, errBefore
	}
	if handshake == nil {
		// A reused connection carries no new handshake headers.
		headers = nil
	}
	send := requestcapture.OpenSend(ctx, "WS", headers, payload)
	// writeMu already covers both the binding check and this create.
	err := helps.ObserveUpstreamWebsocketWrite(ctx, writeCodexWebsocketMessage(nil, conn, payload))
	if err != nil {
		terminated := false
		if sess != nil {
			err = sess.upstreamCloseState.RecoverWrite(conn, err)
			sess.connMu.Lock()
			terminated = sess.terminated
			sess.connMu.Unlock()
		}
		if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent != nil {
			err = errCurrent
		} else if terminated {
			err = errCodexWebsocketSessionTerminated
		} else if err == websocket.ErrCloseSent {
			// Gorilla refuses a data message after a close was sent.
			err = helps.CodexWebsocketNotSent{Cause: err}
		} else {
			err = helps.CodexWebsocketCommittedError(ctx, err)
		}
	}
	if send != nil {
		if handshake != nil {
			send.Response(handshake.StatusCode, handshake.Header)
		} else if err == nil {
			send.Response(http.StatusSwitchingProtocols, nil)
		}
		if err != nil {
			send.Finish(err)
			return nil, err
		}
	}
	return send, err
}

// The connection reader rejects binary messages before delivering them to
// the turn. Preserve only the length across the existing error channel.
type codexWebsocketBinaryError int

func (codexWebsocketBinaryError) Error() string {
	return "codex websockets executor: unexpected binary message"
}

// An application error is a complete frame. Finish before the stream
// rejection can trigger a retry or cancellation in the consumer.
func captureCodexWebsocketFailure(send *requestcapture.Send) {
	if send != nil {
		send.Terminal("failed")
		send.Finish(nil)
	}
}

// Read at the point the active connection has been verified. Replayed
// bootstrap frames bypass this function and cannot be counted twice.
func readCodexWebsocketFrame(ctx context.Context, sess *codexWebsocketSession, conn *websocket.Conn, readCh chan codexWebsocketRead, send *requestcapture.Send) (int, []byte, error) {
	kind, payload, err := readCodexWebsocketMessage(ctx, sess, conn, readCh)
	if send != nil {
		switch {
		case err == nil && kind == websocket.TextMessage:
			send.Write(payload)
		case errors.Is(err, io.EOF):
			// EOF before a terminal frame cannot complete a WS response.
			send.Finish(io.ErrUnexpectedEOF)
		default:
			if size, binary := err.(codexWebsocketBinaryError); binary {
				send.ResponseGap(int(size), "binary")
			} else if kind == websocket.BinaryMessage {
				send.ResponseGap(len(payload), "binary")
			}
		}
	}
	// Only the consumer knows that a create was sent and that no preceding
	// terminal frame settled this turn. An idle disconnect emits no error.
	if err != nil && helps.RecoverCodexWebsocketTurn(ctx) && helps.IsCodexWebsocketTransportLoss(err) {
		err = helps.CodexWebsocketCommittedError(ctx, err)
	}
	return kind, payload, err
}

func mapCodexWebsocketReadError(err error) error {
	return helps.MapWebsocketMessageTooBigError(err)
}

func buildCodexWebsocketRequestBody(body []byte) []byte {
	if len(body) == 0 {
		return nil
	}

	// Match codex-rs websocket v2 semantics: every request is `response.create`.
	// Incremental follow-up turns continue on the same websocket using
	// `previous_response_id` + incremental `input`, not `response.append`.
	wsReqBody, errSet := sjson.SetBytes(bytes.Clone(body), "type", "response.create")
	if errSet == nil && len(wsReqBody) > 0 {
		return wsReqBody
	}
	fallback := bytes.Clone(body)
	fallback, _ = sjson.SetBytes(fallback, "type", "response.create")
	return fallback
}

func readCodexWebsocketMessage(ctx context.Context, sess *codexWebsocketSession, conn *websocket.Conn, readCh chan codexWebsocketRead) (int, []byte, error) {
	if sess == nil {
		if conn == nil {
			return 0, nil, fmt.Errorf("codex websockets executor: websocket conn is nil")
		}
		stopCancelClose := func() bool { return true }
		if ctx != nil {
			stopCancelClose = context.AfterFunc(ctx, func() {
				if errClose := conn.Close(); errClose != nil {
					log.Debugf("codex websockets executor: close canceled websocket error: %v", errClose)
				}
			})
		}
		defer stopCancelClose()
		extendCodexWebsocketReadDeadline(conn)
		msgType, payload, errRead := conn.ReadMessage()
		if errRead != nil && ctx != nil && ctx.Err() != nil {
			if cause := context.Cause(ctx); cause != nil {
				return 0, nil, cause
			}
		}
		return msgType, payload, errRead
	}
	if conn == nil {
		return 0, nil, fmt.Errorf("codex websockets executor: websocket conn is nil")
	}
	if readCh == nil {
		return 0, nil, fmt.Errorf("codex websockets executor: session read channel is nil")
	}
	for {
		select {
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		case ev, ok := <-readCh:
			if !ok {
				if err := sess.terminalError(conn); err != nil {
					return 0, nil, err
				}
				return 0, nil, fmt.Errorf("codex websockets executor: session read channel closed")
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

func newProxyAwareWebsocketDialer(ctx context.Context, cfg *config.Config, auth *cliproxyauth.Auth) *websocket.Dialer {
	dialer := &websocket.Dialer{
		Proxy:             http.ProxyFromEnvironment,
		HandshakeTimeout:  codexResponsesWebsocketHandshakeTO,
		EnableCompression: true,
		NetDialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
	}

	proxyURL := effectiveWebsocketProxyURL(cfg, auth)
	if proxyURL == "" {
		return enableCodexWebsocketUTLS(dialer, ctx, cfg, auth, proxyURL)
	}

	setting, errParse := proxyutil.Parse(proxyURL)
	if errParse != nil {
		log.Errorf("codex websockets executor: %v", errParse)
		dialer.Proxy = nil
		dialer.NetDialContext = func(context.Context, string, string) (net.Conn, error) {
			return nil, errParse
		}
		return enableCodexWebsocketUTLS(dialer, ctx, cfg, auth, proxyURL)
	}

	switch setting.Mode {
	case proxyutil.ModeDirect:
		dialer.Proxy = nil
		return enableCodexWebsocketUTLS(dialer, ctx, cfg, auth, proxyURL)
	case proxyutil.ModeProxy:
	default:
		return enableCodexWebsocketUTLS(dialer, ctx, cfg, auth, "")
	}

	proxyDialer, _, errBuild := proxyutil.BuildContextDialer(proxyURL)
	if errBuild != nil {
		log.Errorf("codex websockets executor: configure proxy dialer failed: %v", errBuild)
		dialer.Proxy = nil
		dialer.NetDialContext = func(context.Context, string, string) (net.Conn, error) {
			return nil, errBuild
		}
		return enableCodexWebsocketUTLS(dialer, ctx, cfg, auth, proxyURL)
	}
	dialer.Proxy = nil
	dialer.NetDialContext = proxyDialer.DialContext

	return enableCodexWebsocketUTLS(dialer, ctx, cfg, auth, proxyURL)
}

func effectiveWebsocketProxyURL(cfg *config.Config, auth *cliproxyauth.Auth) string {
	if auth != nil {
		if proxyURL := strings.TrimSpace(auth.EffectiveProxyURL()); proxyURL != "" {
			return proxyURL
		}
	}
	if cfg != nil {
		return strings.TrimSpace(cfg.ProxyURL)
	}
	return ""
}

func websocketProxyIdentity(cfg *config.Config, auth *cliproxyauth.Auth) string {
	proxyURL := effectiveWebsocketProxyURL(cfg, auth)
	if proxyURL == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(proxyURL))
	return fmt.Sprintf("%x", sum[:])
}

func enableCodexWebsocketUTLS(dialer *websocket.Dialer, ctx context.Context, cfg *config.Config, auth *cliproxyauth.Auth, proxyURL string) *websocket.Dialer {
	if dialer == nil || !codexFingerprintJA3Enabled(cfg) {
		return dialer
	}
	dialer.Proxy = nil
	dialer.NetDialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		serverName := addr
		if host, _, errSplit := net.SplitHostPort(addr); errSplit == nil && strings.TrimSpace(host) != "" {
			serverName = host
		}
		ctx = helps.WithTLSHandshakeTimeout(ctx, cfg.TLSHandshakeTimeout())
		conn, err := helps.DialCodexNativeTLSContext(ctx, network, addr, serverName, proxyURL)
		if err != nil {
			return nil, err
		}
		return helps.WrapCodexWebsocketHeaderOrder(conn), nil
	}
	return dialer
}

func buildCodexResponsesWebsocketURL(httpURL string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(httpURL))
	if err != nil {
		return "", err
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http":
		parsed.Scheme = "ws"
	case "https":
		parsed.Scheme = "wss"
	default:
		return "", fmt.Errorf("codex websockets executor: unsupported responses websocket URL scheme %q", parsed.Scheme)
	}
	if strings.TrimSpace(parsed.Host) == "" {
		return "", fmt.Errorf("codex websockets executor: responses websocket URL host is empty")
	}
	return parsed.String(), nil
}

func applyCodexPromptCacheHeaders(ctx context.Context, from sdktranslator.Format, req cliproxyexecutor.Request, rawJSON []byte) ([]byte, http.Header, error) {
	headers := http.Header{}
	if len(rawJSON) == 0 {
		return rawJSON, headers, nil
	}

	var cache helps.CodexCache
	if from == "claude" {
		userIDResult := gjson.GetBytes(req.Payload, "metadata.user_id")
		if userIDResult.Exists() {
			key := fmt.Sprintf("%s-%s", req.Model, userIDResult.String())
			var errCache error
			cache, errCache = codexPromptCacheIdentity(key)
			if errCache != nil {
				return nil, nil, errCache
			}
		}
	} else if from == "openai-response" {
		if promptCacheKey := gjson.GetBytes(req.Payload, "prompt_cache_key"); promptCacheKey.Exists() {
			cache.ID = promptCacheKey.String()
		}
	} else if from == "openai" {
		if apiKey := strings.TrimSpace(helps.APIKeyFromContext(ctx)); apiKey != "" {
			var errCache error
			cache, errCache = codexPromptCacheIdentity(codexPromptCacheLookupKey("openai", apiKey))
			if errCache != nil {
				return nil, nil, errCache
			}
		}
	}

	if cache.ID != "" {
		rawJSON, _ = helps.SetStringIfDifferent(rawJSON, "prompt_cache_key", cache.ID)
		if _, errParse := uuid.Parse(strings.TrimSpace(cache.ID)); errParse == nil {
			setHeaderCasePreserved(headers, "session_id", cache.ID)
			headers.Set("Conversation_id", cache.ID)
		}
	}

	return rawJSON, headers, nil
}

func applyCodexWebsocketHeaders(ctx context.Context, headers http.Header, auth *cliproxyauth.Auth, token string, cfg *config.Config) http.Header {
	prepared, _ := prepareCodexWebsocketHeadersForURL(ctx, headers, auth, token, cfg, nil)
	return prepared
}

func applyCodexWebsocketHeadersForURL(ctx context.Context, headers http.Header, auth *cliproxyauth.Auth, token string, cfg *config.Config, target *url.URL) http.Header {
	prepared, _ := prepareCodexWebsocketHeadersForURL(ctx, headers, auth, token, cfg, target)
	return prepared
}

func prepareCodexWebsocketHeadersForURL(ctx context.Context, headers http.Header, auth *cliproxyauth.Auth, token string, cfg *config.Config, target *url.URL, policies ...config.CodexIdentityPolicy) (http.Header, error) {
	if headers == nil {
		headers = http.Header{}
	}

	var ginHeaders http.Header
	if ginCtx, ok := ctx.Value("gin").(*gin.Context); ok && ginCtx != nil && ginCtx.Request != nil {
		ginHeaders = ginCtx.Request.Header.Clone()
	}
	clientBetaFeatures := firstCodexHeaderValue("X-Codex-Beta-Features", headers, ginHeaders)

	isAPIKey := codexAuthUsesAPIKey(auth)
	cfgUserAgent, cfgOriginator, cfgBetaFeatures := codexHeaderDefaults(cfg, auth)
	ensureHeaderWithPriority(headers, ginHeaders, "x-codex-beta-features", cfgBetaFeatures, "")
	fillCodexProtocolHeaders(headers, ginHeaders)
	misc.EnsureHeader(headers, ginHeaders, "x-codex-turn-state", "")
	misc.EnsureHeader(headers, ginHeaders, "x-codex-turn-metadata", "")
	misc.EnsureHeader(headers, ginHeaders, "x-client-request-id", "")
	misc.EnsureHeader(headers, ginHeaders, "x-codex-installation-id", "")
	misc.EnsureHeader(headers, ginHeaders, "x-codex-parent-thread-id", "")
	misc.EnsureHeader(headers, ginHeaders, "x-responsesapi-include-timing-metrics", "")
	misc.EnsureHeader(headers, ginHeaders, "Version", "")
	if isAPIKey {
		ensureHeaderWithPriority(headers, ginHeaders, "User-Agent", "", "")
	} else {
		ensureHeaderWithConfigPrecedence(headers, ginHeaders, "User-Agent", cfgUserAgent, codexUserAgent)
	}

	betaHeader := strings.TrimSpace(headers.Get("OpenAI-Beta"))
	if betaHeader == "" && ginHeaders != nil {
		betaHeader = strings.TrimSpace(ginHeaders.Get("OpenAI-Beta"))
	}
	if betaHeader == "" || !strings.Contains(betaHeader, "responses_websockets=") {
		betaHeader = codexResponsesWebsocketBetaHeaderValue
	}
	headers.Set("OpenAI-Beta", betaHeader)
	if strings.Contains(headers.Get("User-Agent"), "Mac OS") {
		fallbackSessionID := ""
		if headerValueCaseInsensitive(headers, "session_id") == "" && headerValueCaseInsensitive(ginHeaders, "session_id") == "" {
			var errSession error
			fallbackSessionID, errSession = helps.NewCodexUUIDv7()
			if errSession != nil {
				return nil, errSession
			}
		}
		ensureHeaderCasePreserved(headers, ginHeaders, "session_id", "", fallbackSessionID)
	}
	ensureHeaderCasePreserved(headers, ginHeaders, "session_id", "", "")
	if originator := strings.TrimSpace(ginHeaders.Get("Originator")); originator != "" {
		headers.Set("Originator", originator)
	} else if cfgOriginator != "" {
		headers.Set("Originator", cfgOriginator)
	} else if !isAPIKey {
		headers.Set("Originator", codexOriginator)
	}
	if !isAPIKey {
		metadata := authMetadata(auth)
		if accountID := codexauth.EffectiveRequestAccountID(metadata); accountID != "" {
			setHeaderCasePreserved(headers, "ChatGPT-Account-ID", accountID)
		}
		if codexauth.ChatGPTAccountIsFedRAMP(metadata) {
			headers.Set("X-OpenAI-Fedramp", "true")
		}
	}

	var attrs map[string]string
	if auth != nil {
		attrs = auth.Attributes
	}
	deleteHeaderCaseInsensitive(headers, "Authorization")
	util.ApplyCustomHeadersFromAttrs(&http.Request{Header: headers}, attrs)
	if session := codexCustomHTTPSessionHeader(attrs); session != "" {
		normalizeCodexHTTPSessionHeader(headers, session)
		setHeaderCasePreserved(headers, "session_id", session)
	}
	if len(policies) > 0 {
		helps.ApplyCodexSoftwarePolicy(headers, policies[0], "")
	} else {
		applyCodexSoftwareIdentity(headers, auth, cfg)
	}
	applyCodexBetaFeatures(headers, auth, cfg, clientBetaFeatures)
	authorization, err := codexauth.AuthorizationHeader(authMetadata(auth), token, time.Now())
	if err != nil {
		return nil, fmt.Errorf("codex websockets executor: build authorization: %w", err)
	}
	if authorization != "" {
		headers.Set("Authorization", authorization)
	}

	return headers, nil
}

func codexAuthUsesAPIKey(auth *cliproxyauth.Auth) bool {
	if auth == nil || auth.Attributes == nil {
		return false
	}
	return strings.TrimSpace(auth.Attributes["api_key"]) != ""
}

func ensureHeaderCasePreserved(target http.Header, source http.Header, key, configValue, fallbackValue string) {
	if target == nil {
		return
	}
	if strings.TrimSpace(headerValueCaseInsensitive(target, key)) != "" {
		return
	}
	if source != nil {
		if val := strings.TrimSpace(headerValueCaseInsensitive(source, key)); val != "" {
			setHeaderCasePreserved(target, key, val)
			return
		}
	}
	if val := strings.TrimSpace(configValue); val != "" {
		setHeaderCasePreserved(target, key, val)
		return
	}
	if val := strings.TrimSpace(fallbackValue); val != "" {
		setHeaderCasePreserved(target, key, val)
	}
}

func setHeaderCasePreserved(headers http.Header, key string, value string) {
	if headers == nil {
		return
	}
	key = strings.TrimSpace(key)
	value = strings.TrimSpace(value)
	if key == "" || value == "" {
		return
	}
	deleteHeaderCaseInsensitive(headers, key)
	headers[key] = []string{value}
}

func headerValueCaseInsensitive(headers http.Header, key string) string {
	key = strings.TrimSpace(key)
	if headers == nil || key == "" {
		return ""
	}
	if val := strings.TrimSpace(headers.Get(key)); val != "" {
		return val
	}
	for existingKey, values := range headers {
		if !strings.EqualFold(existingKey, key) {
			continue
		}
		for _, value := range values {
			if trimmed := strings.TrimSpace(value); trimmed != "" {
				return trimmed
			}
		}
	}
	return ""
}

func deleteHeaderCaseInsensitive(headers http.Header, key string) {
	for existingKey := range headers {
		if strings.EqualFold(existingKey, key) {
			delete(headers, existingKey)
		}
	}
}

func codexHeaderDefaults(cfg *config.Config, auth *cliproxyauth.Auth) (string, string, string) {
	if cfg == nil || auth == nil {
		return "", "", ""
	}
	if auth.Attributes != nil {
		if v := strings.TrimSpace(auth.Attributes["api_key"]); v != "" {
			return "", "", ""
		}
	}
	return strings.TrimSpace(cfg.CodexHeaderDefaults.UserAgent),
		strings.TrimSpace(cfg.CodexHeaderDefaults.Originator),
		strings.TrimSpace(cfg.CodexHeaderDefaults.BetaFeatures)
}

func ensureHeaderWithPriority(target http.Header, source http.Header, key, configValue, fallbackValue string) {
	if target == nil {
		return
	}
	if strings.TrimSpace(target.Get(key)) != "" {
		return
	}
	if source != nil {
		if val := strings.TrimSpace(source.Get(key)); val != "" {
			target.Set(key, val)
			return
		}
	}
	if val := strings.TrimSpace(configValue); val != "" {
		target.Set(key, val)
		return
	}
	if val := strings.TrimSpace(fallbackValue); val != "" {
		target.Set(key, val)
	}
}

func ensureHeaderWithConfigPrecedence(target http.Header, source http.Header, key, configValue, fallbackValue string) {
	if target == nil {
		return
	}
	if strings.TrimSpace(target.Get(key)) != "" {
		return
	}
	if val := strings.TrimSpace(configValue); val != "" {
		target.Set(key, val)
		return
	}
	if source != nil {
		if val := strings.TrimSpace(source.Get(key)); val != "" {
			target.Set(key, val)
			return
		}
	}
	if val := strings.TrimSpace(fallbackValue); val != "" {
		target.Set(key, val)
	}
}

type statusErrWithHeaders struct {
	statusErr
	headers http.Header
}

func codexWebsocketErrorWithSanitizedMessage(original error, payload []byte) error {
	switch typed := original.(type) {
	case statusErrWithHeaders:
		typed.statusErr.msg = string(payload)
		typed.statusErr.responseBody = ""
		return typed
	case statusErr:
		typed.msg = string(payload)
		typed.responseBody = ""
		return typed
	default:
		return fmt.Errorf("codex websocket upstream error: %s", payload)
	}
}

func newCodexWebsocketStatusErr(status int, body []byte, headers ...http.Header) statusErr {
	err := statusErr{code: status, msg: string(body), skipAuthResult: isCodexContextTooLargeRequestError(status, body)}
	err.applyCodexFailure(body, headers...)
	return err
}

func newCodexWebsocketHandshakeStatusErr(status int, body []byte, headers http.Header) statusErrWithHeaders {
	return statusErrWithHeaders{statusErr: newCodexWebsocketStatusErr(status, body, headers), headers: headers.Clone()}
}

func (e statusErrWithHeaders) Headers() http.Header {
	headers := e.headers.Clone()
	// Public retry timing must agree with a more specific quota reset.
	quota := e.codexLimit == helps.CodexAccountQuota || e.codexLimit == helps.CodexModelQuota
	if e.retryAfter != nil && (quota || headers.Get("Retry-After") == "") {
		if headers == nil {
			return e.statusErr.Headers()
		}
		headers.Set("Retry-After", e.statusErr.Headers().Get("Retry-After"))
	}
	return headers
}

func parseCodexWebsocketError(payload []byte) (error, bool) {
	if len(payload) == 0 {
		return nil, false
	}
	if helps.CodexResponseEventType(payload) != "error" {
		return nil, false
	}
	status := helps.CodexTerminalHTTPStatus(payload)
	headers := parseCodexWebsocketErrorHeaders(payload)
	if status == 0 && (len(headers) != 0 || bytes.Contains(payload, []byte(`"headers"`))) {
		status = helps.CodexBootstrapOverloadStatus(payload)
		if status == 0 && isCodexWebsocketConnectionLimitError(payload) {
			status = http.StatusTooManyRequests
		}
	}
	statusError := newCodexWebsocketStatusErr(status, payload, headers)
	if statusError.code == 0 {
		return nil, false
	}
	statusError.msg = string(buildCodexWebsocketErrorPayload(payload, statusError.code))
	statusError.responseBody = string(payload)
	if isCodexWebsocketConnectionLimitError(payload) && parseCodexRetryAfter(statusError.code, payload, time.Now()) == nil {
		retryAfter := time.Duration(0)
		statusError.retryAfter = &retryAfter
	}
	return statusErrWithHeaders{
		statusErr: statusError,
		headers:   headers,
	}, true
}

func buildCodexWebsocketErrorPayload(payload []byte, status int) []byte {
	out := []byte(`{}`)
	out, _ = sjson.SetBytes(out, "status", status)

	if failure := helps.CodexTerminalErrorNode(payload); failure.Type == gjson.String {
		out, _ = sjson.SetBytes(out, "error.message", failure.Str)
		for _, key := range []string{"code", "param"} {
			if value := gjson.GetBytes(payload, key); value.Type == gjson.String {
				out, _ = sjson.SetBytes(out, "error."+key, value.Str)
			}
		}
		return out
	}
	if bodyNode := gjson.GetBytes(payload, "body"); bodyNode.Exists() {
		out, _ = sjson.SetRawBytes(out, "body", []byte(bodyNode.Raw))
		if bodyErrorNode := bodyNode.Get("error"); bodyErrorNode.Exists() {
			out, _ = sjson.SetRawBytes(out, "error", []byte(bodyErrorNode.Raw))
			return out
		}
	}

	if errNode := gjson.GetBytes(payload, "error"); errNode.Exists() {
		out, _ = sjson.SetRawBytes(out, "error", []byte(errNode.Raw))
		return out
	}
	if node := gjson.GetBytes(payload, "response.error"); node.IsObject() {
		out, _ = sjson.SetRawBytes(out, "error", []byte(node.Raw))
		return out
	}
	if helps.ClassifyCodexLimit(payload) != helps.CodexNoLimit {
		out, _ = sjson.SetBytes(out, "error.code", gjson.GetBytes(payload, "code").String())
		kind := "rate_limit_error"
		if helps.IsCodexUsageLimitError(payload) {
			kind = "usage_limit_reached"
		}
		out, _ = sjson.SetBytes(out, "error.type", kind)
		out, _ = sjson.SetBytes(out, "error.message", gjson.GetBytes(payload, "message").String())
		return out
	}

	if message := gjson.GetBytes(payload, "message").Str; message != "" {
		out, _ = sjson.SetBytes(out, "error.message", message)
		out, _ = sjson.SetBytes(out, "error.code", gjson.GetBytes(payload, "code").String())
		return out
	}
	out, _ = sjson.SetBytes(out, "error.type", "server_error")
	out, _ = sjson.SetBytes(out, "error.message", http.StatusText(status))
	return out
}

func isCodexWebsocketConnectionLimitError(payload []byte) bool {
	if len(payload) == 0 {
		return false
	}
	for _, path := range []string{"error.code", "error.type", "body.error.code", "body.error.type", "code", "error"} {
		if strings.TrimSpace(gjson.GetBytes(payload, path).String()) == "websocket_connection_limit_reached" {
			return true
		}
	}
	return false
}

func parseCodexWebsocketErrorHeaders(payload []byte) http.Header {
	headersNode := gjson.GetBytes(payload, "headers")
	mapped := make(http.Header)
	headersNode.ForEach(func(key, value gjson.Result) bool {
		name := strings.TrimSpace(key.String())
		if name == "" {
			return true
		}
		switch value.Type {
		case gjson.String:
			if v := strings.TrimSpace(value.String()); v != "" {
				mapped.Set(name, v)
			}
		case gjson.Number, gjson.True, gjson.False:
			if v := strings.TrimSpace(value.Raw); v != "" {
				mapped.Set(name, v)
			}
		default:
		}
		return true
	})
	// Nested headers are untrusted body data. Only retry hints are
	// meaningful, and explicit transport headers take precedence.
	for _, path := range []string{"error.headers", "response.error.headers", "body.error.headers"} {
		gjson.GetBytes(payload, path).ForEach(func(k, v gjson.Result) bool {
			key := http.CanonicalHeaderKey(k.Str)
			if (key == "Retry-After" || key == "Retry-After-Ms") && mapped.Get(key) == "" && (v.Type == gjson.String || v.Type == gjson.Number) {
				value := strings.TrimSpace(v.String())
				if len(value) <= 64 && !strings.ContainsAny(value, "\r\n") {
					mapped.Set(key, value)
				}
			}
			return true
		})
	}
	if len(mapped) == 0 {
		return nil
	}
	return mapped
}

func normalizeCodexWebsocketCompletion(payload []byte) []byte {
	return normalizeCodexCompletion(payload)
}

// The common compact event borrows the WebSocket buffer. Only pretty-printed
// objects need a copy to keep the internal SSE data field on a single line.
func codexWebsocketEventJSON(payload []byte) []byte {
	if len(payload) == 0 || payload[0] != '{' {
		return nil
	}
	if bytes.IndexByte(payload, '\n') < 0 && bytes.IndexByte(payload, '\r') < 0 {
		if gjson.ValidBytes(payload) {
			return payload
		}
		return nil
	}
	var compact bytes.Buffer
	compact.Grow(len(payload))
	if err := json.Compact(&compact, payload); err != nil {
		return nil
	}
	return compact.Bytes()
}

func encodeCodexWebsocketFrame(payload []byte) []byte {
	return append(encodeCodexWebsocketAsSSE(payload), '\n', '\n')
}

func encodeCodexWebsocketAsSSE(payload []byte) []byte {
	if len(payload) == 0 {
		return nil
	}
	// Reserve room for the frame delimiter so Responses can forward this
	// owned buffer directly, even when a single tool result is very large.
	line := make([]byte, 0, len("data: ")+len(payload)+2)
	line = append(line, []byte("data: ")...)
	line = append(line, payload...)
	return line
}

func websocketUpgradeRequestLog(info helps.UpstreamRequestLog) helps.UpstreamRequestLog {
	upgradeInfo := info
	upgradeInfo.URL = helps.WebsocketUpgradeRequestURL(info.URL)
	upgradeInfo.Method = http.MethodGet
	upgradeInfo.Body = nil
	upgradeInfo.Headers = info.Headers.Clone()
	if upgradeInfo.Headers == nil {
		upgradeInfo.Headers = make(http.Header)
	}
	if strings.TrimSpace(upgradeInfo.Headers.Get("Connection")) == "" {
		upgradeInfo.Headers.Set("Connection", "Upgrade")
	}
	if strings.TrimSpace(upgradeInfo.Headers.Get("Upgrade")) == "" {
		upgradeInfo.Headers.Set("Upgrade", "websocket")
	}
	return upgradeInfo
}

func recordAPIWebsocketHandshake(ctx context.Context, cfg *config.Config, resp *http.Response) {
	if resp == nil {
		return
	}
	helps.RecordAPIWebsocketHandshake(ctx, cfg, resp.StatusCode, resp.Header.Clone())
	closeHTTPResponseBody(resp, "codex websockets executor: close handshake response body error")
}

func websocketHandshakeBody(resp *http.Response) []byte {
	if resp == nil || resp.Body == nil {
		return nil
	}
	body, _ := io.ReadAll(resp.Body)
	closeHTTPResponseBody(resp, "codex websockets executor: close handshake response body error")
	if len(body) == 0 {
		return nil
	}
	return body
}

func closeHTTPResponseBody(resp *http.Response, logPrefix string) {
	if resp == nil || resp.Body == nil {
		return
	}
	if errClose := resp.Body.Close(); errClose != nil {
		log.Errorf("%s: %v", logPrefix, errClose)
	}
}

func executionSessionIDFromOptions(opts cliproxyexecutor.Options) string {
	if len(opts.Metadata) == 0 {
		return ""
	}
	raw, ok := opts.Metadata[cliproxyexecutor.ExecutionSessionMetadataKey]
	if !ok || raw == nil {
		return ""
	}
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v)
	case []byte:
		return strings.TrimSpace(string(v))
	default:
		return ""
	}
}

func (e *CodexWebsocketsExecutor) getOrCreateSession(sessionID string) *codexWebsocketSession {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil
	}
	if e == nil {
		return nil
	}
	store := e.store
	if store == nil {
		store = globalCodexWebsocketSessionStore
	}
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

func (e *CodexWebsocketsExecutor) UpstreamDisconnectChan(sessionID string) <-chan error {
	sess := e.getOrCreateSession(sessionID)
	if sess == nil {
		return nil
	}
	return sess.upstreamDisconnectCh
}

func (e *CodexWebsocketsExecutor) ensureUpstreamConn(ctx context.Context, auth *cliproxyauth.Auth, sess *codexWebsocketSession, authID string, wsURL string, headers http.Header, models ...string) (*websocket.Conn, *http.Response, error) {
	if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent != nil {
		return nil, nil, errCurrent
	}
	input := helps.CodexWebsocketInputFromContext(ctx)
	recoverTransport := helps.RecoverCodexWebsocketTurn(ctx)
	if input.Stale() {
		return nil, nil, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
	}
	if sess == nil {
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
		if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent == nil {
			sess.configureConn(conn)
			return conn, resp, nil
		} else {
			if conn != nil {
				if errClose := conn.Close(); errClose != nil {
					log.Errorf("codex websockets executor: close websocket error: %v", errClose)
				}
			}
			closeHTTPResponseBody(resp, "codex websockets executor: close terminated handshake response body error")
			return nil, nil, errCurrent
		}
	}

	sess.connMu.Lock()
	if sess.terminated {
		sess.connMu.Unlock()
		return nil, nil, errCodexWebsocketSessionTerminated
	}
	if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent != nil {
		sess.connMu.Unlock()
		return nil, nil, errCurrent
	}
	if input.Stale() {
		sess.connMu.Unlock()
		return nil, nil, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
	}
	sess.recoverTransport, sess.inputEpoch = recoverTransport, input
	conn := sess.conn
	readerConn := sess.readerConn
	currentAuthID := strings.TrimSpace(sess.authID)
	currentAuthInstanceID := strings.TrimSpace(sess.authInstanceID)
	currentProxyBindingID := strings.TrimSpace(sess.proxyBindingID)
	currentProxyIdentity := strings.TrimSpace(sess.proxyIdentity)
	currentWSURL := strings.TrimSpace(sess.wsURL)
	currentSoftwareIdentity := sess.softwareIdentity
	currentManagedStateModel := sess.managedStateModel
	currentManagedStateUse := sess.managedStateUse
	stateRejected := sess.managedStateRejected
	currentCacheSessionDigest := sess.cacheSessionDigest
	currentRequestScopeDigest := sess.requestScopeDigest
	currentRequestModel := sess.requestModel
	currentIdentityDigest := sess.identityPolicyDigest
	sess.connMu.Unlock()
	requestedAuthID := strings.TrimSpace(authID)
	requestedAuthInstanceID := auth.RuntimeInstanceID()
	requestedProxyBindingID := auth.EffectiveProxyBindingID()
	requestedProxyIdentity := websocketProxyIdentity(e.cfg, auth)
	requestedWSURL := strings.TrimSpace(wsURL)
	requestedCacheSessionDigest := helps.CodexCacheSessionDigest(ctx)
	requestedRequestScopeDigest := helps.CodexRequestScopeDigest(ctx)
	requestedIdentityDigest := helps.CodexIdentityConnectionDigest(ctx)
	requestScopeChanged := conn != nil && (currentRequestScopeDigest != requestedRequestScopeDigest || currentIdentityDigest != requestedIdentityDigest)
	requestedRequestModel := ""
	if len(models) > 0 {
		requestedRequestModel = thinking.ParseSuffix(models[0]).ModelName
	}
	requestScopeChanged = requestScopeChanged || (conn != nil && currentRequestModel != "" && requestedRequestModel != "" && currentRequestModel != requestedRequestModel)
	cacheSessionChanged := conn != nil && currentCacheSessionDigest != requestedCacheSessionDigest
	requestedStateModel := ""
	if len(models) > 0 && e.cfg != nil && e.cfg.Codex.StateOverride.Enabled {
		for _, candidate := range helps.ManagedStateModels(e.cfg, auth) {
			if candidate.Model == thinking.ParseSuffix(models[0]).ModelName {
				requestedStateModel = candidate.Model
				break
			}
		}
	}
	stateModelChanged := conn != nil && (currentManagedStateModel != requestedStateModel || stateRejected || currentManagedStateUse.CookieNeedsReconnect())

	policies := cliproxyauth.CodexIdentityPoliciesFromContext(ctx)
	if policies == nil {
		policies = e.compiledIdentityPolicies()
	}
	identityPolicy := helps.ResolveCodexIdentityPolicy(policies, auth)
	// Use the same catalog snapshot as this request. Re-reading a mutable
	// minimum here could reject the old socket and dial with the old headers.
	requestedSoftwareIdentity := codexauth.SoftwareIdentity{
		UserAgent:  headers.Get("User-Agent"),
		Version:    headers.Get("Version"),
		Originator: headers.Get("Originator"),
	}
	softwareChanged := conn != nil && len(models) > 0 && identityPolicy.EnforceSoftwareIdentity && !codexAuthUsesAPIKey(auth) &&
		currentSoftwareIdentity != requestedSoftwareIdentity
	if cliproxyexecutor.RequiredUpstreamWebsocket(ctx) && (conn == nil || currentAuthID != requestedAuthID || currentAuthInstanceID != requestedAuthInstanceID || currentProxyBindingID != requestedProxyBindingID || currentProxyIdentity != requestedProxyIdentity || currentWSURL != requestedWSURL || softwareChanged || cacheSessionChanged || stateModelChanged || requestScopeChanged) {
		return nil, nil, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
	}
	if conn != nil && (currentAuthID != requestedAuthID || currentAuthInstanceID != requestedAuthInstanceID || currentProxyBindingID != requestedProxyBindingID || currentProxyIdentity != requestedProxyIdentity || currentWSURL != requestedWSURL || softwareChanged || cacheSessionChanged || stateModelChanged || requestScopeChanged) {
		reason := "auth_changed"
		if softwareChanged {
			reason = "software_version"
		} else if cacheSessionChanged {
			reason = "cache_session_changed"
		} else if requestScopeChanged {
			reason = "request_scope_changed"
		} else if stateModelChanged {
			reason = "managed_state_model_changed"
		}
		e.invalidateUpstreamConnWithoutDisconnectNotify(sess, conn, reason, nil)
		conn = nil
		readerConn = nil
	}
	// Retire the previous connection before changing its diagnostic policy.
	sess.connMu.Lock()
	sess.logRedactor = helps.CodexPromptCacheLogRedactor(ctx)
	sess.connMu.Unlock()
	if conn != nil {
		if readerConn != conn {
			sess.connMu.Lock()
			sess.readerConn = conn
			sess.connMu.Unlock()
			sess.configureConn(conn)
			go e.readUpstreamLoop(sess, conn)
		}
		return conn, nil, nil
	}

	sess.connMu.Lock()
	if sess.terminated {
		sess.connMu.Unlock()
		return nil, nil, errCodexWebsocketSessionTerminated
	}
	if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent != nil {
		sess.connMu.Unlock()
		return nil, nil, errCurrent
	}
	if input.Stale() {
		sess.connMu.Unlock()
		return nil, nil, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
	}
	if sess.conn != nil {
		previous := sess.conn
		sess.connMu.Unlock()
		return previous, nil, nil
	}
	sess.dialGeneration++
	dialGeneration := sess.dialGeneration
	sess.pendingAuthID = strings.TrimSpace(authID)
	sess.pendingAuthInstanceID = auth.RuntimeInstanceID()
	sess.pendingProxyBindingID = requestedProxyBindingID
	sess.pendingProxyIdentity = requestedProxyIdentity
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

	sess.connMu.Lock()
	if sess.terminated || sess.dialGeneration != dialGeneration || sess.pendingAuthID != requestedAuthID || sess.pendingAuthInstanceID != requestedAuthInstanceID || sess.pendingProxyBindingID != requestedProxyBindingID || sess.pendingProxyIdentity != requestedProxyIdentity {
		sess.connMu.Unlock()
		if errClose := conn.Close(); errClose != nil {
			log.Errorf("codex websockets executor: close websocket error: %v", errClose)
		}
		closeHTTPResponseBody(resp, "codex websockets executor: close terminated handshake response body error")
		return nil, nil, errCodexWebsocketSessionTerminated
	}
	if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent != nil {
		sess.pendingAuthID = ""
		sess.pendingAuthInstanceID = ""
		sess.pendingProxyBindingID = ""
		sess.pendingProxyIdentity = ""
		sess.connMu.Unlock()
		if errClose := conn.Close(); errClose != nil {
			log.Errorf("codex websockets executor: close websocket error: %v", errClose)
		}
		closeHTTPResponseBody(resp, "codex websockets executor: close retired handshake response body error")
		return nil, nil, errCurrent
	}
	if sess.conn != nil {
		previous := sess.conn
		sess.pendingAuthID = ""
		sess.pendingAuthInstanceID = ""
		sess.pendingProxyBindingID = ""
		sess.pendingProxyIdentity = ""
		sess.connMu.Unlock()
		if errClose := conn.Close(); errClose != nil {
			log.Errorf("codex websockets executor: close websocket error: %v", errClose)
		}
		return previous, nil, nil
	}
	sess.conn = conn
	sess.multiAgentResponse = helps.CodexMultiAgentResponsePolicy{}
	sess.usageTurns = nil
	sess.wsURL = wsURL
	sess.authID = authID
	sess.authInstanceID = auth.RuntimeInstanceID()
	sess.proxyBindingID = requestedProxyBindingID
	sess.proxyIdentity = requestedProxyIdentity
	sess.timeContextRoute = e.timeContextRoute(auth, wsURL)
	sess.managedStateModel = requestedStateModel
	sess.managedStateUse = managedUse
	sess.responseGuardHandshake = config.CodexResponseEvidence{}
	if resp != nil {
		state := resp.Header.Get("X-Codex-Turn-State")
		sess.responseGuardHandshake = config.CodexResponseEvidence{StatePresent: state != "", StateLength: len(state)}
	}
	sess.managedStateRejected = rejected
	sess.cacheSessionDigest = requestedCacheSessionDigest
	sess.requestScopeDigest = requestedRequestScopeDigest
	sess.requestModel = requestedRequestModel
	sess.identityPolicyDigest = requestedIdentityDigest
	sess.softwareIdentity = requestedSoftwareIdentity
	sess.pendingAuthID = ""
	sess.pendingAuthInstanceID = ""
	sess.pendingProxyBindingID = ""
	sess.pendingProxyIdentity = ""
	sess.readerConn = conn
	sess.connMu.Unlock()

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
		sess.pendingAuthID = ""
		sess.pendingAuthInstanceID = ""
		sess.pendingProxyBindingID = ""
		sess.pendingProxyIdentity = ""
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
		// Executor replacement can happen during hot reload (config/credential changes).
		// Do not force-close upstream websocket sessions here, otherwise in-flight
		// downstream websocket requests get interrupted.
		return
	}

	store := e.store
	if store == nil {
		store = globalCodexWebsocketSessionStore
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
		store = globalCodexWebsocketSessionStore
	}
	closeCodexWebsocketSessionsForAuth(store, authID, "", reason)
}

// CloseAuthInstanceExecutionSessions closes websocket sessions using one runtime auth instance.
func (e *CodexWebsocketsExecutor) CloseAuthInstanceExecutionSessions(authID string, authInstanceID string, reason string) {
	store := e.store
	if store == nil {
		store = globalCodexWebsocketSessionStore
	}
	closeCodexWebsocketSessionsForAuth(store, authID, authInstanceID, reason)
}

func (e *CodexWebsocketsExecutor) closeAllExecutionSessions(reason string) {
	if e == nil {
		return
	}

	store := e.store
	if store == nil {
		store = globalCodexWebsocketSessionStore
	}
	store.mu.Lock()
	sessions := make([]*codexWebsocketSession, 0, len(store.sessions))
	for sessionID, sess := range store.sessions {
		delete(store.sessions, sessionID)
		if sess != nil {
			sessions = append(sessions, sess)
		}
	}
	store.mu.Unlock()

	for i := range sessions {
		e.closeExecutionSession(sessions[i], reason)
	}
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

// CloseCodexWebsocketSessionsForAuthID closes all active Codex upstream websocket sessions
// associated with the supplied auth ID.
func CloseCodexWebsocketSessionsForAuthID(authID string, reason string) {
	closeCodexWebsocketSessionsForAuth(globalCodexWebsocketSessionStore, authID, "", reason)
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

// CodexAutoExecutor routes Codex requests to the websocket transport only when:
//  1. The downstream transport is websocket, and
//  2. The selected auth enables websockets.
//
// For non-websocket downstream requests, it always uses the legacy HTTP implementation.
type CodexAutoExecutor struct {
	httpExec *CodexExecutor
	wsExec   *CodexWebsocketsExecutor
}

func NewCodexAutoExecutor(cfg *config.Config) *CodexAutoExecutor {
	return &CodexAutoExecutor{
		httpExec: NewCodexExecutor(cfg),
		wsExec:   NewCodexWebsocketsExecutor(cfg),
	}
}

func (e *CodexAutoExecutor) Identifier() string { return "codex" }

func (*CodexAutoExecutor) DeferAuthRequestCommitUntilUpstream() bool { return true }

func (e *CodexAutoExecutor) PrepareProviderRequest(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, operation cliproxyexecutor.RequestOperation) (any, error) {
	if e == nil || e.httpExec == nil {
		return nil, fmt.Errorf("codex auto executor: http executor is nil")
	}
	return e.httpExec.PrepareProviderRequest(ctx, req, opts, operation)
}

func (e *CodexAutoExecutor) ShouldPrepareRequestAuth(auth *cliproxyauth.Auth) bool {
	return e != nil && e.httpExec != nil && e.httpExec.ShouldPrepareRequestAuth(auth)
}

func (e *CodexAutoExecutor) PrepareRequestAuth(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	if e == nil || e.httpExec == nil {
		return nil, fmt.Errorf("codex auto executor: http executor is nil")
	}
	return e.httpExec.PrepareRequestAuth(ctx, auth)
}

func (e *CodexAutoExecutor) ShouldRecoverUnauthorized(auth *cliproxyauth.Auth, err error) bool {
	return e != nil && e.httpExec != nil && e.httpExec.ShouldRecoverUnauthorized(auth, err)
}

func (e *CodexAutoExecutor) RecoverUnauthorized(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	if e == nil || e.httpExec == nil {
		return nil, fmt.Errorf("codex auto executor: http executor is nil")
	}
	return e.httpExec.RecoverUnauthorized(ctx, auth)
}

func (e *CodexAutoExecutor) PrepareRequest(req *http.Request, auth *cliproxyauth.Auth) error {
	if e == nil || e.httpExec == nil {
		return nil
	}
	return e.httpExec.PrepareRequest(req, auth)
}

func (e *CodexAutoExecutor) HttpRequest(ctx context.Context, auth *cliproxyauth.Auth, req *http.Request) (*http.Response, error) {
	if e == nil || e.httpExec == nil {
		return nil, fmt.Errorf("codex auto executor: http executor is nil")
	}
	return e.httpExec.HttpRequest(ctx, auth, req)
}

func (e *CodexAutoExecutor) Execute(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	if e == nil || e.httpExec == nil || e.wsExec == nil {
		return cliproxyexecutor.Response{}, fmt.Errorf("codex auto executor: executor is nil")
	}
	if opts.SourceFormat == sdktranslator.FormatCodexAlphaSearch {
		return e.httpExec.Execute(ctx, auth, req, opts)
	}
	if cliproxyexecutor.DownstreamWebsocket(ctx) && codexWebsocketsEnabled(auth) {
		return e.wsExec.Execute(ctx, auth, req, opts)
	}
	return e.httpExec.Execute(ctx, auth, req, opts)
}

func (e *CodexAutoExecutor) DialCodexLiveWebsocket(ctx context.Context, auth *cliproxyauth.Auth, target string, headers http.Header, protocols []string) (*websocket.Conn, *http.Response, error) {
	if e == nil || e.httpExec == nil {
		return nil, nil, fmt.Errorf("codex auto executor: executor is nil")
	}
	return e.httpExec.DialCodexLiveWebsocket(ctx, auth, target, headers, protocols)
}

func (e *CodexAutoExecutor) ExecuteStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	if e == nil || e.httpExec == nil || e.wsExec == nil {
		return nil, fmt.Errorf("codex auto executor: executor is nil")
	}
	if cliproxyexecutor.DownstreamWebsocket(ctx) && codexWebsocketsEnabled(auth) {
		return e.wsExec.ExecuteStream(ctx, auth, req, opts)
	}
	if cliproxyexecutor.DownstreamWebsocket(ctx) {
		if cliproxyexecutor.RequiredUpstreamWebsocket(ctx) {
			return nil, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
		}
		cliproxyexecutor.ObserveWSTransport(ctx, "websocket", "http", "", "", "")
	}
	return e.httpExec.ExecuteStream(ctx, auth, req, opts)
}

func (e *CodexAutoExecutor) Refresh(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	if e == nil || e.httpExec == nil {
		return nil, fmt.Errorf("codex auto executor: http executor is nil")
	}
	return e.httpExec.Refresh(ctx, auth)
}

func (e *CodexAutoExecutor) CountTokens(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	if e == nil || e.httpExec == nil {
		return cliproxyexecutor.Response{}, fmt.Errorf("codex auto executor: http executor is nil")
	}
	return e.httpExec.CountTokens(ctx, auth, req, opts)
}

func (e *CodexAutoExecutor) CloseExecutionSession(sessionID string) {
	if e == nil || e.wsExec == nil {
		return
	}
	e.wsExec.CloseExecutionSession(sessionID)
}

func (e *CodexAutoExecutor) CloseAuthExecutionSessions(authID string, reason string) {
	if e == nil || e.wsExec == nil {
		return
	}
	e.wsExec.CloseAuthExecutionSessions(authID, reason)
}

func (e *CodexAutoExecutor) CloseAuthInstanceExecutionSessions(authID string, authInstanceID string, reason string) {
	if e == nil || e.wsExec == nil {
		return
	}
	e.wsExec.CloseAuthInstanceExecutionSessions(authID, authInstanceID, reason)
}

func (e *CodexAutoExecutor) UpstreamDisconnectChan(sessionID string) <-chan error {
	if e == nil || e.wsExec == nil {
		return nil
	}
	return e.wsExec.UpstreamDisconnectChan(sessionID)
}

func codexWebsocketsEnabled(auth *cliproxyauth.Auth) bool {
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

func (e *CodexAutoExecutor) SetIPRegionService(service *proxyregion.Service) {
	e.httpExec.SetIPRegionService(service)
	e.wsExec.SetIPRegionService(service)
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

// SupportsCodexClientTools reports client search and freeform patch support.
func (*CodexAutoExecutor) SupportsCodexClientTools() bool { return true }
