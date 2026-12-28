// Package executor provides runtime execution capabilities for various AI service providers.
package executor

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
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

	store          *codexWebsocketSessionStore
	sharedSessions bool
}

func NewCodexWebsocketsExecutor(cfg *config.Config) *CodexWebsocketsExecutor {
	return &CodexWebsocketsExecutor{
		CodexExecutor: NewCodexExecutor(cfg),
		store:         &codexWebsocketSessionStore{},
	}
}

// Execute and ExecuteStream share the wire request, upgrade and first write.
// Ownership of the session lock and body references passes to the reader
// only after the first write succeeds.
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

	x := e.newWebsocketExchange(ctx, auth, req, opts, false)
	defer func() {
		if !x.fallback {
			x.reporter.TrackFailure(ctx, &err)
		}
	}()
	wireCtx, err := x.prepare(ctx, &req, &opts)
	if err != nil {
		return resp, err
	}
	defer x.bodies.release()
	if !x.lockSession() {
		return resp, errCodexWebsocketSessionTerminated
	}
	defer x.unlockSession()
	if err = x.open(wireCtx, &req, &opts); err != nil {
		return resp, err
	}
	if x.fallback {
		return e.CodexExecutor.Execute(wireCtx, auth, req, opts)
	}
	defer func() { x.releaseReader(wireCtx, "completed", err) }()
	defer func() { x.captured.Finish(err) }()
	defer func() { x.guard.Finish(err) }()
	return x.collect(wireCtx)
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

	x := e.newWebsocketExchange(ctx, auth, req, opts, true)
	x.turn = turn
	x.steering = steering
	defer func() {
		if !x.fallback {
			x.reporter.TrackFailure(ctx, &err)
		}
	}()
	wireCtx, err := x.prepare(ctx, &req, &opts)
	if err != nil {
		return nil, err
	}
	if !x.lockSession() {
		x.bodies.release()
		return nil, errCodexWebsocketSessionTerminated
	}
	gate := x.bootstrapGate()
	if gate != nil {
		defer x.finishBootstrap(gate)
	}
	if err = x.open(wireCtx, &req, &opts); err != nil {
		x.unlockSession()
		x.bodies.release()
		return nil, err
	}
	if x.fallback {
		e.clearIdleForHTTP(x.session)
		x.unlockSession()
		x.bodies.release()
		// Streaming receives an already translated Responses frame.
		turn.MarkHTTPFallback()
		cliproxyexecutor.ObserveWSTransport(wireCtx, "", "http", "", "", "fallback")
		cliproxyexecutor.ObserveWSRecovery(wireCtx, cliproxyexecutor.WSRecoveryReasonUpgradeRejected, 0)
		return e.CodexExecutor.executeStream(wireCtx, auth, req, opts, true)
	}
	turn.MarkNativeWebsocket()
	stream := x.newStream(wireCtx)
	if err = stream.bootstrap(wireCtx, gate); err != nil {
		x.releaseReader(wireCtx, "bootstrap_error", err)
		x.unlockSession()
		x.bodies.release()
		x.captured.Finish(err)
		return nil, err
	}
	stream.bindControls(wireCtx)
	headers := e.successfulResponseHeaders(auth, x.upstreamHeaders)
	go stream.run(wireCtx)
	return &cliproxyexecutor.StreamResult{Headers: headers, Chunks: stream.out}, nil
}
