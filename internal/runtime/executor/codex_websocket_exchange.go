package executor

import (
	"context"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
)

// codexWSExchange owns a single upstream attempt. The reusable session has
// its own lifetime; a redial replaces only this attempt's connection and reader.
type codexWSExchange struct {
	executor        *CodexWebsocketsExecutor
	auth            *cliproxyauth.Auth
	opts            cliproxyexecutor.Options
	reporter        *helps.UsageReporter
	request         codexWSRequest
	bodies          codexWSBodies
	session         *codexWebsocketSession
	conn            *websocket.Conn
	readCh          chan codexWebsocketRead
	captured        *requestcapture.Send
	guard           *helps.CodexResponseGuard
	upstreamHeaders http.Header

	stream, fallback    bool
	bufferBootstrap     bool
	bootstrapTimeout    time.Duration
	estimateClaudeInput int64
	turn                *cliproxyexecutor.WebsocketTurn
	steering            bool
	controls            codexWSControls
}

func (e *CodexWebsocketsExecutor) newWebsocketExchange(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, stream bool) *codexWSExchange {
	baseModel := thinking.ParseSuffix(req.Model).ModelName
	reporter := helps.NewUsageReporter(ctx, e.Identifier(), baseModel, auth, stream)
	reporter.SetCodexClientRequest(req, opts, usage.TransportWebSocket)
	return &codexWSExchange{executor: e, auth: auth, reporter: reporter, stream: stream,
		request: codexWSRequest{model: req.Model, baseModel: baseModel, from: opts.SourceFormat, to: sdktranslator.FormatCodex}}
}

func (x *codexWSExchange) lockSession() bool {
	if id := executionSessionIDFromOptions(x.opts); id != "" {
		x.session = x.executor.getOrCreateSession(id)
		if x.session == nil {
			return false
		}
		x.session.reqMu.Lock()
	}
	return true
}

func (x *codexWSExchange) unlockSession() {
	if x.session != nil {
		x.session.reqMu.Unlock()
	}
}

func (x *codexWSExchange) instructionChain() *helps.CodexInstructionChain {
	if x.session == nil {
		return nil
	}
	return &x.session.instructionChain
}

func (x *codexWSExchange) releaseReader(ctx context.Context, reason string, err error) {
	if x.session != nil {
		if x.readCh != nil {
			x.session.clearActiveForConn(x.readCh, x.conn)
		}
		return
	}
	if x.conn == nil {
		return
	}
	if !x.stream && err != nil {
		reason = "error"
	}
	logCodexWebsocketDisconnected(executionSessionIDFromOptions(x.opts), x.auth.ID, x.request.wsURL, reason, err, helps.CodexPromptCacheLogRedactor(ctx))
	if errClose := x.conn.Close(); errClose != nil {
		log.Errorf("codex websockets executor: close websocket error: %v", errClose)
	}
}

func (x *codexWSExchange) requestLog(body []byte) helps.UpstreamRequestLog {
	authType, authValue := x.auth.AccountInfo()
	return helps.UpstreamRequestLog{
		URL: x.request.wsURL, Method: "WEBSOCKET", Headers: x.request.headers.Clone(),
		Body: x.request.instructions.LogBody(body), Provider: x.executor.Identifier(),
		AuthID: x.auth.ID, AuthLabel: x.auth.Label, AuthType: authType, AuthValue: authValue,
	}
}

func (x *codexWSExchange) rejectUpgrade(ctx context.Context, attempt helps.UpstreamRequestLog, resp *http.Response, dialErr error, req *cliproxyexecutor.Request, opts *cliproxyexecutor.Options) error {
	e, auth, video := x.executor, x.auth, x.request.video
	helps.RecordAPIWebsocketRequest(ctx, e.cfg, attempt)
	body := websocketHandshakeBody(resp)
	captureCodexWebsocketHandshakeError(ctx, x.request.headers, resp, video.SanitizeError(body), dialErr)
	if resp != nil && resp.StatusCode >= 400 {
		x.reporter.ObserveHTTPResponse(resp.StatusCode, resp.Header)
		x.reporter.ObserveCodexResponse(body, "json")
	}
	body = codexauth.SanitizeAgentIdentityErrorBody(authMetadata(auth), body)
	if resp != nil {
		helps.RecordAPIWebsocketUpgradeRejection(ctx, e.cfg, websocketUpgradeRequestLog(attempt), resp.StatusCode, resp.Header.Clone(), video.SanitizeError(body))
		if resp.StatusCode == http.StatusUpgradeRequired && !cliproxyexecutor.SingleAttempt(ctx) &&
			(!x.stream || !x.steering && !cliproxyexecutor.RequiredUpstreamWebsocket(ctx)) &&
			helps.ClassifyCodexLimit(body) == helps.CodexNoLimit {
			// Take both original slices before checking replayability. A concurrent
			// release invalidates replay before replacing the buffers.
			x.bodies.restoreFallback(req, opts)
			if helps.RequestBodyReplayable(ctx, x.opts) {
				x.fallback = true
				return nil
			}
		}
		if resp.StatusCode > 0 {
			failure := newCodexWebsocketHandshakeStatusErr(resp.StatusCode, body, resp.Header)
			helps.SanitizeCodexVideoFailure(video, &failure.msg, &failure.responseBody)
			return failure
		}
	}
	helps.RecordAPIWebsocketError(ctx, e.cfg, "dial", dialErr)
	return dialErr
}

func (x *codexWSExchange) dial(ctx context.Context) (*websocket.Conn, *http.Response, error) {
	return x.executor.ensureUpstreamConn(ctx, x.auth, x.session, x.auth.ID, x.request.wsURL, x.request.headers, x.request.model)
}

func (x *codexWSExchange) applyTime(ctx context.Context, body []byte) []byte {
	e, q := x.executor, &x.request
	route := e.websocketTimeRoute(x.session, x.conn, x.auth, q.httpURL)
	return helps.ApplyCodexTimeContext(ctx, e.regions, x.auth, route, body, q.timeContext, false)
}

func (x *codexWSExchange) observeHandshake(ctx context.Context, attempt helps.UpstreamRequestLog, resp *http.Response) {
	helps.RecordAPIWebsocketRequest(ctx, x.executor.cfg, attempt)
	recordAPIWebsocketHandshake(ctx, x.executor.cfg, resp)
	if resp != nil {
		x.upstreamHeaders = resp.Header.Clone()
	}
	if !x.request.declaresTools {
		x.request.tools = x.session.multiAgentResponseForConn(x.conn)
	}
}

func (x *codexWSExchange) open(ctx context.Context, req *cliproxyexecutor.Request, opts *cliproxyexecutor.Options) error {
	e, auth, q := x.executor, x.auth, &x.request
	envelope := buildCodexWebsocketRequestBody(x.bodies.upstream.Bytes())
	if len(envelope) == 0 {
		invalid := codexStreamStatusErr(http.StatusBadRequest, "invalid websocket request envelope", "invalid_request", "invalid_request_error", nil)
		invalid.skipAuthResult = true
		return invalid
	}
	body := envelope
	attempt := x.requestLog(body)
	cliproxyexecutor.SetWebsocketTarget(ctx, x.request.wsURL)
	conn, resp, err := x.dial(ctx)
	if err != nil {
		return x.rejectUpgrade(ctx, attempt, resp, err, req, opts)
	}
	if err = q.instructions.Bind(x.instructionChain(), conn); err != nil {
		captureCodexWebsocketHandshakeError(ctx, q.headers, resp, nil, err)
		if x.session == nil {
			_ = conn.Close()
		}
		return err
	}
	x.conn = conn
	body = x.applyTime(ctx, body)
	if len(x.controls.initial) > 0 {
		body = x.controls.initial
	}
	attempt.Body = q.instructions.LogBody(body)
	x.observeHandshake(ctx, attempt, resp)
	x.bodies.releaseFallback()
	if x.session == nil {
		logCodexWebsocketConnected(executionSessionIDFromOptions(x.opts), auth.ID, q.wsURL, helps.CodexPromptCacheLogRedactor(ctx))
	} else {
		x.readCh = make(chan codexWebsocketRead, codexWebsocketReadBuffer)
		x.session.setActiveForConn(x.readCh, conn)
	}
	x.reporter.StartResponseTTFT()
	x.captured, err = writeCurrentCodexWebsocketMessage(ctx, auth, x.session, conn, body, q.headers, resp)
	redialed := err != nil
	if redialed {
		if errRetry := x.retryWrite(ctx, err, envelope); errRetry != nil {
			x.releaseReader(ctx, "send_error", errRetry)
			return errRetry
		}
	} else if len(x.controls.initial) == 0 {
		// Only a successful send on the same connection can inherit effort.
		x.session.inheritUsageEffort(x.conn, x.reporter, body, "")
	}
	x.controls.initial = nil
	if x.turn != nil {
		connection, recovery := "reused", ""
		if resp != nil || redialed {
			connection = "new"
			x.turn.MarkConnectionChanged()
			if redialed || x.turn.PreviousAuthID == auth.ID {
				recovery = "reconnected"
			}
		}
		cliproxyexecutor.ObserveWSTransport(ctx, "", "websocket", "", connection, recovery)
	}
	x.reporter.MarkCodexFrameSent()
	x.guard = e.newWebsocketResponseGuard(ctx, auth, x.session, x.conn, q.model, x.opts, x.stream, q.headers, x.upstreamHeaders)
	return nil
}

// Only an unsent, replayable standalone request may redial. Keep the new
// reader paired with its connection even when the retry itself fails.
func (x *codexWSExchange) retryWrite(ctx context.Context, sendErr error, envelope []byte) error {
	if x.turn != nil {
		cliproxyexecutor.ObserveWSRecovery(ctx, cliproxyexecutor.WSRecoveryReasonSendError, 0)
	}
	e, sess := x.executor, x.session
	if x.steering || cliproxyexecutor.RequiredUpstreamWebsocket(ctx) {
		if sess != nil {
			e.invalidateUpstreamConnWithoutDisconnectNotify(sess, x.conn, "send_error", sendErr)
		}
		return codexWebsocketContinuationError(ctx, x.auth, sendErr)
	}
	if x.stream {
		helps.RecordAPIWebsocketError(ctx, e.cfg, "send", sendErr)
	}
	if sess != nil {
		e.invalidateUpstreamConn(sess, x.conn, "send_error", sendErr)
	}
	if sess == nil || !helps.CanRedialCodexWebsocket(sendErr) || cliproxyexecutor.SingleAttempt(ctx) || !helps.RequestBodyReplayable(ctx, x.opts) {
		if !x.stream {
			helps.RecordAPIWebsocketError(ctx, e.cfg, "send", sendErr)
		}
		return sendErr
	}
	conn, resp, err := x.dial(ctx)
	if err != nil || conn == nil {
		if err == nil {
			err = sendErr
		}
		captureCodexWebsocketHandshakeError(ctx, x.request.headers, resp, nil, err)
		closeHTTPResponseBody(resp, "codex websockets executor: close handshake response body error")
		helps.RecordAPIWebsocketError(ctx, e.cfg, "dial_retry", err)
		return err
	}
	x.readCh = sess.replaceActiveForConn(x.readCh, x.conn, conn)
	x.conn = conn
	// The route may change after redial, so reapply only the per-connection
	// context to the saved envelope, never to an already patched frame.
	body := x.applyTime(ctx, envelope)
	x.observeHandshake(ctx, x.requestLog(body), resp)
	x.captured, err = writeCurrentCodexWebsocketMessage(ctx, x.auth, sess, conn, body, x.request.headers, resp)
	if err != nil {
		e.invalidateUpstreamConn(sess, conn, "send_error", err)
		helps.RecordAPIWebsocketError(ctx, e.cfg, "send_retry", err)
	}
	return err
}
