package executor

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

// A complete frame may be retried once on a new connection. An incremental
// request is tied to a connection generation and must be replayed by the
// caller with its complete history instead.
func (e *XAIWebsocketsExecutor) sendWebsocketTurn(ctx context.Context, turn *xaiWebsocketStreamTurn, auth *cliproxyauth.Auth, opts cliproxyexecutor.Options, headers http.Header, required bool) (http.Header, bool, error) {
	var authID, authLabel, authType, authValue string
	if auth != nil {
		authID = auth.ID
		authLabel = auth.Label
		authType, authValue = auth.AccountInfo()
	}
	sess := turn.sess
	for retry := false; ; retry = true {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if selectedAuthInstanceRetired(opts) {
			return nil, false, errXAIWebsocketSessionTerminated
		}
		if retry {
			if plan := helps.XAIPlanFromOptions(opts); plan != nil {
				plan.ApplyAttemptHeader(headers)
			}
		}
		requestLog := helps.UpstreamRequestLog{URL: turn.wsURL, Method: "WEBSOCKET", Headers: headers.Clone(),
			Body: turn.wsReqBody, Provider: e.Identifier(), AuthID: authID, AuthLabel: authLabel, AuthType: authType, AuthValue: authValue}
		helps.RecordAPIWebsocketRequest(ctx, e.cfg, requestLog)
		logXAIWebsocketRequest(ctx, turn.executionSessionID, authID, turn.wsURL, turn.wsReqBody)
		conn, hs, errDial := e.ensureUpstreamConn(ctx, auth, sess, authID, turn.wsURL, headers)
		if errDial != nil || conn == nil {
			if errDial == nil {
				errDial = fmt.Errorf("xai websockets executor: empty upgrade connection")
			}
			body := websocketHandshakeBody(hs)
			if hs != nil && hs.StatusCode > 0 {
				helps.RecordAPIWebsocketUpgradeRejection(ctx, e.cfg, websocketUpgradeRequestLog(requestLog), hs.StatusCode, hs.Header.Clone(), body)
				return nil, false, xaiStatusErrFromResponse(hs.StatusCode, body, hs.Header, time.Now())
			}
			stage := "dial"
			if retry {
				stage = "dial_retry"
			}
			helps.RecordAPIWebsocketError(ctx, e.cfg, stage, errDial)
			return nil, false, errDial
		}
		recordAPIWebsocketHandshake(ctx, e.cfg, hs)
		turn.reporter.StartResponseTTFT()
		turn.attachReader(ctx, conn)
		errSend := writeCurrentXAIWebsocketMessage(ctx, auth, sess, conn, turn.wsReqBody)
		if errSend == nil {
			if hs == nil {
				return nil, retry, nil
			}
			return hs.Header.Clone(), retry, nil
		}
		stage := "send"
		if retry {
			stage = "send_retry"
		}
		helps.RecordAPIWebsocketError(ctx, e.cfg, stage, errSend)
		if sess == nil {
			logXAIWebsocketDisconnected(turn.executionSessionID, authID, turn.wsURL, "send_error", errSend)
			turn.closeSessionless()
			return nil, false, errSend
		}
		sess.clearActiveForConn(turn.readCh, conn)
		if required {
			e.invalidateUpstreamConnWithoutDisconnectNotify(sess, conn, "send_error", errSend)
			return nil, false, helps.CodexWebsocketReplayError(ctx, errSend)
		}
		if retry || cliproxyexecutor.SingleAttempt(ctx) || !helps.RequestBodyReplayable(ctx, opts) {
			e.invalidateUpstreamConn(sess, conn, "send_error", errSend)
			return nil, false, errSend
		}
		e.invalidateUpstreamConnWithoutDisconnectNotify(sess, conn, "send_error", errSend)
	}
}

func (turn *xaiWebsocketStreamTurn) attachReader(ctx context.Context, conn *websocket.Conn) {
	turn.conn = conn
	if turn.sess != nil {
		turn.readCh = make(chan codexWebsocketRead, codexWebsocketReadBuffer)
		turn.sess.activateReader(turn.readCh, conn)
		return
	}
	logXAIWebsocketConnected(turn.executionSessionID, turn.authID, turn.wsURL)
	closeConn := sync.OnceFunc(func() {
		if err := conn.Close(); err != nil {
			log.WithError(err).Debug("xai websockets executor: close request socket")
		}
	})
	stop := context.AfterFunc(ctx, closeConn)
	turn.closeSessionless = func() { stop(); closeConn() }
}
