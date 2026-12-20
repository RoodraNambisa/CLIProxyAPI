package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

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
