package executor

import (
	"bytes"
	"context"
	"fmt"
	"net/http"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

// A stream owns the active read channel and reservation until its terminal event or cancellation.
type xaiWebsocketStreamTurn struct {
	sess                              *codexWebsocketSession
	state                             *xaiWebsocketIDState
	conn                              *websocket.Conn
	readCh                            chan codexWebsocketRead
	sentGeneration                    uint64
	idMapper                          *xaiWebsocketRequestIDMapper
	closeSessionless, releaseTurn     func()
	executionSessionID, authID, wsURL string
	warmupRequest                     bool
	wsReqBody                         []byte
	prepared                          *xaiPreparedRequest
	reporter                          *helps.UsageReporter
	metadata                          map[string]any
	model                             string

	out         chan<- cliproxyexecutor.StreamChunk
	translation any
	settled     bool
}

func (e *XAIWebsocketsExecutor) forwardWebsocketTurn(ctx context.Context, out chan cliproxyexecutor.StreamChunk, turn *xaiWebsocketStreamTurn) {
	defer close(out)
	defer turn.releaseTurn()
	turn.out = out
	if ctx == nil {
		ctx = context.Background()
	}
	reason, err := e.readWebsocketTurn(ctx, turn)
	if turn.sess != nil {
		turn.sess.clearActiveForConn(turn.readCh, turn.conn)
		if !turn.settled {
			// A late frame on a socket with no terminal is indistinguishable
			// from the next turn. Unbind before releasing the session lock.
			e.invalidateUpstreamConnWithoutDisconnectNotify(turn.sess, turn.conn, reason, err)
		}
	} else {
		turn.closeSessionless()
		logXAIWebsocketDisconnected(turn.executionSessionID, turn.authID, turn.wsURL, reason, err)
	}
	if err == nil {
		return
	}
	switch reason {
	case "read_error":
		turn.reporter.ObserveCodexResponse(nil, "disconnected")
		helps.RecordAPIWebsocketError(ctx, e.cfg, "read", err)
	case "context_done":
	default:
		helps.RecordAPIWebsocketError(ctx, e.cfg, reason, err)
	}
	turn.reporter.PublishFailure(ctx, err)
	turn.send(ctx, cliproxyexecutor.StreamChunk{Err: err})
}

func (turn *xaiWebsocketStreamTurn) send(ctx context.Context, chunk cliproxyexecutor.StreamChunk) bool {
	select {
	case turn.out <- chunk:
		return true
	case <-ctx.Done():
		return false
	}
}

func (turn *xaiWebsocketStreamTurn) finish(ctx context.Context, commit bool) {
	if commit && turn.sentGeneration != 0 && turn.idMapper != nil {
		turn.state.rememberResponse(turn.idMapper.downstreamResponseID, turn.sentGeneration)
	}
	turn.reporter.EnsurePublished(ctx)
	if metadataBool(turn.metadata, cliproxyexecutor.StreamTerminalMarkerMetadataKey) {
		turn.send(ctx, cliproxyexecutor.SuccessfulStreamTerminalChunk())
	}
}

func (turn *xaiWebsocketStreamTurn) deliver(ctx context.Context, payload []byte) bool {
	var chunks [][]byte
	if cliproxyexecutor.DownstreamWebsocket(ctx) {
		if turn.idMapper != nil {
			payload = turn.idMapper.downstreamResponsePayload(payload)
		}
		chunks = turn.prepared.outputPolicy.RewriteWebsocket(payload)
	} else {
		line := encodeCodexWebsocketAsSSE(payload)
		p := turn.prepared
		chunks = p.outputPolicy.TranslateStream(ctx, p.to, p.responseFormat, turn.model, p.originalPayload, p.body, line, &turn.translation)
	}
	for _, chunk := range chunks {
		if !turn.send(ctx, cliproxyexecutor.StreamChunk{Payload: chunk}) {
			return false
		}
	}
	return true
}

func (e *XAIWebsocketsExecutor) readWebsocketTurn(ctx context.Context, turn *xaiWebsocketStreamTurn) (string, error) {
	var events xaiResponseEvents
	for {
		if err := ctx.Err(); err != nil {
			return "context_done", err
		}
		msgType, payload, errRead := readXAIWebsocketMessage(ctx, turn.sess, turn.conn, turn.readCh)
		if errRead != nil {
			if err := ctx.Err(); err != nil {
				return "context_done", err
			}
			return "read_error", errRead
		}
		if msgType == websocket.BinaryMessage {
			return "unexpected_binary", fmt.Errorf("xai websockets executor: unexpected binary message")
		}
		payload = bytes.TrimSpace(payload)
		if msgType != websocket.TextMessage || len(payload) == 0 {
			continue
		}
		turn.reporter.MarkFirstResponseByte()
		helps.AppendAPIWebsocketResponse(ctx, e.cfg, payload)
		if payload[0] != '{' || !gjson.ValidBytes(payload) {
			return "invalid_frame", statusErr{code: http.StatusBadGateway, msg: "xai websockets executor: invalid response JSON"}
		}
		if wsErr, ok := parseXAIWebsocketError(payload); ok {
			status := http.StatusInternalServerError
			if provider, ok := wsErr.(interface{ StatusCode() int }); ok && provider.StatusCode() > 0 {
				status = provider.StatusCode()
			}
			clearXAIReasoningReplayOnInvalidSignature(ctx, turn.prepared.replayScope, status, payload)
			return "upstream_error", wsErr
		}
		for _, data := range xaiNormalizeReasoningSummaryDataEvents(payload) {
			event, err := events.observe(ctx, turn.prepared, turn.reporter, data)
			if err != nil {
				return "upstream_error", err
			}
			var warmup []byte
			if event.kind == "response.created" && turn.warmupRequest {
				warmup = buildXAIWebsocketWarmupCompletedPayload(event.data)
				logXAIWebsocketWarmupCompleted(ctx, turn.executionSessionID, turn.authID, turn.wsURL, event.data)
			}
			if event.terminal() {
				logXAIWebsocketTerminalResponse(ctx, turn.executionSessionID, turn.authID, turn.wsURL, event.kind, event.data)
				turn.settled = true
			}
			if !turn.deliver(ctx, event.data) {
				return "context_done", ctx.Err()
			}
			if len(warmup) > 0 {
				if !turn.deliver(ctx, warmup) {
					return "context_done", ctx.Err()
				}
				turn.settled = true
				turn.finish(ctx, true)
				return "completed", nil
			}
			if event.terminal() {
				complete := event.kind == "response.completed"
				if complete && !turn.warmupRequest && turn.idMapper != nil && turn.idMapper.state != nil {
					turn.idMapper.state.recordTranscriptTurn(turn.wsReqBody, event.data)
				}
				turn.finish(ctx, complete)
				return "completed", nil
			}
		}
	}
}
