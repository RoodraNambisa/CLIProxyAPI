package openai

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
)

// The forwarding goroutine owns all application writes and proactive Pings
// for this turn. Disconnect handling arbitrates terminal writes in the writer.
type responsesWebsocketForwarder struct {
	handler   *OpenAIResponsesAPIHandler
	writer    *responsesWebsocketWriter
	cancel    handlers.APIHandlerCancelFunc
	timeline  *strings.Builder
	sessionID string
	tools     *responsesWebsocketToolCacheTurn
	ping      *time.Timer
	interval  time.Duration
}

func (h *OpenAIResponsesAPIHandler) forwardResponsesWebsocket(
	c *gin.Context,
	conn responsesWebsocketOutput,
	cancel handlers.APIHandlerCancelFunc,
	data <-chan []byte,
	errs <-chan *interfaces.ErrorMessage,
	wsTimelineLog *strings.Builder,
	sessionID string,
	toolPairState *websocketToolPairState,
	turns ...*responsesWebsocketToolCacheTurn,
) ([]byte, *interfaces.ErrorMessage, error) {
	writer := newResponsesWebsocketWriter(conn)
	requestCtx := context.Background()
	if c != nil && c.Request != nil {
		requestCtx = c.Request.Context()
	}
	var tools *responsesWebsocketToolCacheTurn
	if len(turns) > 0 && turns[0] != nil {
		tools = turns[0]
	} else {
		tools = newResponsesWebsocketToolCacheTurn(toolPairState)
	}
	if len(turns) == 0 {
		// Standalone forwarding owns its cache. The connection loop waits for
		// delivery and upstream teardown before committing a supplied turn.
		defer tools.commit()
	}
	f := responsesWebsocketForwarder{
		handler: h, writer: writer, cancel: cancel, tools: tools,
		timeline: wsTimelineLog, sessionID: sessionID,
	}
	var incoming <-chan responsesWebsocketRequestMessage
	if tools.socket != nil {
		incoming = tools.socket.input
	}
	var ping <-chan time.Time
	if h != nil && h.BaseAPIHandler != nil {
		f.interval = handlers.StreamingKeepAliveInterval(h.ConfigSnapshot())
	}
	if f.interval > 0 {
		f.ping = time.NewTimer(f.interval)
		defer f.ping.Stop()
		ping = f.ping.C
	}

	frames := responsesWebsocketFrames{output: []byte("[]")}
	for {
		select {
		case <-requestCtx.Done():
			cancel(requestCtx.Err())
			return frames.output, nil, requestCtx.Err()
		case input := <-incoming:
			interrupted, errControl := tools.socket.handle(c, h, writer, input, frames.completed)
			if errControl != nil {
				cancel(errControl)
				return frames.output, nil, errControl
			}
			if interrupted {
				if turn := tools.socket.turn; turn != nil {
					turn.LocalInterrupt.Store(true)
				}
				cancel(context.Canceled)
				errWrite := tools.socket.localInterrupt(writer, frames.indexed, frames.fallback)
				writer.delivery.Finish(499)
				if errWrite == nil {
					writer.captureTerminal("response.cancelled", "")
				}
				return frames.output, nil, errWrite
			}
		case <-ping:
			// No network timeout is imposed on an established socket.
			if errPing := writer.WriteControl(websocket.PingMessage, nil, time.Time{}); errPing != nil {
				cancel(errPing)
				return frames.output, nil, errPing
			}
			f.ping.Reset(f.interval)
		case failure, ok := <-errs:
			if !ok {
				errs = nil
				continue
			}
			if frames.completed && (tools.socket == nil || !tools.socket.steering) {
				// A completed response wins over a late transport failure unless
				// steering could have started another response.
				tools.succeeded = frames.successful && requestCtx.Err() == nil
				cancel(nil)
				return frames.output, nil, nil
			}
			msg, err := f.forwardError(c, failure, frames.outputStarted, false)
			return frames.output, msg, err
		case chunk, ok := <-data:
			if !ok {
				if frames.completed {
					tools.succeeded = frames.successful && requestCtx.Err() == nil
					cancel(nil)
					return frames.output, nil, nil
				}
				msg, err := f.incomplete(c, requestCtx, errs, frames.outputStarted)
				return frames.output, msg, err
			}
			if msg, err := f.forwardChunk(c, &frames, chunk); msg != nil || err != nil {
				return frames.output, msg, err
			}
		}
	}
}

func (f *responsesWebsocketForwarder) incomplete(c *gin.Context, ctx context.Context, errs <-chan *interfaces.ErrorMessage, outputStarted bool) (*interfaces.ErrorMessage, error) {
	if failure := takePendingStreamError(errs); failure != nil {
		return f.forwardError(c, failure, outputStarted, false)
	}
	// A disconnect can make both the closed stream and ctx.Done ready.
	if err := ctx.Err(); err != nil {
		f.cancel(err)
		return nil, err
	}
	// The disconnect observer may own the terminal write before the reader exits.
	if f.writer.closing.Load() {
		f.cancel(websocket.ErrCloseSent)
		return nil, websocket.ErrCloseSent
	}
	failure := &interfaces.ErrorMessage{
		StatusCode: http.StatusRequestTimeout,
		Error:      fmt.Errorf("stream closed before response.completed"),
	}
	return f.forwardError(c, failure, outputStarted, true)
}

func (f *responsesWebsocketForwarder) forwardError(c *gin.Context, failure *interfaces.ErrorMessage, outputStarted, warnWriteFailure bool) (*interfaces.ErrorMessage, error) {
	if failure == nil {
		f.cancel(nil)
		return nil, nil
	}
	f.handler.LoggingAPIResponseError(context.WithValue(context.Background(), "gin", c), failure)
	markAPIResponseTimestamp(c)
	socket := f.tools.socket
	replay, overloaded, pool := websocketRecoveryDecision(socket, failure, outputStarted)
	if replay {
		f.cancel(failure.Error)
		errClose := f.writer.closeForRecovery(websocket.CloseServiceRestart, "resend full conversation without previous_response_id")
		if errClose == websocket.ErrCloseSent {
			socket.turn.FinishDelivery(true)
		}
		return failure, errClose
	}
	if overloaded {
		failure = websocketPoolHeaders(failure, pool)
	}
	if matched, errClose := f.writer.closeForUpstreamError(failure.Error); matched {
		f.cancel(failure.Error)
		if errClose != nil {
			return failure, errClose
		}
		return failure, websocket.ErrCloseSent
	}
	payload, errWrite := f.handler.writePublicResponsesWebsocketError(c, f.writer, f.timeline, failure)
	if errWrite == nil && socket != nil && socket.turn.ObservedTerminal(socket.activeID) {
		socket.recordTerminal(socket.activeID, false)
	}
	logResponsesWebsocketErrorFrame(c, f.sessionID, payload, errWrite, warnWriteFailure)
	f.cancel(failure.Error)
	if errWrite != nil {
		return failure, errWrite
	}
	if overloaded {
		return failure, f.writer.closeForRecovery(websocket.CloseTryAgainLater, "upstream overloaded")
	}
	return failure, nil
}
