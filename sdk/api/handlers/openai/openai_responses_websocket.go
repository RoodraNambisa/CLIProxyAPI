package openai

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

const (
	wsRequestTypeCreate   = "response.create"
	wsRequestTypeAppend   = "response.append"
	wsEventTypeError      = "error"
	wsEventTypeCompleted  = "response.completed"
	wsEventTypeDone       = "response.done"
	wsEventTypeFailed     = "response.failed"
	wsEventTypeIncomplete = "response.incomplete"
	wsTurnStateHeader     = "x-codex-turn-state"
	wsTimelineBodyKey     = "WEBSOCKET_TIMELINE_OVERRIDE"
)

var responsesWebsocketUpgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

// Connection state is owned by the handler loop. The reader and disconnect
// observer receive only the synchronization primitives they need.
type responsesWebsocketConnection struct {
	id            string
	socket        *responsesSocket
	writer        *responsesWebsocketWriter
	conversations responsesWebsocketConversations
	epoch         *atomic.Uint64
	disconnect    *responsesWebsocketDisconnect
	timeline      *strings.Builder
}

// The capture policy is sampled again when each queued request is admitted.
type responsesWebsocketCaptureSource struct {
	store   *requestcapture.Store
	seed    requestcapture.Seed
	upgrade http.Header
}

// ResponsesWebsocket handles websocket requests for /v1/responses.
// It accepts `response.create` and `response.append` requests and streams
// response events back as JSON websocket text messages.
func (h *OpenAIResponsesAPIHandler) ResponsesWebsocket(c *gin.Context) {
	upgrader := responsesWebsocketUpgrader
	if snapshot := h.ConfigSnapshot(); snapshot != nil {
		upgrader.EnableCompression = snapshot.CodexWebsocketCompression
	}
	upgradeHeaders := websocketUpgradeHeaders(c.Request)
	conn, err := upgrader.Upgrade(c.Writer, c.Request, upgradeHeaders)
	if err != nil {
		return
	}
	writer := newResponsesWebsocketWriter(conn)
	capture := responsesWebsocketCaptureSource{
		store:   h.CaptureStore,
		seed:    requestcapture.SocketSeed(logging.GetGinRequestID(c), c.FullPath(), c.GetString("apiKey")),
		upgrade: upgradeHeaders,
	}
	readCtx, stopReading := context.WithCancelCause(c.Request.Context())
	c.Request = c.Request.WithContext(readCtx)
	stopCloseOnCancel := context.AfterFunc(readCtx, func() { _ = writer.abort() })
	defer stopCloseOnCancel()
	var inputEpoch atomic.Uint64
	incoming, readerDone := readResponsesWebsocketRequests(readCtx, stopReading, conn, &inputEpoch)
	defer func() {
		stopReading(context.Canceled)
		_ = writer.Close()
		<-readerDone
	}()
	socket := &responsesSocket{input: incoming, access: h.WebsocketAccess, live: h.BaseAPIHandler}
	if cfg := h.ConfigSnapshot(); cfg != nil {
		socket.steering = cfg.CodexResponseSteering
	}
	session := responsesWebsocketConnection{
		conversations: responsesWebsocketConversations{pairs: &h.toolPairs},
		id:            uuid.NewString(), writer: writer, socket: socket, epoch: &inputEpoch,
	}
	defer session.conversations.close()
	log.Infof("responses websocket: client connected id=%s remote=%s", executorhelps.CodexWebsocketSessionLogID(session.id), websocketClientAddress(c))

	session.disconnect = h.observeResponsesWebsocketDisconnect(c, writer, session.id)
	defer session.disconnect.stop()
	// A single file spans this connection. Keep its policy fixed across turns.
	policy, hasFileLogger := c.Get(logging.RequestLogEnabledKey)
	recordTimeline, _ := policy.(bool)
	if !hasFileLogger {
		cfg := h.ConfigSnapshot()
		recordTimeline = cfg != nil && cfg.RequestLog
	}
	if recordTimeline {
		session.timeline = &strings.Builder{}
	}
	var terminateErr error
	defer func() { session.close(c, h, terminateErr, hasFileLogger) }()

	for {
		message := socket.next(readCtx, writer, stopReading)
		if cause := context.Cause(readCtx); cause != nil {
			terminateErr = cause
			if websocket.IsCloseError(cause, websocket.CloseNormalClosure, websocket.CloseGoingAway, websocket.CloseNoStatusReceived) {
				log.Infof("responses websocket: client disconnected id=%s error=%v", executorhelps.CodexWebsocketSessionLogID(session.id), executorhelps.CodexWebsocketLogError(cause, util.PromptCacheLogForGin(c)))
			}
			return
		}
		if message.kind != websocket.TextMessage && message.kind != websocket.BinaryMessage {
			continue
		}
		if errAuth := socket.authorize(c); errAuth != nil {
			_ = websocketControlError(writer, message.payload, http.StatusUnauthorized, errAuth)
			return
		}
		if message.epoch != inputEpoch.Load() {
			if errWrite := websocketControlError(writer, message.payload, http.StatusBadRequest, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()); errWrite != nil {
				return
			}
			continue
		}
		if keepOpen, errTurn := session.handleTurn(c, h, &capture, message); !keepOpen {
			terminateErr = errTurn
			return
		}
	}
}

func (s *responsesWebsocketConnection) close(c *gin.Context, h *OpenAIResponsesAPIHandler, cause error, hasFileLogger bool) {
	select {
	case upstream := <-s.disconnect.cause:
		if upstream != nil {
			cause = upstream
		}
	default:
	}
	if cause != nil {
		// Standalone SDK consumers retain the final diagnostic without
		// collecting the entire message history.
		if !hasFileLogger && s.timeline == nil {
			s.timeline = &strings.Builder{}
		}
		if s.timeline != nil {
			appendWebsocketTimelineDisconnect(s.timeline, cause, time.Now(), util.PromptCacheLogForGin(c))
		}
	} else {
		log.Infof("responses websocket: session closing id=%s", executorhelps.CodexWebsocketSessionLogID(s.id))
	}
	if h != nil && h.AuthManager != nil {
		h.AuthManager.CloseExecutionSession(s.id)
		log.Infof("responses websocket: upstream execution session closed id=%s", executorhelps.CodexWebsocketSessionLogID(s.id))
	}
	if s.timeline != nil {
		setWebsocketTimelineBody(c, s.timeline.String())
	}
	if errClose := s.writer.Close(); errClose != nil {
		log.Warnf("responses websocket: close connection error: %v", executorhelps.CodexWebsocketLogError(errClose, util.PromptCacheLogForGin(c)))
	}
}

// The disconnect observer may outlive one logical turn. Its error projection
// must use that turn's frozen policy, and its close must wait for delivery.
type responsesWebsocketDisconnect struct {
	handler    atomic.Pointer[handlers.BaseAPIHandler]
	forwarding atomic.Pointer[chan struct{}]
	cause      chan error
	stopCh     chan struct{}
	done       chan struct{}
}

func (h *OpenAIResponsesAPIHandler) observeResponsesWebsocketDisconnect(c *gin.Context, writer *responsesWebsocketWriter, sessionID string) *responsesWebsocketDisconnect {
	d := &responsesWebsocketDisconnect{}
	d.handler.Store(handlers.NewBaseAPIHandlers(h.ConfigSnapshot(), h.AuthManager))
	if h.AuthManager == nil {
		return d
	}
	exec, ok := h.AuthManager.Executor("codex")
	if !ok || exec == nil {
		return d
	}
	subscriber, ok := exec.(interface{ UpstreamDisconnectChan(string) <-chan error })
	if !ok || subscriber == nil {
		return d
	}
	disconnect := subscriber.UpstreamDisconnectChan(sessionID)
	if disconnect == nil {
		return d
	}
	d.cause = make(chan error, 1)
	d.stopCh = make(chan struct{})
	d.done = make(chan struct{})
	go d.observe(c.Request.Context(), c, writer, disconnect)
	return d
}

func (d *responsesWebsocketDisconnect) observe(ctx context.Context, c *gin.Context, writer *responsesWebsocketWriter, disconnect <-chan error) {
	defer close(d.done)
	select {
	case <-d.stopCh:
		return
	case err := <-disconnect:
		d.cause <- err
		// The upstream can observe EOF immediately after queueing a terminal.
		if delivered := d.forwarding.Load(); delivered != nil {
			select {
			case <-*delivered:
			case <-ctx.Done():
				return
			case <-d.stopCh:
				return
			}
		}
		writer.closeForUpstreamDisconnect(err, func(cause error) ([]byte, error) {
			base := d.handler.Load()
			projected := base.RewriteExecutionErrorResponseForGin(c, handlers.ExecutionErrorMessage(cause))
			projected = base.ProjectChatGPTWebImageErrorResponse(c, projected)
			return buildResponsesWebsocketErrorPayloadForClient(base, projected)
		})
	}
}

func (d *responsesWebsocketDisconnect) stop() {
	if d.stopCh != nil {
		close(d.stopCh)
		<-d.done
	}
}

func websocketClientAddress(c *gin.Context) string {
	return logging.ResolveClientIP(c)
}

func websocketUpgradeHeaders(req *http.Request) http.Header {
	headers := http.Header{}
	if req == nil {
		return headers
	}

	// Keep the same sticky turn-state across reconnects when provided by the client.
	turnState := strings.TrimSpace(req.Header.Get(wsTurnStateHeader))
	if turnState != "" {
		headers.Set(wsTurnStateHeader, turnState)
	}
	return headers
}
