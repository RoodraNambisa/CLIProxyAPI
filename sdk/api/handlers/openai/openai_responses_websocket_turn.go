package openai

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
)

// The execution payload and the history snapshot have different lifetimes.
// Only the snapshot can survive a successful delivery.
type responsesWebsocketTurnInput struct {
	request, history []byte
	initialSteer     []byte
	epoch            uint64
}

// A local validation error keeps the socket open if its reply was written.
// The diagnostic error is separate because control rejections do not produce
// disconnect events in the connection timeline.
func (s *responsesWebsocketConnection) handleTurn(c *gin.Context, live *OpenAIResponsesAPIHandler, capture *responsesWebsocketCaptureSource, message responsesWebsocketRequestMessage) (keepOpen bool, disconnectErr error) {
	var session *requestcapture.Session
	var captureModel *string
	if capture.store != nil {
		capture.seed.Turn++
		if session = capture.store.Active(); session != nil {
			captureModel = &capture.seed.Model
		}
	}

	fixedTargetID := c.GetString(sdkaccess.CredentialTargetAuthIDContextKey)
	if fixedTargetID == "" && s.socket.bound.AuthID != "" {
		s.socket.releaseUnboundControl(&s.conversations)
	}
	request, initialSteer, errControl := s.socket.prepare(c, live, &s.conversations, message.payload)
	if errControl == nil && message.afterCompletion && !s.socket.deliveredParent(message.payload) {
		errControl = cliproxyexecutor.ErrNoActiveResponse
	}
	if errControl != nil {
		if errControl == cliproxyexecutor.ErrNoActiveResponse && s.socket.completedInterrupt(message.payload) {
			return true, nil
		}
		if session != nil {
			capture.seed.Model = gjson.GetBytes(message.payload[:min(len(message.payload), 4096)], "model").Str
			s.writer.beginCapture(session, capture.seed, message, c.Request.Header, capture.upgrade)
			capture.seed.Model = ""
		}
		errWrite := websocketControlError(s.writer, message.payload, http.StatusBadRequest, errControl)
		s.writer.finishCapture("failed")
		return errWrite == nil, nil
	}
	conversation, payload, warmParent := s.conversations.selectTurn(c, request, captureModel)
	if session != nil {
		s.writer.beginCapture(session, capture.seed, message, c.Request.Header, capture.upgrade)
		capture.seed.Model = ""
	}

	// Freeze policy once per logical turn, including credential preparation
	// and the wait for initial upstream output.
	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(live.ConfigSnapshot(), live.AuthManager))
	s.writer.beginTurn()
	if len(initialSteer) != 0 {
		event := gjson.GetBytes(initialSteer, "event_id")
		if event.Type == gjson.String && len(event.Str) <= 1024 {
			s.writer.controlEventID = event.Str
		}
	}
	s.disconnect.handler.Store(h.BaseAPIHandler)
	util.RegisterPromptCacheLogPolicy(c, payload)
	h.BeginChatGPTWebImageErrorSanitization(c, false)
	if s.timeline != nil {
		appendWebsocketTimelineEvent(s.timeline, "request", payload, time.Now(), util.PromptCacheLogForGin(c))
	}
	route := s.planRoute(h, conversation, payload, fixedTargetID, warmParent != nil)
	s.conversations.resume = nil
	local := shouldHandleResponsesWebsocketPrewarmLocally(payload, route.allowIncremental)
	input := responsesWebsocketTurnInput{initialSteer: initialSteer, epoch: message.epoch}
	var failure *interfaces.ErrorMessage
	switch {
	case route.interruptedParent != nil:
		input.request, input.history, failure = route.interruptedParent.normalize(payload, route.allowIncremental && len(initialSteer) == 0)
	case warmParent != nil && s.socket.bound.AuthID == "":
		input.request, input.history, failure = normalizePrewarmFollowup(payload, warmParent)
	case local && s.socket.bound.AuthID == "":
		// A fresh warmup starts a new root even in the middle of a socket.
		input.request, input.history, failure = normalizeResponseCreateRequest(payload)
	default:
		input.request, input.history, failure = s.socket.normalize(payload, conversation, route.allowIncremental)
	}
	if failure != nil {
		conversation.observeReplayRequest(failure)
		errWrite := s.rejectTurn(c, h, failure, true)
		return errWrite == nil, nil
	}
	if local {
		errWrite := s.prewarm(c, h, conversation, input)
		return errWrite == nil, errWrite
	}
	err := s.executeTurn(c, h, conversation, route, input)
	return err == nil, err
}

func (s *responsesWebsocketConnection) rejectTurn(c *gin.Context, h *OpenAIResponsesAPIHandler, failure *interfaces.ErrorMessage, warn bool) error {
	h.LoggingAPIResponseError(context.WithValue(context.Background(), "gin", c), failure)
	markAPIResponseTimestamp(c)
	payload, err := h.writePublicResponsesWebsocketError(c, s.writer, s.timeline, failure)
	s.writer.finishCapture("failed")
	logResponsesWebsocketErrorFrame(c, s.id, payload, err, warn)
	return err
}

func (input *responsesWebsocketTurnInput) prepareTools(c *gin.Context, h *OpenAIResponsesAPIHandler, socket *responsesSocket, state *websocketToolPairState) *responsesWebsocketToolCacheTurn {
	request := h.prepareOrphanDelegation(c, input.request, func(callID string) bool {
		return state.hasCall(c.Request.Context(), callID, input.request)
	})
	request = h.prepareCodexMultiAgentV2(c, request)
	tools := newResponsesWebsocketToolCacheTurn(state)
	tools.socket = socket
	request = tools.repairRequest(c.Request.Context(), request)
	input.request = dedupeResponsesWebsocketInputItemsByID(request)
	h.PinChatGPTWebImageErrorSanitization(c, coreauth.PayloadHasImageGenerationTool(input.request) && !cliproxyexecutor.IsResponsesCompaction(input.request, ""))
	// Normalization already detached a snapshot. Replace it only if the
	// request changed during policy application or tool repair.
	if !bytes.Equal(input.history, input.request) {
		input.history = bytes.Clone(input.request)
	}
	return tools
}

func (s *responsesWebsocketConnection) executeTurn(c *gin.Context, h *OpenAIResponsesAPIHandler, conversation *responsesWebsocketConversation, route responsesWebsocketRoute, input responsesWebsocketTurnInput) error {
	tools := input.prepareTools(c, h, s.socket, conversation.tools)
	tools.shared = conversation.sharedKey != "" && conversation.scope.Kind != "prewarm"
	defer tools.endDelivery()
	model := gjson.GetBytes(input.request, "model").String()
	readCtx := c.Request.Context()
	if err := readCtx.Err(); err != nil {
		s.writer.finishCapture("cancelled")
		return err
	}
	ctx, cancel := h.GetImageContextWithCancel(h, c, context.Background(), input.request)
	if record := s.writer.capture.record; record != nil {
		ctx = requestcapture.WithRecord(ctx, record)
	}
	s.socket.model = model
	ctx, turn := s.bindTurn(ctx, conversation, route, input)
	var selected atomic.Pointer[string]
	ctx = handlers.WithSelectedAuthIDCallback(ctx, func(id string) {
		if id = strings.TrimSpace(id); id != "" {
			selected.Store(&id)
		}
	})
	if s.socket.steering {
		delivered := make(chan struct{})
		s.disconnect.forwarding.Store(&delivered)
	}
	ctx, s.writer.delivery = usage.WithStreamDelivery(ctx)
	data, failures, streamDone := h.startResponsesWebsocketStream(ctx, model, input.request)
	output, failure, err := h.forwardResponsesWebsocket(c, s.writer, cancel, data, failures, s.timeline, s.id, conversation.tools, tools)

	// Settle delivery before allowing an upstream disconnect to close the
	// writer. Join the internal stream before inspecting the final binding.
	s.writer.finishDelivery(readCtx, failure, err)
	turn.FinishDelivery(false)
	if done := s.disconnect.forwarding.Swap(nil); done != nil {
		close(*done)
	}
	cancel(nil)
	<-streamDone
	s.socket.finish(conversation.scope.Key(), model)
	// A local rejection in a sibling scope did not move the upstream.
	if turn.ConnectionChanged() || (tools.succeeded && !turn.UsedHTTPFallback()) {
		s.conversations.upstreamScope = conversation.scope.Key()
	}
	route.recordSelection(h, conversation, turn, selected.Load())
	s.writer.finishTurnCapture(readCtx, failure, err)
	if err != nil {
		log.Warnf("responses websocket: forward failed id=%s error=%v", executorhelps.CodexWebsocketSessionLogID(s.id), executorhelps.CodexWebsocketLogError(err, util.PromptCacheLogForGin(c)))
		return err
	}
	route.settlePin(conversation, turn, s.socket.bound.AuthID, failure)
	conversation.observeReplayRequest(failure)
	if failure == nil && !tools.succeeded && readCtx.Err() == nil && s.writer.terminalWritten {
		s.rememberInterruption(conversation, turn, model, input)
	}
	if failure == nil && tools.succeeded {
		if conversation.scope.Kind != "prewarm" {
			tools.commit()
		}
		sameConnection := route.sameScope && conversation.pinnedAuthID != "" && route.allowIncremental &&
			!turn.ConnectionChanged() && sharedBranchDefaults(conversation.lastRequest, input.history)
		conversation.advanceReferences(conversation.lastAttemptedAuthID, model, sameConnection)
		conversation.model = model
		conversation.commitResponse(input.history, output, tools.responseID)
		conversation.replayReason = 0
		conversation.lastDelivered = s.socket.steering && s.socket.lastTerminalOK && s.socket.lastTerminalID == tools.responseID
		s.conversations.trimHistory(conversation, responsesWebsocketHistoryBytesLimit)
	}
	return nil
}

func (w *responsesWebsocketWriter) finishTurnCapture(ctx context.Context, failure *interfaces.ErrorMessage, err error) {
	if w.capture.record == nil {
		return
	}
	switch {
	case failure != nil && (failure.StatusCode == 499 || errors.Is(failure.Error, context.Canceled)):
		w.finishCapture("cancelled")
	case failure != nil:
		w.finishCapture("failed")
	case err != nil && ctx.Err() != nil:
		w.finishCapture("cancelled")
	case err != nil:
		w.finishCapture("failed")
	default:
		w.finishCapture("")
	}
}

func (w *responsesWebsocketWriter) finishDelivery(ctx context.Context, failure *interfaces.ErrorMessage, err error) {
	status := handlers.OriginalErrorStatusCode(failure)
	if status == 0 {
		switch {
		case err != nil:
			// A write can observe the disconnect before the reader cancels ctx.
			status = http.StatusBadGateway
			if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, websocket.ErrCloseSent) || executorhelps.IsCodexWebsocketTransportLoss(err) {
				status = 499
			}
		case !w.terminalWritten:
			status = http.StatusRequestTimeout
		}
	}
	w.delivery.Finish(status)
	w.delivery = nil
}
