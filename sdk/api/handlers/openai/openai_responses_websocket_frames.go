package openai

import (
	"bytes"
	"encoding/json"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// The parser spans transport chunks. A steering successor resets only the
// response output, never the fact that client-visible output has started.
type responsesWebsocketFrames struct {
	sequence                             responseSequence
	parser                               executorhelps.ResponsesStreamChunks
	indexed                              map[int64][]byte
	fallback                             [][]byte
	output                               []byte
	createdID                            string
	successors                           core.SteerSuccessors
	completed, successful, outputStarted bool
}

func (f *responsesWebsocketForwarder) forwardChunk(c *gin.Context, frames *responsesWebsocketFrames, chunk []byte) (*interfaces.ErrorMessage, error) {
	// Validate the entire chunk before writing any of its events. Consume all
	// borrowed slices before feeding the parser again.
	var batch [4][]byte
	payloads := batch[:0]
	if err := frames.parser.Feed(chunk, func(payload []byte) { payloads = append(payloads, payload) }); err != nil {
		return f.forwardError(c, &interfaces.ErrorMessage{StatusCode: http.StatusBadGateway, Error: err}, frames.outputStarted, true)
	}
	for _, payload := range payloads {
		if failure, err := f.forwardFrame(c, frames, payload); failure != nil || err != nil {
			return failure, err
		}
	}
	return nil, nil
}

func (frames *responsesWebsocketFrames) steerParent(socket *responsesSocket) string {
	if frames.createdID == "" && socket.turn != nil && len(socket.turn.InitialSteer) != 0 {
		return gjson.GetBytes(socket.turn.InitialSteer, "previous_response_id").Str
	}
	return frames.createdID
}

func (frames *responsesWebsocketFrames) resetItems() {
	clear(frames.indexed)
	frames.fallback = nil
}

func (frames *responsesWebsocketFrames) startResponse(socket *responsesSocket, writer *responsesWebsocketWriter, payload []byte) {
	id := gjson.GetBytes(payload, "response.id").Str
	pending := frames.successors.AwaitingID()
	if socket.steering {
		if socket.activeID != "" {
			return
		}
		// The terminal may omit its ID. Use the creation delivered on this
		// stream, even when the upstream reader is several responses ahead.
		if frames.createdID == "" && !pending {
			frames.successors = socket.turn.NewSteerSuccessors()
		}
		parent := frames.steerParent(socket)
		conflict := frames.successors.BodyConflicts(id)
		if parent != "" && !frames.successors.ObserveCreation(payload, id, parent) {
			if !pending && frames.successors.AwaitingID() {
				// Collect items separately. The delivered parent's output and
				// terminal still own the turn if the control is later rejected.
				frames.resetItems()
			}
			return
		}
		if strings.TrimSpace(id) == "" {
			return
		}
		if conflict {
			frames.resetItems()
		}
	}
	frames.bindResponse(socket, writer, id, pending)
}

func (frames *responsesWebsocketFrames) bindResponse(socket *responsesSocket, writer *responsesWebsocketWriter, id string, pending bool) {
	// A peer can reuse IDs. A successful delivery belongs to one turn only.
	frames.createdID = id
	socket.lastTerminalOK = false
	writer.controlEventID = ""
	socket.activeID = id
	if frames.completed || pending {
		writer.beginTurn()
		if !pending {
			frames.resetItems()
		}
		frames.output = []byte("[]")
		frames.completed, frames.successful = false, false
	}
}

// All receipts go to the client. Only a receipt for the initial submission
// can release its event ID or finish a turn before response.created.
func (f *responsesWebsocketForwarder) observeInitialSteer(frames *responsesWebsocketFrames, event string, payload []byte) {
	socket := f.tools.socket
	if socket.activeID != "" || socket.turn == nil || len(socket.turn.InitialSteer) == 0 {
		return
	}
	switch event {
	case "response.steer.accepted", "response.steer.failed", "response.steer.pending":
	default:
		return
	}
	if !socket.turn.ObservedInitialSteer(gjson.GetBytes(payload, "steer.id").Str) {
		return
	}
	// Parentless receipts settle in wire order but cannot prove correlation.
	if parent := gjson.GetBytes(payload, "steer.previous_response_id"); parent.Exists() {
		if parent.Str == "" || parent.Str != gjson.GetBytes(socket.turn.InitialSteer, "previous_response_id").Str {
			return
		}
		f.writer.controlEventID = ""
	}
	if event == "response.steer.failed" || event == "response.steer.pending" {
		f.writer.captureTerminal(event, "")
		frames.completed = true
	}
}

func (f *responsesWebsocketForwarder) forwardFrame(c *gin.Context, frames *responsesWebsocketFrames, payload []byte) (*interfaces.ErrorMessage, error) {
	event := gjson.Get(websocketTranscriptView(payload), "type").String()
	drop := privateResponseEvent(event, true) || privateResponseEvent(event, false) && !isCodexResponsesClientRequest(c)
	payload, _ = frames.sequence.project(payload, event, drop)
	if drop {
		return nil, nil
	}
	terminal := responsesWebsocketTerminalEvent(event)
	socket := f.tools.socket
	if socket != nil && socket.steering && strings.HasPrefix(event, "response.steer.") {
		if err := writeResponsesWebsocketPayload(f.writer, f.timeline, payload, time.Now(), util.PromptCacheLogForGin(c)); err != nil {
			f.cancel(err)
			return nil, err
		}
		f.observeInitialSteer(frames, event, payload)
		return nil, nil
	}
	if socket != nil && event == "response.created" && (!frames.completed || socket.steering) {
		// Keep forwarding unrelated creates without reopening the settled response.
		frames.startResponse(socket, f.writer, payload)
		if !frames.completed {
			f.tools.endDelivery()
		}
	} else if frames.successors.AwaitingID() {
		if terminal && event != wsEventTypeError {
			// Some peers only name the child on its terminal. An uncorrelated
			// failure still needs the original control's event ID.
			id := gjson.GetBytes(payload, "response.id").Str
			conflict := frames.successors.BodyConflicts(id)
			if frames.successors.ConfirmTerminal(payload, id, frames.steerParent(socket)) {
				if conflict {
					frames.resetItems()
				}
				frames.bindResponse(socket, f.writer, id, true)
			} else if event != wsEventTypeFailed || id != "" {
				return nil, nil
			}
		} else if !terminal && strings.HasPrefix(event, "response.") && !frames.successors.ObserveBody(payload, frames.steerParent(socket)) {
			return nil, nil
		}
	} else if frames.completed {
		return nil, nil
	} else if terminal && socket != nil && socket.steering && event != wsEventTypeFailed && event != wsEventTypeError &&
		frames.successors.ConflictsWithActive(socket.activeID, payload) {
		return nil, nil
	}

	if event == "response.output_item.done" {
		if frames.indexed == nil {
			frames.indexed = make(map[int64][]byte)
		}
		collectResponsesWebsocketOutputItem(payload, frames.indexed, &frames.fallback)
		if !frames.successors.AwaitingID() {
			f.tools.recordResponse(payload)
		}
	} else if responsesWebsocketCompletionEvent(event) {
		payload = restoreResponsesWebsocketCompletionOutput(payload, frames.indexed, frames.fallback)
		f.tools.recordResponse(payload)
		frames.output = responseCompletedOutputFromPayloadWithFallback(payload, frames.indexed, frames.fallback)
	}
	var failure *interfaces.ErrorMessage
	if event == wsEventTypeError || event == wsEventTypeFailed {
		failure = responsesWebsocketErrorMessageFromPayload(payload)
		projected := failure
		if h := f.handler; h != nil && h.BaseAPIHandler != nil {
			projected = h.RewriteExecutionErrorResponseForGin(c, failure)
			projected = h.ProjectChatGPTWebImageErrorResponse(c, projected, payload)
		}
		replay, overloaded, pool := websocketRecoveryDecision(f.tools.socket, projected, frames.outputStarted)
		if replay || overloaded {
			return f.forwardError(c, projected, frames.outputStarted, true)
		}
		if pool != nil {
			payload = reconcileWebsocketPoolPayload(payload, pool, time.Now())
		}
		if projected != failure {
			var errRewrite error
			payload, errRewrite = rewriteResponsesWebsocketTerminalErrorPayload(payload, projected)
			if errRewrite != nil {
				f.cancel(errRewrite)
				return failure, errRewrite
			}
		}
	}
	markAPIResponseTimestamp(c)
	if failure != nil {
		payload = normalizeWebsocketErrorFields(payload, false)
	} else {
		switch event {
		case "response.created", "response.in_progress", "codex.rate_limits", "codex.response.metadata", "response.metadata", "keepalive":
		default:
			frames.outputStarted = true
		}
	}
	write := writeResponsesWebsocketPayload
	var status string
	var successful bool
	if terminal {
		write = writeResponsesWebsocketTerminalPayload
		status = gjson.GetBytes(payload, "response.status").String()
		successful = responsesWebsocketCompletionEvent(event) && (status == "" || status == "completed")
		if successful {
			f.tools.beginDelivery()
		}
	}
	if event == wsEventTypeError {
		payload = f.writer.correlateControlError(payload)
	}
	if err := write(f.writer, f.timeline, payload, time.Now(), util.PromptCacheLogForGin(c)); err != nil {
		logResponsesWebsocketWriteFailure(c, f.sessionID, payload, err)
		f.cancel(err)
		return nil, err
	}
	if f.ping != nil {
		f.ping.Reset(f.interval)
	}
	if terminal && f.tools.socket != nil && !responsesWebsocketCompletionEvent(event) {
		id := gjson.Get(websocketTranscriptView(payload), "response.id").Str
		f.tools.socket.recordTerminal(id, false)
	}
	if failure != nil {
		f.cancel(failure.Error)
		return failure, nil
	}
	if terminal {
		frames.completed = true
		// Confirm only the response that reached the wire. A steering successor
		// may still fail before the internal stream ends.
		f.writer.delivery.ConfirmTerminal()
		f.writer.captureTerminal(event, status)
		frames.successful = successful
		if f.tools.socket != nil && responsesWebsocketCompletionEvent(event) {
			f.tools.socket.recordTerminal(f.tools.responseID, frames.successful)
		}
	}
	return nil, nil
}

func logResponsesWebsocketErrorFrame(c *gin.Context, sessionID string, payload []byte, err error, warn bool) {
	log.Infof(
		"responses websocket: downstream_out id=%s type=%d event=%s payload=%s",
		executorhelps.CodexWebsocketSessionLogID(sessionID),
		websocket.TextMessage,
		websocketPayloadEventType(payload),
		websocketPayloadPreview(payload, util.PromptCacheLogForGin(c)),
	)
	if warn && err != nil {
		logResponsesWebsocketWriteFailure(c, sessionID, payload, err)
	}
}

func logResponsesWebsocketWriteFailure(c *gin.Context, sessionID string, payload []byte, err error) {
	log.Warnf(
		"responses websocket: downstream_out write failed id=%s event=%s error=%v",
		executorhelps.CodexWebsocketSessionLogID(sessionID),
		websocketPayloadEventType(payload),
		executorhelps.CodexWebsocketLogError(err, util.PromptCacheLogForGin(c)),
	)
}

func responsesWebsocketTerminalEvent(eventType string) bool {
	switch eventType {
	case wsEventTypeCompleted, wsEventTypeDone, wsEventTypeFailed, wsEventTypeIncomplete, wsEventTypeError, "response.cancelled", "response.canceled":
		return true
	default:
		return false
	}
}

func responsesWebsocketCompletionEvent(eventType string) bool {
	return eventType == wsEventTypeCompleted || eventType == wsEventTypeDone
}

func responseCompletedOutputFromPayload(payload []byte) []byte {
	return responseCompletedOutputFromPayloadWithFallback(payload, nil, nil)
}

func collectResponsesWebsocketOutputItem(payload []byte, outputItemsByIndex map[int64][]byte, outputItemsFallback *[][]byte) {
	if gjson.GetBytes(payload, "type").String() != "response.output_item.done" {
		return
	}
	item := gjson.Get(websocketTranscriptView(payload), "item")
	if !item.Exists() || !item.IsObject() {
		return
	}
	outputIndex := gjson.GetBytes(payload, "output_index")
	if outputIndex.Exists() {
		outputItemsByIndex[outputIndex.Int()] = []byte(item.Raw)
		return
	}
	*outputItemsFallback = append(*outputItemsFallback, []byte(item.Raw))
}

func restoreResponsesWebsocketCompletionOutput(payload []byte, outputItemsByIndex map[int64][]byte, outputItemsFallback [][]byte) []byte {
	if len(outputItemsByIndex) == 0 && len(outputItemsFallback) == 0 {
		return payload
	}
	output := gjson.Get(websocketTranscriptView(payload), "response.output")
	if output.IsArray() && output.Get("0").Exists() {
		if repaired, changed := reconcileResponsesWebsocketCompletionToolCalls(output, outputItemsByIndex, outputItemsFallback); changed {
			if updated, errSet := sjson.SetRawBytes(payload, "response.output", repaired); errSet == nil {
				return updated
			}
		}
		return payload
	}
	restored, errSet := sjson.SetRawBytes(payload, "response.output", responseCompletedOutputFromPayloadWithFallback(payload, outputItemsByIndex, outputItemsFallback))
	if errSet != nil {
		return payload
	}
	return restored
}

func responseCompletedOutputFromPayloadWithFallback(payload []byte, outputItemsByIndex map[int64][]byte, outputItemsFallback [][]byte) []byte {
	output := gjson.Get(websocketTranscriptView(payload), "response.output")
	if output.IsArray() && output.Get("0").Exists() {
		return []byte(output.Raw)
	}
	if len(outputItemsByIndex) == 0 && len(outputItemsFallback) == 0 {
		return []byte("[]")
	}

	indexes := make([]int64, 0, len(outputItemsByIndex))
	for index := range outputItemsByIndex {
		indexes = append(indexes, index)
	}
	sort.Slice(indexes, func(i, j int) bool { return indexes[i] < indexes[j] })

	items := make([]json.RawMessage, 0, len(outputItemsByIndex)+len(outputItemsFallback))
	appendItem := func(raw []byte) {
		item := gjson.ParseBytes(raw)
		if isResponsesToolCallType(item.Get("type").String()) && !isCompleteResponsesWebsocketToolCall(item) {
			return
		}
		items = append(items, json.RawMessage(raw))
	}
	for _, index := range indexes {
		appendItem(outputItemsByIndex[index])
	}
	for _, item := range outputItemsFallback {
		appendItem(item)
	}
	marshaled, errMarshal := json.Marshal(items)
	if errMarshal != nil {
		return []byte("[]")
	}
	return marshaled
}

func websocketJSONPayloadsFromChunk(chunk []byte) [][]byte {
	var frames executorhelps.ResponsesStreamChunks
	var payloads [][]byte
	_ = frames.Feed(chunk, func(payload []byte) { payloads = append(payloads, bytes.Clone(payload)) })
	return payloads
}

func appendWebsocketEvent(builder *strings.Builder, eventType string, payload []byte) {
	if builder == nil {
		return
	}
	trimmedPayload := bytes.TrimSpace(payload)
	if len(trimmedPayload) == 0 {
		return
	}
	if builder.Len() > 0 {
		builder.WriteString("\n")
	}
	builder.WriteString("websocket.")
	builder.WriteString(eventType)
	builder.WriteString("\n")
	builder.Write(trimmedPayload)
	builder.WriteString("\n")
}

func websocketPayloadEventType(payload []byte) string {
	eventType := strings.TrimSpace(gjson.GetBytes(payload, "type").String())
	if eventType == "" {
		return "-"
	}
	return eventType
}

func websocketPayloadPreview(payload []byte, redactors ...*util.PromptCacheLogRedactor) string {
	trimmedPayload := bytes.TrimSpace(payload)
	if len(trimmedPayload) == 0 {
		return "<empty>"
	}
	text := string(trimmedPayload)
	if len(redactors) > 0 {
		text = redactors[0].Redact(text)
	}
	previewText := strings.ReplaceAll(text, "\n", "\\n")
	previewText = strings.ReplaceAll(previewText, "\r", "\\r")
	return previewText
}

func setWebsocketTimelineBody(c *gin.Context, body string) {
	setWebsocketBody(c, wsTimelineBodyKey, body)
}

func setWebsocketBody(c *gin.Context, key string, body string) {
	if c == nil {
		return
	}
	trimmedBody := strings.TrimSpace(body)
	if trimmedBody == "" {
		return
	}
	c.Set(key, []byte(trimmedBody))
}

func writeResponsesWebsocketPayload(conn responsesWebsocketOutput, wsTimelineLog *strings.Builder, payload []byte, timestamp time.Time, redactors ...*util.PromptCacheLogRedactor) error {
	appendWebsocketTimelineEvent(wsTimelineLog, "response", payload, timestamp, redactors...)
	return conn.WriteMessage(websocket.TextMessage, payload)
}

func writeResponsesWebsocketTerminalPayload(conn responsesWebsocketOutput, wsTimelineLog *strings.Builder, payload []byte, timestamp time.Time, redactors ...*util.PromptCacheLogRedactor) error {
	appendWebsocketTimelineEvent(wsTimelineLog, "response", payload, timestamp, redactors...)
	if writer, ok := conn.(*responsesWebsocketWriter); ok {
		return writer.writeMessage(websocket.TextMessage, payload, true)
	}
	return conn.WriteMessage(websocket.TextMessage, payload)
}

func appendWebsocketTimelineDisconnect(builder *strings.Builder, err error, timestamp time.Time, redactors ...*util.PromptCacheLogRedactor) {
	if err == nil {
		return
	}
	detail := err.Error()
	if len(redactors) > 0 {
		detail = executorhelps.CodexWebsocketLogError(err, redactors[0])
	}
	appendWebsocketTimelineEvent(builder, "disconnect", []byte(detail), timestamp, redactors...)
}

func appendWebsocketTimelineEvent(builder *strings.Builder, eventType string, payload []byte, timestamp time.Time, redactors ...*util.PromptCacheLogRedactor) {
	if builder == nil {
		return
	}
	trimmedPayload := bytes.TrimSpace(payload)
	if len(trimmedPayload) == 0 {
		return
	}
	if builder.Len() > 0 {
		builder.WriteString("\n")
	}
	builder.WriteString("Timestamp: ")
	builder.WriteString(timestamp.Format(time.RFC3339Nano))
	builder.WriteString("\n")
	builder.WriteString("Event: websocket.")
	builder.WriteString(eventType)
	builder.WriteString("\n")
	if len(redactors) > 0 && redactors[0] != nil {
		builder.WriteString(redactors[0].Redact(string(trimmedPayload)))
	} else {
		builder.Write(trimmedPayload)
	}
	builder.WriteString("\n")
}

func markAPIResponseTimestamp(c *gin.Context) {
	if c == nil {
		return
	}
	if _, exists := c.Get("API_RESPONSE_TIMESTAMP"); exists {
		return
	}
	c.Set("API_RESPONSE_TIMESTAMP", time.Now())
}
