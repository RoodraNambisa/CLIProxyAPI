// Package openai provides HTTP handlers for OpenAIResponses API endpoints.
// This package implements the OpenAIResponses-compatible API interface, including model listing
// and chat completion functionality. It supports both streaming and non-streaming responses,
// and manages a pool of clients to interact with backend services.
// The handlers translate OpenAIResponses API requests to the appropriate backend format and
// convert responses back to OpenAIResponses-compatible format.
package openai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexvideo"
	. "github.com/router-for-me/CLIProxyAPI/v6/internal/constant"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const responsesSSEMaxPendingBytes = 50 << 20

var errInvalidResponsesSSEData = errors.New("invalid upstream Responses SSE data JSON")

type responsesSSEFrameLimitError struct {
	limit int
}

func (err *responsesSSEFrameLimitError) Error() string {
	return fmt.Sprintf("upstream Responses SSE frame exceeds %d bytes", err.limit)
}

func (*responsesSSEFrameLimitError) StatusCode() int {
	return http.StatusBadGateway
}

func writeResponsesSSEChunk(w io.Writer, chunk []byte) {
	if w == nil || len(chunk) == 0 {
		return
	}
	if _, err := w.Write(chunk); err != nil {
		return
	}
	if bytes.HasSuffix(chunk, []byte("\n\n")) ||
		bytes.HasSuffix(chunk, []byte("\r\n\r\n")) ||
		bytes.HasSuffix(chunk, []byte("\r\r")) {
		return
	}
	suffix := []byte("\n\n")
	if bytes.HasSuffix(chunk, []byte("\r\n")) {
		suffix = []byte("\r\n")
	} else if bytes.HasSuffix(chunk, []byte("\n")) {
		suffix = []byte("\n")
	} else if bytes.HasSuffix(chunk, []byte("\r")) {
		suffix = []byte("\r")
	}
	if _, err := w.Write(suffix); err != nil {
		return
	}
}

type responsesSSEFramer struct {
	sequence             responseSequence
	inspectTrusted       bool
	delivery             *usage.StreamDelivery
	capture              *requestcapture.Record
	pending              []byte
	outputItems          map[int][]byte
	outputOrder          []int
	unindexedOutputItems [][]byte
	passthrough          bool
	passthroughState     *coreexecutor.ImageGenerationStreamPassthroughState
	maxPendingBytes      int
	err                  error
	rewriteTerminalError func([]byte) ([]byte, *interfaces.ErrorMessage, bool)
	terminalRewritten    bool
	terminalBeforeData   bool
	terminalError        *interfaces.ErrorMessage
	terminalSeen         bool
	codexClient          bool
	sawNonTerminalData   bool
}

func (f *responsesSSEFramer) WriteChunk(w io.Writer, chunk []byte) {
	if len(chunk) == 0 || f.err != nil || (!f.passthrough && f.terminalSeen) {
		return
	}
	if f.passthrough && !f.inspectTrusted && f.rewriteTerminalError == nil {
		if len(f.pending) > 0 {
			_, _ = w.Write(f.pending)
			f.pending = f.pending[:0]
		}
		_, _ = w.Write(chunk)
		return
	}
	needsLineBreak := responsesSSENeedsLineBreak(f.pending, chunk)
	limit := f.maxPendingBytes
	if limit <= 0 {
		limit = responsesSSEMaxPendingBytes
	}
	// A complete frame is consumed synchronously. Never retain a copy
	// of a large delta in the pending buffer for the rest of the turn.
	if len(f.pending) == 0 && len(chunk) <= limit && handlers.SSEFrameLen(chunk) == len(chunk) {
		if len(bytes.TrimSpace(chunk)) > 0 {
			f.writeFrame(w, chunk)
		}
		return
	}
	appendFrameBytes := func(data []byte) bool {
		return appendBoundedSSEFrames(&f.pending, data, limit, func(frame []byte) bool {
			if f.err == nil {
				f.writeFrame(w, frame)
			}
			return f.err == nil && (f.passthrough || !f.terminalSeen)
		})
	}
	if needsLineBreak && !appendFrameBytes([]byte{'\n'}) {
		f.pending = nil
		f.err = &responsesSSEFrameLimitError{limit: limit}
		return
	}
	if !appendFrameBytes(chunk) {
		f.pending = nil
		f.err = &responsesSSEFrameLimitError{limit: limit}
		return
	}
	if f.err != nil || (!f.passthrough && f.terminalSeen) {
		f.pending = nil
		return
	}
	if len(bytes.TrimSpace(f.pending)) == 0 {
		f.pending = f.pending[:0]
		return
	}
	if len(f.pending) == 0 || !responsesSSECanEmitWithoutDelimiter(f.pending) {
		return
	}
	f.writeFrame(w, f.pending)
	f.pending = f.pending[:0]
}

func appendBoundedSSEFrames(pending *[]byte, chunk []byte, limit int, consume func([]byte) bool) bool {
	if pending == nil || limit <= 0 {
		return false
	}
	consumeComplete := func() bool {
		buffer := *pending
		consumed := 0
		for consumed < len(buffer) {
			frameLen := handlers.SSEFrameLen(buffer[consumed:])
			if frameLen == 0 {
				break
			}
			frame := buffer[consumed : consumed+frameLen]
			if consume != nil && len(bytes.TrimSpace(frame)) > 0 {
				if !consume(frame) {
					*pending = nil
					return false
				}
			}
			consumed += frameLen
		}
		if consumed > 0 {
			copy(buffer, buffer[consumed:])
			*pending = buffer[:len(buffer)-consumed]
		}
		return true
	}
	if !consumeComplete() {
		return true
	}
	for len(chunk) > 0 {
		room := limit - len(*pending)
		if room <= 0 {
			return false
		}
		take := len(chunk)
		if take > room {
			take = room
		}
		*pending = append(*pending, chunk[:take]...)
		chunk = chunk[take:]
		if !consumeComplete() {
			return true
		}
	}
	return true
}

func (f *responsesSSEFramer) Err() error {
	if f == nil {
		return nil
	}
	return f.err
}

func (f *responsesSSEFramer) Flush(w io.Writer) {
	if f.err != nil || (!f.passthrough && f.terminalSeen) {
		return
	}
	if f.passthrough && !f.inspectTrusted && f.rewriteTerminalError == nil {
		if len(f.pending) > 0 {
			_, _ = w.Write(f.pending)
			f.pending = f.pending[:0]
		}
		return
	}
	if len(f.pending) == 0 {
		return
	}
	if len(bytes.TrimSpace(f.pending)) == 0 {
		f.pending = f.pending[:0]
		return
	}
	if !responsesSSECanEmitAtEOF(f.pending) {
		pending := f.pending
		f.pending = nil
		if f.passthrough {
			_, _ = w.Write(pending)
		} else if payload, found := responsesSSEDataPayload(pending); found && len(bytes.TrimSpace(payload)) > 0 {
			f.err = errInvalidResponsesSSEData
		}
		return
	}
	f.writeFrame(w, f.pending)
	f.pending = f.pending[:0]
}

func writeResponsesStreamError(w io.Writer, errMsg *interfaces.ErrorMessage) {
	writeResponsesStreamErrorForClient(nil, w, errMsg, false)
}

func writeResponsesStreamErrorForClient(base *handlers.BaseAPIHandler, w io.Writer, errMsg *interfaces.ErrorMessage, codexClient bool) {
	if w == nil || errMsg == nil {
		return
	}
	if body, rewritten := handlers.RewrittenErrorResponseBody(errMsg); rewritten {
		_, _ = fmt.Fprintf(w, "\n\nevent: error\ndata: %s\n\n", string(body))
		return
	}
	status, errText, _ := base.ClientErrorDetails(errMsg)
	if handlers.IsErrorResponseRewritten(errMsg) {
		status = handlers.OriginalErrorStatusCode(errMsg)
		errText = handlers.OriginalErrorText(errMsg)
	}
	buildChunk := handlers.BuildOpenAIResponsesStreamErrorChunk
	event := "error"
	if codexClient {
		buildChunk = handlers.BuildOpenAIResponsesStreamFailedChunk
		event = "response.failed"
	}
	chunk := buildChunk(status, errText, 0)
	_, _ = fmt.Fprintf(w, "\n\nevent: %s\ndata: %s\n\n", event, string(chunk))
}

func (h *OpenAIResponsesAPIHandler) writePublicResponsesStreamError(c *gin.Context, w io.Writer, errMsg *interfaces.ErrorMessage) {
	var base *handlers.BaseAPIHandler
	if h != nil {
		base = h.BaseAPIHandler
	}
	if base != nil {
		errMsg = base.ProjectChatGPTWebImageErrorResponse(c, errMsg)
	}
	writeResponsesStreamErrorForClient(base, w, errMsg, isCodexResponsesClientRequest(c))
}

func (f *responsesSSEFramer) passthroughEnabled() bool {
	return f != nil && (f.passthrough || (f.passthroughState != nil && f.passthroughState.Enabled()))
}

func (f *responsesSSEFramer) imagePassthroughEnabled() bool {
	return f != nil && f.passthroughState != nil && f.passthroughState.Enabled()
}

func (f *responsesSSEFramer) writeFrame(w io.Writer, frame []byte) {
	payload, found := responsesSSEDataPayload(frame)
	frame, payload, visible := f.projectFrame(frame, payload)
	if !visible {
		return
	}
	output := frame
	if !f.passthrough {
		if found && len(bytes.TrimSpace(payload)) > 0 && !bytes.Equal(bytes.TrimSpace(payload), []byte("[DONE]")) && !json.Valid(payload) {
			f.err = errInvalidResponsesSSEData
			return
		}
		if !f.imagePassthroughEnabled() {
			output = f.repairFrame(frame, payload)
		}
		f.observeTerminal(frame, payload)
		if f.terminalError != nil && responsesSSEErrorNeedsNormalization(frame) {
			buildChunk, eventType := handlers.BuildOpenAIResponsesStreamErrorChunk, "error"
			if f.codexClient {
				buildChunk, eventType = handlers.BuildOpenAIResponsesStreamFailedChunk, "response.failed"
			}
			payload := buildChunk(f.terminalError.StatusCode, f.terminalError.Error.Error(), 0)
			payload, _ = sjson.SetBytes(payload, "status", f.terminalError.StatusCode)
			output = []byte(fmt.Sprintf("event: %s\ndata: %s\n\n", eventType, payload))
		}
	}
	if f.rewriteTerminalError != nil {
		if rewritten, errMsg, ok := f.rewriteTerminalError(output); ok {
			output = rewritten
			f.terminalRewritten = true
			f.terminalBeforeData = !f.sawNonTerminalData
			f.terminalError = errMsg
		}
	}
	if f.passthrough && !f.sawNonTerminalData {
		if payload, ok := responsesSSEDataPayload(output); ok && json.Valid(payload) {
			eventType := gjson.GetBytes(payload, "type").String()
			if eventType != "" && eventType != wsEventTypeError && eventType != wsEventTypeFailed {
				f.sawNonTerminalData = true
			}
		}
	}
	writeResponsesSSEChunk(w, output)
}

func (f *responsesSSEFramer) repairFrame(frame, payload []byte) []byte {
	if len(payload) == 0 || bytes.Equal(payload, []byte("[DONE]")) {
		return frame
	}

	eventType := gjson.GetBytes(payload, "type").String()
	repairedFrame := frame
	switch eventType {
	case "response.output_item.done":
		f.recordOutputItem(payload)
	case "response.completed":
		repaired := f.repairCompletedPayload(payload)
		if !bytes.Equal(repaired, payload) {
			repairedFrame = responsesSSEFrameWithData(frame, repaired)
		}
	}
	if eventType != "" && !strings.ContainsAny(eventType, "\r\n\x00") && !responsesSSEHasField(repairedFrame, []byte("event:")) {
		return responsesSSEFrameWithEvent(repairedFrame, eventType)
	}
	return repairedFrame
}

func responsesSSEDataPayload(frame []byte) ([]byte, bool) {
	return handlers.SSEDataPayload(frame)
}

func responsesSSEFrameWithData(frame, payload []byte) []byte {
	var out bytes.Buffer
	for _, line := range handlers.SplitSSELines(frame) {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 || bytes.HasPrefix(trimmed, []byte("data:")) {
			continue
		}
		out.Write(line)
		out.WriteByte('\n')
	}
	for _, line := range bytes.Split(payload, []byte("\n")) {
		out.WriteString("data: ")
		out.Write(line)
		out.WriteByte('\n')
	}
	out.WriteByte('\n')
	return out.Bytes()
}

func responsesSSEFrameWithEvent(frame []byte, eventType string) []byte {
	var out bytes.Buffer
	out.Grow(len(frame) + len(eventType) + len("event: \n"))
	out.WriteString("event: ")
	out.WriteString(eventType)
	out.WriteByte('\n')
	out.Write(frame)
	return out.Bytes()
}

func (h *OpenAIResponsesAPIHandler) rewriteResponsesSSETerminalErrorFrame(frame []byte) ([]byte, *interfaces.ErrorMessage, bool) {
	return h.rewriteResponsesSSETerminalErrorFrameForContext(nil, frame)
}

func (h *OpenAIResponsesAPIHandler) rewriteResponsesSSETerminalErrorFrameForContext(c *gin.Context, frame []byte) ([]byte, *interfaces.ErrorMessage, bool) {
	if h == nil || h.BaseAPIHandler == nil {
		return frame, nil, false
	}
	payload, ok := responsesSSEDataPayload(frame)
	if !ok || !json.Valid(payload) {
		return frame, nil, false
	}
	eventType := gjson.GetBytes(payload, "type").String()
	if eventType != wsEventTypeError && eventType != wsEventTypeFailed {
		return frame, nil, false
	}
	projectionInput := responsesWebsocketErrorMessageFromPayload(payload)
	projected := h.RewriteExecutionErrorResponseForGin(c, projectionInput)
	projected = h.ProjectChatGPTWebImageErrorResponse(c, projected, payload)
	if projected == projectionInput {
		return frame, nil, false
	}
	rewritten, errRewrite := rewriteResponsesWebsocketTerminalErrorPayload(payload, projected)
	if errRewrite != nil {
		return frame, nil, false
	}
	rewrittenFrame := responsesSSEFrameWithData(frame, rewritten)
	if !responsesSSEHasField(rewrittenFrame, []byte("event:")) {
		rewrittenFrame = responsesSSEFrameWithEvent(rewrittenFrame, eventType)
	}
	return rewrittenFrame, projected, true
}

func (f *responsesSSEFramer) recordOutputItem(payload []byte) {
	item := gjson.GetBytes(payload, "item")
	if !item.Exists() || !item.IsObject() || item.Get("type").String() == "" {
		return
	}

	if outputIndex := gjson.GetBytes(payload, "output_index"); outputIndex.Exists() {
		index := int(outputIndex.Int())
		if f.outputItems == nil {
			f.outputItems = make(map[int][]byte)
		}
		if _, exists := f.outputItems[index]; !exists {
			f.outputOrder = append(f.outputOrder, index)
		}
		f.outputItems[index] = append([]byte(nil), item.Raw...)
		return
	}

	f.unindexedOutputItems = append(f.unindexedOutputItems, append([]byte(nil), item.Raw...))
}

func (f *responsesSSEFramer) repairCompletedPayload(payload []byte) []byte {
	if len(f.outputOrder) == 0 && len(f.unindexedOutputItems) == 0 {
		return payload
	}
	output := gjson.GetBytes(payload, "response.output")
	if output.Exists() && (!output.IsArray() || len(output.Array()) > 0) {
		return payload
	}

	var outputJSON bytes.Buffer
	outputJSON.WriteByte('[')
	indexes := append([]int(nil), f.outputOrder...)
	sort.Ints(indexes)
	written := 0
	for _, index := range indexes {
		item, ok := f.outputItems[index]
		if !ok {
			continue
		}
		if written > 0 {
			outputJSON.WriteByte(',')
		}
		outputJSON.Write(item)
		written++
	}
	for _, item := range f.unindexedOutputItems {
		if written > 0 {
			outputJSON.WriteByte(',')
		}
		outputJSON.Write(item)
		written++
	}
	outputJSON.WriteByte(']')

	repaired, err := sjson.SetRawBytes(payload, "response.output", outputJSON.Bytes())
	if err != nil {
		return payload
	}
	return repaired
}

func responsesSSENeedsMoreData(chunk []byte) bool {
	trimmed := bytes.TrimSpace(chunk)
	if len(trimmed) == 0 {
		return false
	}
	return responsesSSEHasField(trimmed, []byte("event:")) && !responsesSSEHasField(trimmed, []byte("data:"))
}

func responsesSSEHasField(chunk []byte, prefix []byte) bool {
	for _, line := range handlers.SplitSSELines(chunk) {
		line = bytes.TrimSpace(line)
		if bytes.HasPrefix(line, prefix) {
			return true
		}
	}
	return false
}

func responsesSSECanEmitWithoutDelimiter(chunk []byte) bool {
	if len(chunk) > 0 && chunk[len(chunk)-1] == '\r' {
		return false
	}
	// A bare data field can still be followed by JSON in the next read.
	payload, found := responsesSSEDataPayload(chunk)
	return found && len(payload) > 0 && (bytes.Equal(payload, []byte("[DONE]")) || json.Valid(payload))
}

func responsesSSECanEmitAtEOF(chunk []byte) bool {
	trimmed := bytes.TrimSpace(chunk)
	if len(trimmed) == 0 || responsesSSENeedsMoreData(trimmed) || !responsesSSEHasField(trimmed, []byte("data:")) {
		return false
	}
	payload, found := responsesSSEDataPayload(trimmed)
	payload = bytes.TrimSpace(payload)
	return found && (len(payload) == 0 || bytes.Equal(payload, []byte("[DONE]")) || json.Valid(payload))
}

func responsesSSENeedsLineBreak(pending, chunk []byte) bool {
	return handlers.SSEDataNeedsLineBreak(pending, chunk)
}

// OpenAIResponsesAPIHandler contains the handlers for OpenAIResponses API endpoints.
// It holds a pool of clients to interact with the backend service.
type OpenAIResponsesAPIHandler struct {
	toolPairs       websocketToolPairRegistry
	videos          *codexvideo.Store
	CaptureStore    *requestcapture.Store
	WebsocketAccess *access.Manager
	*handlers.BaseAPIHandler
}

// NewOpenAIResponsesAPIHandler creates a new OpenAIResponses API handlers instance.
// It takes an BaseAPIHandler instance as input and returns an OpenAIResponsesAPIHandler.
//
// Parameters:
//   - apiHandlers: The base API handlers instance
//
// Returns:
//   - *OpenAIResponsesAPIHandler: A new OpenAIResponses API handlers instance
func NewOpenAIResponsesAPIHandler(apiHandlers *handlers.BaseAPIHandler) *OpenAIResponsesAPIHandler {
	return &OpenAIResponsesAPIHandler{
		BaseAPIHandler: apiHandlers,
		videos:         codexvideo.NewStore(),
	}
}

// HandlerType returns the identifier for this handler implementation.
func (h *OpenAIResponsesAPIHandler) HandlerType() string {
	return OpenaiResponse
}

// Models returns the OpenAIResponses-compatible model metadata supported by this handler.
func (h *OpenAIResponsesAPIHandler) Models() []map[string]any {
	return h.ModelDirectory().GetAvailableModels("openai")
}

// OpenAIResponsesModels handles the /v1/models endpoint.
// It returns a list of available AI models with their capabilities
// and specifications in OpenAIResponses-compatible format.
func (h *OpenAIResponsesAPIHandler) OpenAIResponsesModels(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"object": "list",
		"data":   h.ModelsForProviderAccess(c, "openai"),
	})
}

// Responses handles the /v1/responses endpoint.
// It determines whether the request is for a streaming or non-streaming response
// and calls the appropriate handler based on the model provider.
//
// Parameters:
//   - c: The Gin context containing the HTTP request and response
func (h *OpenAIResponsesAPIHandler) Responses(c *gin.Context) {
	h = &OpenAIResponsesAPIHandler{BaseAPIHandler: handlers.NewBaseAPIHandlers(h.ConfigSnapshot(), h.AuthManager), videos: h.videos}
	rawJSON, err := readOpenAIJSONRequestBody(c)
	// If data retrieval fails, return a 400 Bad Request error.
	if err != nil {
		writeResponsesRequestReadError(c, err)
		return
	}
	if h.handleStagedVideo(c, rawJSON) {
		return
	}
	h.BeginChatGPTWebImageErrorSanitization(c, cliproxyauth.PayloadHasImageGenerationTool(rawJSON) && !coreexecutor.IsResponsesCompaction(rawJSON, ""))
	rawJSON = h.prepareOrphanDelegation(c, rawJSON)
	rawJSON = h.prepareCodexMultiAgentV2(c, rawJSON)

	// Check if the client requested a streaming response.
	streamResult := gjson.GetBytes(rawJSON, "stream")
	if streamResult.Type == gjson.True {
		h.handleStreamingResponse(c, rawJSON)
	} else {
		h.handleNonStreamingResponse(c, rawJSON)
	}

}

func (h *OpenAIResponsesAPIHandler) Compact(c *gin.Context) {
	h = &OpenAIResponsesAPIHandler{BaseAPIHandler: handlers.NewBaseAPIHandlers(h.ConfigSnapshot(), h.AuthManager), videos: h.videos}
	rawJSON, err := readOpenAIJSONRequestBody(c)
	if err != nil {
		writeResponsesRequestReadError(c, err)
		return
	}
	h.BeginChatGPTWebImageErrorSanitization(c, false)
	rawJSON = h.prepareOrphanDelegation(c, rawJSON)
	rawJSON = h.prepareCodexMultiAgentV2(c, rawJSON)

	streamResult := gjson.GetBytes(rawJSON, "stream")
	if streamResult.Type == gjson.True {
		c.JSON(http.StatusBadRequest, handlers.ErrorResponse{
			Error: handlers.ErrorDetail{
				Message: "Streaming not supported for compact responses",
				Type:    "invalid_request_error",
			},
		})
		return
	}
	if streamResult.Exists() {
		if updated, err := sjson.DeleteBytes(rawJSON, "stream"); err == nil {
			rawJSON = updated
		}
	}

	c.Header("Content-Type", "application/json")
	modelName := gjson.GetBytes(rawJSON, "model").String()
	cliCtx, cliCancel := h.GetContextWithCancel(h, c, context.Background())
	stopKeepAlive := h.StartNonStreamingKeepAlive(c, cliCtx)
	resp, upstreamHeaders, errMsg := h.ExecuteWithAuthManager(cliCtx, h.HandlerType(), modelName, rawJSON, "responses/compact")
	stopKeepAlive()
	if errMsg != nil {
		h.WriteErrorResponse(c, errMsg)
		cliCancel(errMsg.Error)
		return
	}
	if observed := requestcapture.From(cliCtx); observed != nil {
		switch gjson.GetBytes(resp, "status").Str {
		case "incomplete":
			observed.Terminal("incomplete")
		case "failed":
			observed.Terminal("failed")
		}
	}
	handlers.WriteUpstreamHeaders(c.Writer.Header(), upstreamHeaders)
	_, _ = c.Writer.Write(resp)
	cliCancel()
}

func writeResponsesRequestReadError(c *gin.Context, err error) {
	status := http.StatusBadRequest
	if openAIJSONRequestTooLarge(err) {
		status = http.StatusRequestEntityTooLarge
	}
	c.JSON(status, handlers.ErrorResponse{
		Error: handlers.ErrorDetail{
			Message: fmt.Sprintf("Invalid request: %v", err),
			Type:    "invalid_request_error",
		},
	})
}

// handleNonStreamingResponse handles non-streaming chat completion responses
// for Gemini models. It selects a client from the pool, sends the request, and
// aggregates the response before sending it back to the client in OpenAIResponses format.
//
// Parameters:
//   - c: The Gin context containing the HTTP request and response
//   - rawJSON: The raw JSON bytes of the OpenAIResponses-compatible request
func (h *OpenAIResponsesAPIHandler) handleNonStreamingResponse(c *gin.Context, rawJSON []byte) {
	c.Header("Content-Type", "application/json")

	modelName := gjson.GetBytes(rawJSON, "model").String()
	cliCtx, cliCancel := h.GetImageContextWithCancel(h, c, context.Background(), rawJSON)
	stopKeepAlive := h.StartNonStreamingKeepAlive(c, cliCtx, modelName)

	resp, upstreamHeaders, errMsg := h.ExecuteWithAuthManager(cliCtx, h.HandlerType(), modelName, rawJSON, "")
	stopKeepAlive()
	if errMsg != nil {
		h.WriteErrorResponse(c, errMsg)
		cliCancel(errMsg.Error)
		return
	}
	if observed := requestcapture.From(cliCtx); observed != nil {
		switch gjson.GetBytes(resp, "status").Str {
		case "incomplete":
			observed.Terminal("incomplete")
		case "failed":
			observed.Terminal("failed")
		}
	}
	handlers.WriteUpstreamHeaders(c.Writer.Header(), upstreamHeaders)
	_, _ = c.Writer.Write(resp)
	cliCancel()
}

// handleStreamingResponse handles OpenAI Responses SSE.
// It establishes a streaming connection with the backend service and forwards
// the response chunks to the client in real-time using Server-Sent Events.
//
// Parameters:
//   - c: The Gin context containing the HTTP request and response
//   - rawJSON: The raw JSON bytes of the OpenAIResponses-compatible request
func (h *OpenAIResponsesAPIHandler) handleStreamingResponse(c *gin.Context, rawJSON []byte) {
	// Get the http.Flusher interface to manually flush the response.
	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		c.JSON(http.StatusInternalServerError, handlers.ErrorResponse{
			Error: handlers.ErrorDetail{
				Message: "Streaming not supported",
				Type:    "server_error",
			},
		})
		return
	}

	modelName := gjson.GetBytes(rawJSON, "model").String()
	parent, delivery := usage.WithStreamDelivery(context.Background())
	defer delivery.Finish(http.StatusBadGateway)
	cliCtx, cliCancel := h.GetImageContextWithCancel(h, c, parent, rawJSON)
	requestedImageStreamPassthrough := cliproxyauth.PayloadHasImageGenerationTool(rawJSON) && !coreexecutor.IsResponsesCompaction(rawJSON, "")
	var imageStreamPassthroughState *coreexecutor.ImageGenerationStreamPassthroughState
	if requestedImageStreamPassthrough {
		imageStreamPassthroughState = &coreexecutor.ImageGenerationStreamPassthroughState{}
		cliCtx = handlers.WithImageGenerationStreamPassthrough(cliCtx, true)
		cliCtx = handlers.WithImageGenerationStreamPassthroughState(cliCtx, imageStreamPassthroughState)
	}
	trustUpstreamSSE := handlers.StreamingTrustUpstreamSSE(h.Cfg)
	dataChan, upstreamHeaders, errChan := h.ExecuteStreamWithAuthManager(cliCtx, h.HandlerType(), modelName, rawJSON, "")

	setSSEHeaders := func() {
		c.Header("Content-Type", "text/event-stream")
		c.Header("Cache-Control", "no-cache")
		c.Header("Connection", "keep-alive")
		c.Header("Access-Control-Allow-Origin", "*")
	}
	framer := &responsesSSEFramer{delivery: delivery, capture: requestcapture.From(cliCtx), passthrough: trustUpstreamSSE, inspectTrusted: trustUpstreamSSE, codexClient: isCodexResponsesClientRequest(c)}
	if (h.Cfg != nil && len(h.Cfg.ErrorResponseRewrites) > 0) || handlers.ChatGPTWebImageErrorSanitizationEnabled(c) {
		framer.rewriteTerminalError = func(frame []byte) ([]byte, *interfaces.ErrorMessage, bool) {
			return h.rewriteResponsesSSETerminalErrorFrameForContext(c, frame)
		}
	}
	if requestedImageStreamPassthrough {
		framer.passthroughState = imageStreamPassthroughState
	}
	client := &responsesStreamWriter{out: c.Writer, flusher: flusher, framer: framer}
	var firstFrame bytes.Buffer

	// Peek at the first chunk
	for {
		select {
		case <-c.Request.Context().Done():
			cliCancel(client.finish(c.Request.Context().Err()))
			return
		case errMsg, ok := <-errChan:
			if !ok {
				// Err channel closed cleanly; wait for data channel.
				errChan = nil
				continue
			}
			// Upstream failed immediately. Return proper error status and JSON.
			h.WriteErrorResponse(c, errMsg)
			if errMsg != nil {
				cliCancel(errMsg.Error)
			} else {
				cliCancel(nil)
			}
			return
		case chunk, ok := <-dataChan:
			if !ok {
				select {
				case errMsg, okErr := <-errChan:
					if okErr && errMsg != nil {
						h.WriteErrorResponse(c, errMsg)
						cliCancel(errMsg.Error)
						return
					}
				default:
				}
				framer.Flush(&firstFrame)
				if errClose := framer.CloseError(); errClose != nil {
					if !handlers.IsErrorResponseRewritten(errClose) {
						errClose = h.RewriteExecutionErrorResponseForContext(cliCtx, errClose)
					}
					h.WriteErrorResponse(c, errClose)
					cliCancel(errClose.Error)
					return
				}
				// A valid terminal or trusted stream can finish without further data.
				setSSEHeaders()
				handlers.WriteUpstreamHeaders(c.Writer.Header(), upstreamHeaders)
				_, _ = client.Write(firstFrame.Bytes())
				client.endStream()
				client.Flush()
				cliCancel(client.finish(nil))
				return
			}

			framer.WriteChunk(&firstFrame, chunk)
			if errFrame := framer.Err(); errFrame != nil {
				errMsg := h.RewriteExecutionErrorResponseForContext(cliCtx, &interfaces.ErrorMessage{
					StatusCode: http.StatusBadGateway,
					Error:      errFrame,
				})
				h.WriteErrorResponse(c, errMsg)
				cliCancel(errFrame)
				return
			}
			if framer.terminalBeforeData && framer.terminalError != nil {
				h.WriteErrorResponse(c, framer.terminalError)
				cliCancel(framer.terminalError.Error)
				return
			}
			if firstFrame.Len() == 0 {
				continue
			}

			setSSEHeaders()
			handlers.WriteUpstreamHeaders(c.Writer.Header(), upstreamHeaders)
			_, _ = client.Write(firstFrame.Bytes())
			client.Flush()
			if client.err != nil {
				cliCancel(client.finish(client.err))
				return
			}
			h.forwardResponsesStream(c, client, func(err error) { cliCancel(err) }, dataChan, errChan, framer)
			return
		}
	}
}

func (h *OpenAIResponsesAPIHandler) forwardResponsesStream(c *gin.Context, flusher http.Flusher, cancel func(error), data <-chan []byte, errs <-chan *interfaces.ErrorMessage, framer *responsesSSEFramer, imageStreamPassthrough ...bool) {
	if framer == nil {
		framer = &responsesSSEFramer{}
	}
	client, ok := flusher.(*responsesStreamWriter)
	if !ok {
		client = &responsesStreamWriter{out: c.Writer, flusher: flusher, framer: framer}
	}
	resolveFlushPolicy := func() (*time.Duration, int) {
		if framer.imagePassthroughEnabled() {
			return imageStreamFlushInterval(h.Cfg), imageStreamFlushMinBytes(h.Cfg)
		}
		return responseStreamFlushInterval(h.Cfg), responseStreamFlushMinBytes(h.Cfg)
	}
	flushInterval, flushMinBytes := resolveFlushPolicy()
	commentDetector := &handlers.SSECommentDetector{}
	h.ForwardStream(c, client, func(err error) { cancel(client.finish(err)) }, data, errs, handlers.StreamForwardOptions{
		FlushInterval:      flushInterval,
		FlushMinBytes:      flushMinBytes,
		ResolveFlushPolicy: resolveFlushPolicy,
		WriteKeepAlive: func() {
			_, _ = client.Write([]byte(": keep-alive\n\n"))
		},
		WriteChunk: func(chunk []byte) {
			framer.WriteChunk(client, chunk)
		},
		ChunkError: func() error {
			if client.err != nil {
				return client.err
			}
			return framer.Err()
		},
		FlushChunk: func(chunk []byte) bool {
			return commentDetector.Feed(chunk)
		},
		WriteTerminalError: func(errMsg *interfaces.ErrorMessage) {
			if client.err != nil {
				return
			}
			if status := handlers.OriginalErrorStatusCode(errMsg); status > 0 {
				framer.delivery.Finish(status)
			}
			framer.Flush(client)
			if framer.terminalError != nil || (!framer.passthrough && framer.terminalSeen) {
				return
			}
			h.writePublicResponsesStreamError(c, client, errMsg)
		},
		CloseError: func() *interfaces.ErrorMessage {
			framer.Flush(client)
			if errClose := framer.CloseError(); errClose != nil {
				if errClose == framer.terminalError {
					return errClose
				}
				return h.RewriteExecutionErrorResponseForGin(c, errClose)
			}
			return nil
		},
		WriteDone: func() {
			framer.Flush(client)
			client.endStream()
		},
	})
}
