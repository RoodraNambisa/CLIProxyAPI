package openai

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func normalizeResponsesWebsocketRequest(rawJSON []byte, lastRequest []byte, lastResponseOutput []byte) ([]byte, []byte, *interfaces.ErrorMessage) {
	return normalizeResponsesWebsocketRequestWithMode(rawJSON, lastRequest, lastResponseOutput, true)
}

func normalizeResponsesWebsocketRequestWithMode(rawJSON []byte, lastRequest []byte, lastResponseOutput []byte, allowIncrementalInputWithPreviousResponseID bool) ([]byte, []byte, *interfaces.ErrorMessage) {
	requestType := strings.TrimSpace(gjson.GetBytes(rawJSON, "type").String())
	switch requestType {
	case wsRequestTypeCreate:
		if len(lastRequest) == 0 {
			return normalizeResponseCreateRequest(rawJSON)
		}
		return normalizeResponseSubsequentRequest(rawJSON, lastRequest, lastResponseOutput, allowIncrementalInputWithPreviousResponseID)
	case wsRequestTypeAppend:
		return normalizeResponseSubsequentRequest(rawJSON, lastRequest, lastResponseOutput, allowIncrementalInputWithPreviousResponseID)
	default:
		return nil, lastRequest, &interfaces.ErrorMessage{
			StatusCode: http.StatusBadRequest,
			Error:      fmt.Errorf("unsupported websocket request type: %s", requestType),
		}
	}
}

func normalizeResponseCreateRequest(rawJSON []byte) ([]byte, []byte, *interfaces.ErrorMessage) {
	normalized, errDelete := sjson.DeleteBytes(rawJSON, "type")
	if errDelete != nil {
		normalized = bytes.Clone(rawJSON)
	}
	normalized, _ = sjson.SetBytes(normalized, "stream", true)
	if input := gjson.Get(websocketTranscriptView(normalized), "input"); !input.Exists() {
		normalized, _ = sjson.SetRawBytes(normalized, "input", []byte("[]"))
	} else if !input.IsArray() {
		return nil, nil, &interfaces.ErrorMessage{StatusCode: http.StatusBadRequest, Error: fmt.Errorf("websocket request requires array field: input")}
	}

	modelName := strings.TrimSpace(gjson.GetBytes(normalized, "model").String())
	if modelName == "" {
		return nil, nil, &interfaces.ErrorMessage{
			StatusCode: http.StatusBadRequest,
			Error:      fmt.Errorf("missing model in response.create request"),
		}
	}
	return normalized, bytes.Clone(normalized), nil
}

func normalizeResponseSubsequentRequest(rawJSON []byte, lastRequest []byte, lastResponseOutput []byte, allowIncrementalInputWithPreviousResponseID bool) ([]byte, []byte, *interfaces.ErrorMessage) {
	if len(lastRequest) == 0 {
		return nil, lastRequest, &interfaces.ErrorMessage{
			StatusCode: http.StatusBadRequest,
			Error:      fmt.Errorf("websocket request received before response.create"),
		}
	}

	nextInput := gjson.Get(websocketTranscriptView(rawJSON), "input")
	if !nextInput.Exists() || !nextInput.IsArray() {
		return nil, lastRequest, &interfaces.ErrorMessage{
			StatusCode: http.StatusBadRequest,
			Error:      fmt.Errorf("websocket request requires array field: input"),
		}
	}

	// A fresh create can replace history without explicit compaction markers.
	// A referenced turn still needs its full history when changing credentials.
	prev := strings.TrimSpace(gjson.GetBytes(rawJSON, "previous_response_id").String())
	freshCreate := prev == "" && strings.TrimSpace(gjson.GetBytes(rawJSON, "type").String()) == wsRequestTypeCreate
	if shouldReplaceWebsocketTranscript(rawJSON, nextInput) ||
		(freshCreate && websocketHasUnansweredToolCalls(lastResponseOutput, nextInput)) {
		normalized := normalizeResponseTranscriptReplacement(rawJSON, lastRequest)
		return normalized, bytes.Clone(normalized), nil
	}

	// A native continuation needs only the new input and its response ID.
	if allowIncrementalInputWithPreviousResponseID && prev != "" {
		normalized, errDelete := sjson.DeleteBytes(rawJSON, "type")
		if errDelete != nil {
			normalized = bytes.Clone(rawJSON)
		}
		if !gjson.GetBytes(normalized, "model").Exists() {
			modelName := strings.TrimSpace(gjson.GetBytes(lastRequest, "model").String())
			if modelName != "" {
				normalized, _ = sjson.SetBytes(normalized, "model", modelName)
			}
		}
		normalized = inheritResponseInstructions(normalized, lastRequest)
		normalized, _ = sjson.SetBytes(normalized, "stream", true)
		return normalized, bytes.Clone(normalized), nil
	}

	normalized, errMerge := mergeResponsesWebsocketInput(rawJSON, lastRequest, lastResponseOutput, nextInput)
	if errMerge != nil {
		return nil, lastRequest, &interfaces.ErrorMessage{
			StatusCode: http.StatusBadRequest,
			Error:      errMerge,
		}
	}
	return normalized, bytes.Clone(normalized), nil
}

func shouldReplaceWebsocketTranscript(rawJSON []byte, nextInput gjson.Result) bool {
	requestType := strings.TrimSpace(gjson.GetBytes(rawJSON, "type").String())
	if requestType != wsRequestTypeCreate && requestType != wsRequestTypeAppend {
		return false
	}
	previousResponseID := gjson.GetBytes(rawJSON, "previous_response_id")
	if strings.TrimSpace(previousResponseID.String()) != "" {
		return false
	}
	if !nextInput.Exists() || !nextInput.IsArray() {
		return false
	}
	if requestType == wsRequestTypeCreate && !previousResponseID.Exists() && inputHasCodexLocalCompactionSummary(nextInput) {
		return true
	}

	// An explicit append can include both sides of a tool exchange. Only an
	// explicit compaction item replaces the transcript in that case.
	replace := false
	nextInput.ForEach(func(_, item gjson.Result) bool {
		switch strings.TrimSpace(item.Get("type").String()) {
		case "compaction", "compaction_summary":
			replace = true
		case "function_call", "custom_tool_call", "video_metadata_call", "video_read_call":
			replace = requestType == wsRequestTypeCreate
		case "message":
			replace = requestType == wsRequestTypeCreate && strings.TrimSpace(item.Get("role").String()) == "assistant"
		}
		return !replace
	})
	return replace
}

func normalizeResponseTranscriptReplacement(rawJSON []byte, lastRequest []byte) []byte {
	normalized, errDelete := sjson.DeleteBytes(rawJSON, "type")
	if errDelete != nil {
		normalized = bytes.Clone(rawJSON)
	}
	normalized, _ = sjson.DeleteBytes(normalized, "previous_response_id")
	if !gjson.GetBytes(normalized, "model").Exists() {
		modelName := strings.TrimSpace(gjson.GetBytes(lastRequest, "model").String())
		if modelName != "" {
			normalized, _ = sjson.SetBytes(normalized, "model", modelName)
		}
	}
	normalized = inheritResponseInstructions(normalized, lastRequest)
	normalized, _ = sjson.SetBytes(normalized, "stream", true)
	return bytes.Clone(normalized)
}

func (s *responsesWebsocketConnection) prewarm(c *gin.Context, h *OpenAIResponsesAPIHandler, conversation *responsesWebsocketConversation, input responsesWebsocketTurnInput) error {
	ctx := context.WithValue(context.Background(), "gin", c)
	model := gjson.GetBytes(input.request, "model").String()
	if failure := h.ValidateModelProviderAccess(ctx, h.HandlerType(), model); failure != nil {
		return s.rejectTurn(c, h, failure, false)
	}
	if updated, errDelete := sjson.DeleteBytes(input.request, "generate"); errDelete == nil {
		input.request = updated
	}
	if updated, errDelete := sjson.DeleteBytes(input.history, "generate"); errDelete == nil {
		input.history = updated
	}
	conversation.resetReferences()
	conversation.awaitingFullInput = false
	conversation.lastRequest = input.history
	conversation.lastResponseOutput = []byte("[]")
	if err := writeResponsesWebsocketSyntheticPrewarm(c, s.writer, input.request, s.timeline, s.id, &conversation.lastResponseID); err != nil {
		s.writer.finishCapture("failed")
		return err
	}
	s.socket.recordTerminal(conversation.lastResponseID, false)
	s.writer.finishCapture("")
	conversation.model = gjson.GetBytes(input.request, "model").String()
	s.conversations.trimHistory(conversation, responsesWebsocketHistoryBytesLimit)
	return nil
}

func shouldHandleResponsesWebsocketPrewarmLocally(rawJSON []byte, allowIncrementalInputWithPreviousResponseID bool) bool {
	if allowIncrementalInputWithPreviousResponseID || gjson.GetBytes(rawJSON, "previous_response_id").Str != "" {
		return false
	}
	if strings.TrimSpace(gjson.GetBytes(rawJSON, "type").String()) != wsRequestTypeCreate {
		return false
	}
	generateResult := gjson.GetBytes(rawJSON, "generate")
	return generateResult.Exists() && !generateResult.Bool()
}

func writeResponsesWebsocketSyntheticPrewarm(
	c *gin.Context,
	conn responsesWebsocketOutput,
	requestJSON []byte,
	wsTimelineLog *strings.Builder,
	sessionID string,
	responseIDs ...*string,
) error {
	payloads, errPayloads := syntheticResponsesWebsocketPrewarmPayloads(requestJSON)
	if errPayloads != nil {
		return errPayloads
	}
	for i := 0; i < len(payloads); i++ {
		markAPIResponseTimestamp(c)
		if errWrite := writeResponsesWebsocketPayload(conn, wsTimelineLog, payloads[i], time.Now(), util.PromptCacheLogForGin(c)); errWrite != nil {
			logResponsesWebsocketWriteFailure(c, sessionID, payloads[i], errWrite)
			return errWrite
		}
	}
	if len(responseIDs) > 0 && responseIDs[0] != nil {
		*responseIDs[0] = strings.Clone(gjson.GetBytes(payloads[len(payloads)-1], "response.id").String())
	}
	return nil
}

func syntheticResponsesWebsocketPrewarmPayloads(requestJSON []byte) ([][]byte, error) {
	responseID := "resp_prewarm_" + uuid.NewString()
	createdAt := time.Now().Unix()
	modelName := strings.TrimSpace(gjson.GetBytes(requestJSON, "model").String())

	createdPayload := []byte(`{"type":"response.created","sequence_number":0,"response":{"id":"","object":"response","created_at":0,"status":"in_progress","background":false,"error":null,"output":[]}}`)
	var errSet error
	createdPayload, errSet = sjson.SetBytes(createdPayload, "response.id", responseID)
	if errSet != nil {
		return nil, errSet
	}
	createdPayload, errSet = sjson.SetBytes(createdPayload, "response.created_at", createdAt)
	if errSet != nil {
		return nil, errSet
	}
	if modelName != "" {
		createdPayload, errSet = sjson.SetBytes(createdPayload, "response.model", modelName)
		if errSet != nil {
			return nil, errSet
		}
	}

	completedPayload := []byte(`{"type":"response.completed","sequence_number":1,"response":{"id":"","object":"response","created_at":0,"status":"completed","background":false,"error":null,"output":[],"usage":{"input_tokens":0,"input_tokens_details":{"cached_tokens":0},"output_tokens":0,"output_tokens_details":{"reasoning_tokens":0},"total_tokens":0}}}`)
	completedPayload, errSet = sjson.SetBytes(completedPayload, "response.id", responseID)
	if errSet != nil {
		return nil, errSet
	}
	completedPayload, errSet = sjson.SetBytes(completedPayload, "response.created_at", createdAt)
	if errSet != nil {
		return nil, errSet
	}
	if modelName != "" {
		completedPayload, errSet = sjson.SetBytes(completedPayload, "response.model", modelName)
		if errSet != nil {
			return nil, errSet
		}
	}

	return [][]byte{createdPayload, completedPayload}, nil
}
