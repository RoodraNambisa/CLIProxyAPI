package openai

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

type responsesWebsocketPayloadError struct {
	status  int
	payload string
	message string
}

func (e *responsesWebsocketPayloadError) Error() string   { return e.payload }
func (e *responsesWebsocketPayloadError) StatusCode() int { return e.status }

// ErrorResponseMatchText preserves the existing message-only rewrite contract.
func (e *responsesWebsocketPayloadError) ErrorResponseMatchText() string { return e.message }

func responsesWebsocketErrorMessageFromPayload(payload []byte) *interfaces.ErrorMessage {
	eventType := gjson.GetBytes(payload, "type").String()
	if eventType != wsEventTypeError && eventType != wsEventTypeFailed {
		return nil
	}
	status := int(gjson.GetBytes(payload, "status").Int())
	if status <= 0 {
		status = int(gjson.GetBytes(payload, "error.status").Int())
	}
	if status <= 0 {
		status = int(gjson.GetBytes(payload, "response.status_code").Int())
	}
	if status <= 0 {
		status = int(gjson.GetBytes(payload, "response.error.status").Int())
	}
	if status <= 0 {
		status = executorhelps.CodexTerminalHTTPStatus(payload)
	}
	if status <= 0 {
		status = executorhelps.CodexBootstrapOverloadStatus(payload)
	}
	if status <= 0 {
		status = http.StatusInternalServerError
	}
	message := strings.TrimSpace(gjson.GetBytes(payload, "error.message").String())
	if message == "" {
		message = strings.TrimSpace(gjson.GetBytes(payload, "response.error.message").String())
	}
	if message == "" {
		message = strings.TrimSpace(gjson.GetBytes(payload, "message").String())
	}
	if message == "" {
		message = http.StatusText(status)
	}
	code := strings.TrimSpace(gjson.GetBytes(payload, "error.code").String())
	if code == "" {
		code = strings.TrimSpace(gjson.GetBytes(payload, "response.error.code").String())
	}
	if code != "" && !strings.Contains(strings.ToLower(message), strings.ToLower(code)) {
		message = code + ": " + message
	}
	// The error owns its text so source buffers can be released or reused safely.
	return &interfaces.ErrorMessage{StatusCode: status, Error: &responsesWebsocketPayloadError{status: status, payload: string(bytes.TrimSpace(payload)), message: message}}
}

func rewriteResponsesWebsocketTerminalErrorPayload(payload []byte, errMsg *interfaces.ErrorMessage) ([]byte, error) {
	if errMsg == nil {
		return payload, nil
	}
	status := errMsg.StatusCode
	if status <= 0 {
		status = http.StatusInternalServerError
	}
	updated := bytes.Clone(payload)
	hadErrorStatus := gjson.GetBytes(updated, "error.status").Exists()
	hadResponseErrorStatus := gjson.GetBytes(updated, "response.error.status").Exists()
	rewrittenStatus, rewriteStatus := handlers.RewrittenErrorResponseStatus(errMsg)
	if rewriteStatus {
		status = rewrittenStatus
		var errSet error
		updated, errSet = sjson.SetBytes(updated, "status", status)
		if errSet != nil {
			return nil, errSet
		}
		if gjson.GetBytes(updated, "type").String() == wsEventTypeFailed {
			updated, errSet = sjson.SetBytes(updated, "response.status_code", status)
			if errSet != nil {
				return nil, errSet
			}
		}
	}
	_, rewriteBody := handlers.RewrittenErrorResponseBody(errMsg)
	if body, ok := handlers.RewrittenErrorResponseBody(errMsg); ok {
		errorBody := body
		if errorNode := gjson.GetBytes(body, "error"); errorNode.Exists() {
			errorBody = []byte(errorNode.Raw)
		}
		var errSet error
		switch gjson.GetBytes(updated, "type").String() {
		case wsEventTypeFailed:
			updated, errSet = sjson.SetRawBytes(updated, "response.error", errorBody)
		case wsEventTypeError:
			updated, errSet = sjson.SetRawBytes(updated, "error", errorBody)
			// Flat error fields are mirrors of the replaced error, not metadata.
			// Retaining them would expose the original message beside the rewrite.
			for _, field := range []string{"message", "code", "param"} {
				if errSet == nil {
					updated, errSet = sjson.DeleteBytes(updated, field)
				}
			}
		}
		if errSet != nil {
			return nil, errSet
		}
	}
	if rewriteStatus {
		var errSet error
		if hadErrorStatus {
			updated, errSet = sjson.SetBytes(updated, "error.status", status)
			if errSet != nil {
				return nil, errSet
			}
		}
		if hadResponseErrorStatus {
			updated, errSet = sjson.SetBytes(updated, "response.error.status", status)
			if errSet != nil {
				return nil, errSet
			}
		}
	}
	var errFilter error
	updated, errFilter = filterResponsesWebsocketHeaders(updated, status, rewriteBody, errMsg)
	if errFilter != nil {
		return nil, errFilter
	}
	if handlers.IsChatGPTWebImageErrorResponseSanitized(errMsg) {
		updated, errFilter = handlers.SanitizeChatGPTWebImageProtocolPayload(updated)
		if errFilter != nil {
			return nil, errFilter
		}
	}
	return updated, nil
}

func filterResponsesWebsocketHeaders(payload []byte, status int, bodyRewritten bool, errMsg *interfaces.ErrorMessage) ([]byte, error) {
	updated := payload
	headers := gjson.GetBytes(updated, "headers")
	if !headers.IsObject() {
		return updated, nil
	}
	for key := range headers.Map() {
		value := headers.Get(key).String()
		remove := handlers.ShouldRemoveRewrittenErrorHeader(key, status, bodyRewritten)
		if handlers.IsChatGPTWebImageErrorResponseSanitized(errMsg) {
			remove = !handlers.ShouldForwardSanitizedImageErrorHeader(errMsg, key, value)
		}
		if !remove {
			continue
		}
		headerPath := strings.ReplaceAll(strings.ReplaceAll(key, `\`, `\\`), ".", `\.`)
		var errDelete error
		updated, errDelete = sjson.DeleteBytes(updated, "headers."+headerPath)
		if errDelete != nil {
			return nil, errDelete
		}
	}
	return updated, nil
}

// A locally rejected idle steer has no upstream event to carry its correlation
// ID. Keep the original ID until acknowledgement or response creation.
func (w *responsesWebsocketWriter) correlateControlError(payload []byte) []byte {
	if w == nil || w.controlEventID == "" || gjson.GetBytes(payload, "event_id").Exists() {
		return payload
	}
	correlated, err := sjson.SetBytes(payload, "event_id", w.controlEventID)
	if err != nil {
		return payload
	}
	return correlated
}

func (h *OpenAIResponsesAPIHandler) writePublicResponsesWebsocketError(c *gin.Context, conn responsesWebsocketOutput, wsTimelineLog *strings.Builder, errMsg *interfaces.ErrorMessage) ([]byte, error) {
	return h.writeRecoveryError(c, conn, wsTimelineLog, errMsg, nil)
}

func (h *OpenAIResponsesAPIHandler) writeRecoveryError(c *gin.Context, conn responsesWebsocketOutput, wsTimelineLog *strings.Builder, errMsg *interfaces.ErrorMessage, pool *core.WebsocketRecovery) ([]byte, error) {
	var base *handlers.BaseAPIHandler
	if h != nil && h.BaseAPIHandler != nil {
		base = h.BaseAPIHandler
		errMsg = base.ProjectChatGPTWebImageErrorResponse(c, errMsg)
	}
	payload, errBuild := buildResponsesWebsocketErrorPayloadForClient(base, errMsg)
	if errBuild != nil {
		return nil, errBuild
	}
	if pool != nil && !handlers.IsErrorResponseRewritten(errMsg) {
		payload = reconcileWebsocketPoolPayload(payload, pool, time.Now())
	}
	if writer, ok := conn.(*responsesWebsocketWriter); ok {
		payload = writer.correlateControlError(payload)
	}
	return payload, writeResponsesWebsocketTerminalPayload(conn, wsTimelineLog, payload, time.Now(), util.PromptCacheLogForGin(c))
}

func buildResponsesWebsocketErrorPayload(errMsg *interfaces.ErrorMessage) ([]byte, error) {
	return buildResponsesWebsocketErrorPayloadForClient(nil, errMsg)
}

func buildResponsesWebsocketErrorPayloadForClient(base *handlers.BaseAPIHandler, errMsg *interfaces.ErrorMessage) ([]byte, error) {
	status, errText, _ := base.ClientErrorDetails(errMsg)
	body := handlers.BuildErrorResponseBodyForMessage(status, errText, errMsg)
	payload := []byte(`{}`)
	var errSet error
	payload, errSet = sjson.SetBytes(payload, "type", wsEventTypeError)
	if errSet != nil {
		return nil, errSet
	}
	payload, errSet = sjson.SetBytes(payload, "status", status)
	if errSet != nil {
		return nil, errSet
	}

	if errMsg != nil && errMsg.Addon != nil {
		headers := []byte(`{}`)
		hasHeaders := false
		for key, values := range errMsg.Addon {
			if len(values) == 0 {
				continue
			}
			headerPath := strings.ReplaceAll(strings.ReplaceAll(key, `\\`, `\\\\`), ".", `\\.`)
			headers, errSet = sjson.SetBytes(headers, headerPath, values[0])
			if errSet != nil {
				return nil, errSet
			}
			hasHeaders = true
		}
		if hasHeaders {
			payload, errSet = sjson.SetRawBytes(payload, "headers", headers)
			if errSet != nil {
				return nil, errSet
			}
		}
	}

	if len(body) > 0 && json.Valid(body) {
		if obj := websocketErrorObject(body); len(obj) != 0 {
			payload, errSet = sjson.SetRawBytes(payload, "error", obj)
		}
		if errSet != nil {
			return nil, errSet
		}
	}

	if !gjson.GetBytes(payload, "error").Exists() {
		payload, errSet = sjson.SetBytes(payload, "error.type", "server_error")
		if errSet != nil {
			return nil, errSet
		}
		payload, errSet = sjson.SetBytes(payload, "error.message", errText)
		if errSet != nil {
			return nil, errSet
		}
	}

	return normalizeWebsocketErrorFields(payload, true), nil
}
