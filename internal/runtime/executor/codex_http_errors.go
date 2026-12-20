package executor

import (
	"bytes"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps/codexterminal"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func codexTerminalStreamError(eventData []byte, headers ...http.Header) (result statusErr, terminal bool) {
	eventType := helps.CodexResponseEventType(eventData)
	defer func() {
		if terminal {
			result.responseBody = string(eventData)
			result.applyCodexFailure(eventData, headers...)
		}
	}()
	switch eventType {
	case "response.cancelled", "response.canceled":
		if helps.CodexTerminalErrorNode(eventData).Exists() || helps.CodexTerminalHTTPStatus(eventData) != 0 {
			return codexResponseFailedError(eventData), true
		}
		return codexResponseCancelledError(), true
	case "response.failed":
		return codexResponseFailedError(eventData), true
	case "response.incomplete":
		if helps.IsCodexPartialResponse(eventData) {
			return statusErr{}, false
		}
		return codexResponseIncompleteError(eventData), true
	case "response.completed", "response.done":
		envelope := codexterminal.Inspect(eventData)
		if !envelope.Valid {
			return codexStreamStatusErr(http.StatusBadGateway, "invalid upstream Codex terminal JSON", "invalid_response", "server_error", nil), true
		}
		if !envelope.OK() {
			return codexResponseFailedError(eventData), true
		}
		switch strings.ToLower(strings.TrimSpace(gjson.GetBytes(eventData, "response.status").String())) {
		case "failed":
			return codexResponseFailedError(eventData), true
		case "incomplete":
			if helps.IsCodexPartialResponse(eventData) {
				return statusErr{}, false
			}
			return codexResponseIncompleteError(eventData), true
		case "cancelled", "canceled":
			return codexResponseCancelledError(), true
		}
	case "error":
		if gjson.GetBytes(eventData, "body.error").Exists() || gjson.GetBytes(eventData, "response.error").Exists() || gjson.GetBytes(eventData, "error").Type == gjson.String {
			return codexResponseFailedError(eventData), true
		}
		return codexStreamErrorEventError(eventData), true
	default:
		return statusErr{}, false
	}
	return statusErr{}, false
}

func codexResponseFailedError(eventData []byte) statusErr {
	node := helps.CodexTerminalErrorNode(eventData)
	code := strings.TrimSpace(node.Get("code").String())
	errType := strings.TrimSpace(node.Get("type").String())
	status := codexStreamErrorStatus(code, codexStreamErrorStatus(errType, http.StatusInternalServerError))
	if strings.EqualFold(code, "server_error") || strings.EqualFold(code, "internal_server_error") {
		status = codexStreamErrorStatus(errType, status)
	}
	if explicitStatus := helps.CodexTerminalHTTPStatus(eventData); explicitStatus != 0 {
		status = explicitStatus
	}
	message := strings.TrimSpace(node.Get("message").String())
	if message == "" && node.Type == gjson.String {
		message = strings.TrimSpace(node.String())
	}
	if message == "" {
		message = "response failed"
	}
	if code == "" {
		code = "server_error"
	}
	if errType == "" {
		errType = codexStreamErrorType(code)
	}
	var param *gjson.Result
	if value := node.Get("param"); value.Exists() {
		param = &value
	}
	return codexStreamStatusErr(status, message, code, errType, param)
}

func codexResponseIncompleteError(eventData []byte) statusErr {
	if helps.CodexTerminalErrorNode(eventData).Exists() || helps.CodexTerminalHTTPStatus(eventData) != 0 {
		return codexResponseFailedError(eventData)
	}
	reason := strings.TrimSpace(gjson.GetBytes(eventData, "response.incomplete_details.reason").String())
	message := strings.TrimSpace(gjson.GetBytes(eventData, "response.error.message").String())
	if message == "" && reason != "" {
		message = fmt.Sprintf("response incomplete: %s", reason)
	}
	if message == "" {
		message = "response incomplete"
	}
	code := reason
	if code == "" {
		code = "response_incomplete"
	}
	err := codexStreamStatusErr(codexStreamErrorStatus(code, http.StatusBadGateway), message, code, "server_error", nil)
	if helps.IsCodexPartialReason(reason) {
		err.skipAuthResult = true
	}
	return err
}

func codexResponseCancelledError() statusErr {
	err := codexStreamStatusErr(http.StatusBadGateway, "response cancelled", "response_cancelled", "server_error", nil)
	err.skipAuthResult = true
	return err
}

func codexStreamErrorEventError(eventData []byte) statusErr {
	code := strings.TrimSpace(gjson.GetBytes(eventData, "error.code").String())
	if code == "" {
		code = strings.TrimSpace(gjson.GetBytes(eventData, "code").String())
	}
	message := strings.TrimSpace(gjson.GetBytes(eventData, "error.message").String())
	if message == "" {
		message = strings.TrimSpace(gjson.GetBytes(eventData, "message").String())
	}
	if message == "" {
		message = "stream error"
	}
	if code == "" {
		code = "stream_error"
	}
	errType := strings.TrimSpace(gjson.GetBytes(eventData, "error.type").String())
	status := codexStreamErrorStatus(code, codexStreamErrorStatus(errType, http.StatusInternalServerError))
	if strings.EqualFold(code, "server_error") || strings.EqualFold(code, "internal_server_error") {
		status = codexStreamErrorStatus(errType, status)
	}
	if explicitStatus := helps.CodexTerminalHTTPStatus(eventData); explicitStatus != 0 {
		status = explicitStatus
	}
	var param *gjson.Result
	if paramResult := gjson.GetBytes(eventData, "error.param"); paramResult.Exists() {
		param = &paramResult
	} else if paramResult := gjson.GetBytes(eventData, "param"); paramResult.Exists() {
		param = &paramResult
	}
	return codexStreamStatusErr(status, message, code, errType, param)
}

func codexStreamErrorStatus(code string, fallback int) int {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case "invalid_api_key", "authentication_error", "unauthorized", "invalid_task_id", "task_not_found", "task_expired":
		return http.StatusUnauthorized
	case "permission_error", "permission_denied", "forbidden":
		return http.StatusForbidden
	case "rate_limit_exceeded", "rate_limit_error", "quota_exceeded", "insufficient_quota", "usage_limit_reached", "subscription_sharing_usage_limit_exceeded", "credit_balance_exhausted", "turn_rate_limit_exceeded", "model_at_capacity", "model_is_at_capacity":
		return http.StatusTooManyRequests
	case "not_found", "model_not_found":
		return http.StatusNotFound
	case "bad_request", "invalid_request", "invalid_request_error", "invalid_prompt", "invalid_value", "invalid_encrypted_content", "invalid_signature", "context_length_exceeded", "context_too_large":
		return http.StatusBadRequest
	case "server_error", "internal_server_error":
		return http.StatusInternalServerError
	case "overloaded", "service_unavailable":
		return http.StatusServiceUnavailable
	default:
		return fallback
	}
}

func codexStreamErrorType(code string) string {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case "invalid_api_key", "authentication_error", "unauthorized", "invalid_task_id", "task_not_found", "task_expired":
		return "authentication_error"
	case "permission_error", "permission_denied", "forbidden":
		return "permission_error"
	case "rate_limit_exceeded", "quota_exceeded", "insufficient_quota", "usage_limit_reached", "subscription_sharing_usage_limit_exceeded", "credit_balance_exhausted", "turn_rate_limit_exceeded", "model_at_capacity", "model_is_at_capacity":
		return "rate_limit_error"
	case "server_is_overloaded", "service_unavailable_error":
		return "service_unavailable_error"
	case "server_error", "internal_server_error", "overloaded", "service_unavailable":
		return "server_error"
	default:
		return "invalid_request_error"
	}
}

func codexStreamStatusErr(status int, message, code, errType string, param *gjson.Result) statusErr {
	if status <= 0 {
		status = http.StatusInternalServerError
	}
	if strings.TrimSpace(message) == "" {
		message = http.StatusText(status)
	}
	if strings.TrimSpace(errType) == "" {
		errType = codexStreamErrorType(code)
	}
	body := []byte(`{"error":{}}`)
	body, _ = sjson.SetBytes(body, "error.message", message)
	body, _ = sjson.SetBytes(body, "error.type", errType)
	if strings.TrimSpace(code) != "" {
		body, _ = sjson.SetBytes(body, "error.code", code)
	}
	if param != nil {
		body, _ = sjson.SetRawBytes(body, "error.param", []byte(param.Raw))
	}
	err := statusErr{code: status, msg: string(body)}
	if isCodexContextTooLargeRequestError(status, body) {
		err.skipAuthResult = true
	}
	return err
}

func (e statusErr) IsModelQuota() bool         { return e.codexLimit == helps.CodexModelQuota }
func (e statusErr) IsCredentialScoped() bool   { return e.codexLimit == helps.CodexAccountQuota }
func (e statusErr) IsTransientRateLimit() bool { return e.codexLimit == helps.CodexTransientCapacity }

func (e *statusErr) applyCodexFailure(body []byte, headers ...http.Header) {
	e.codexLimit = helps.ClassifyCodexLimit(body)
	if e.codexLimit != helps.CodexNoLimit {
		e.code = http.StatusTooManyRequests
		e.skipAuthResult = false
	}
	e.retryAfter = helps.CodexRetryAfter(e.code, e.codexLimit, body, time.Now(), headers...)
}

func newCodexStatusErr(statusCode int, body []byte, headers ...http.Header) statusErr {
	err := statusErr{code: statusCode}
	err.applyCodexFailure(body, headers...)
	originalBody := body
	if err.codexLimit == helps.CodexNoLimit {
		err.skipAuthResult = isCodexContextTooLargeRequestError(err.code, body)
		body = classifyCodexStatusError(err.code, body)
	}
	err.msg = string(body)
	if !bytes.Equal(originalBody, body) {
		err.responseBody = string(originalBody)
	}
	return err
}

func newCodexBootstrapStatusErr(status int, payload []byte, headers http.Header) statusErrWithHeaders {
	err := newCodexStatusErr(status, payload, headers)
	err.msg = string(helps.CodexBootstrapErrorBody(payload))
	err.responseBody = string(payload)
	return statusErrWithHeaders{statusErr: err, headers: headers.Clone()}
}

func classifyCodexStatusError(statusCode int, body []byte) []byte {
	code, errType, ok := codexStatusErrorClassification(statusCode, body)
	if !ok {
		return body
	}
	message := gjson.GetBytes(body, "error.message").String()
	if message == "" {
		message = gjson.GetBytes(body, "message").String()
	}
	if message == "" {
		message = strings.TrimSpace(string(body))
	}
	if message == "" {
		message = http.StatusText(statusCode)
	}
	out := []byte(`{"error":{}}`)
	out, _ = sjson.SetBytes(out, "error.message", message)
	out, _ = sjson.SetBytes(out, "error.type", errType)
	out, _ = sjson.SetBytes(out, "error.code", code)
	return out
}

func codexStatusErrorClassification(statusCode int, body []byte) (code string, errType string, ok bool) {
	if cliproxyauth.IsPolicyRefusalError(statusErr{code: statusCode, msg: string(body)}) {
		return "", "", false
	}
	lower := strings.ToLower(strings.TrimSpace(string(body)))
	upstreamCode := ""
	for _, path := range []string{"error.code", "response.error.code", "code"} {
		if upstreamCode = strings.ToLower(strings.TrimSpace(gjson.GetBytes(body, path).String())); upstreamCode != "" {
			break
		}
	}
	upstreamType := strings.ToLower(strings.TrimSpace(gjson.GetBytes(body, "error.type").String()))

	switch {
	case isCodexContextTooLargeRequestError(statusCode, body):
		return "context_too_large", "invalid_request_error", true
	case strings.Contains(lower, "invalid signature in thinking block") || strings.Contains(lower, "invalid_encrypted_content"):
		return "thinking_signature_invalid", "invalid_request_error", true
	case upstreamCode == "previous_response_not_found" || strings.Contains(lower, "previous_response_not_found") || strings.Contains(lower, "previous_response_id") && strings.Contains(lower, "not found"):
		return "previous_response_not_found", "invalid_request_error", true
	case statusCode == http.StatusUnauthorized && isAgentTaskErrorCode(upstreamCode):
		return upstreamCode, "authentication_error", true
	case statusCode == http.StatusUnauthorized || upstreamType == "authentication_error" || upstreamCode == "invalid_api_key" || strings.Contains(lower, "invalid or expired token") || strings.Contains(lower, "refresh_token_reused"):
		return "auth_unavailable", "authentication_error", true
	default:
		return "", "", false
	}
}

func isAgentTaskErrorCode(code string) bool {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case "invalid_task_id", "task_not_found", "task_expired":
		return true
	default:
		return false
	}
}

func isCodexContextTooLargeRequestError(statusCode int, body []byte) bool {
	if statusCode == http.StatusRequestEntityTooLarge {
		return true
	}
	upstreamCode := strings.ToLower(strings.TrimSpace(gjson.GetBytes(body, "error.code").String()))
	if upstreamCode == "context_length_exceeded" || upstreamCode == "context_too_large" {
		return true
	}
	upstreamType := strings.ToLower(strings.TrimSpace(gjson.GetBytes(body, "error.type").String()))
	if upstreamType != "" && upstreamType != "invalid_request_error" {
		return false
	}
	errorMessage := strings.ToLower(strings.TrimSpace(gjson.GetBytes(body, "error.message").String()))
	if errorMessage == "" {
		errorMessage = strings.ToLower(strings.TrimSpace(gjson.GetBytes(body, "message").String()))
	}
	return strings.Contains(errorMessage, "context length") ||
		strings.Contains(errorMessage, "context_length") ||
		strings.Contains(errorMessage, "maximum context") ||
		statusCode != http.StatusTooManyRequests && strings.Contains(errorMessage, "too many tokens")
}

func parseCodexRetryAfter(statusCode int, errorBody []byte, now time.Time) *time.Duration {
	if statusCode != http.StatusTooManyRequests {
		return nil
	}
	return helps.CodexUsageLimitRetryAfter(errorBody, now)
}
