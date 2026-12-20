package handlers

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/clienterror"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"golang.org/x/net/context"
)

// ErrorResponse represents a standard error response format for the API.
// It contains a single ErrorDetail field.
type ErrorResponse struct {
	// Error contains detailed information about the error that occurred.
	Error ErrorDetail `json:"error"`
}

// ErrorDetail provides specific information about an error that occurred.
// It includes a human-readable message, an error type, and an optional error code.
type ErrorDetail struct {
	// Message is a human-readable message providing more details about the error.
	Message string `json:"message"`

	// Type is the category of error that occurred (e.g., "invalid_request_error").
	Type string `json:"type"`

	// Code is a short code identifying the error, if applicable.
	Code string `json:"code,omitempty"`
}

// BuildErrorResponseBody builds an OpenAI-compatible JSON error response body.
// If errText is already valid JSON, it is returned as-is to preserve upstream error payloads.
func BuildErrorResponseBody(status int, errText string) []byte {
	if status <= 0 {
		status = http.StatusInternalServerError
	}
	if strings.TrimSpace(errText) == "" {
		errText = http.StatusText(status)
	}

	trimmed := strings.TrimSpace(errText)
	if trimmed != "" && json.Valid([]byte(trimmed)) {
		return []byte(trimmed)
	}

	errType := "invalid_request_error"
	var code string
	switch status {
	case http.StatusUnauthorized:
		errType = "authentication_error"
		code = "invalid_api_key"
	case http.StatusForbidden:
		errType = "permission_error"
		code = "permission_denied"
		if clienterror.IsCloudflareSignatureBlockText(errText) {
			code = "unauthorized_client"
		}
	case http.StatusTooManyRequests:
		errType = "rate_limit_error"
		code = "rate_limit_exceeded"
	case http.StatusNotFound:
		errType = "invalid_request_error"
		code = "not_found"
		if coreauth.IsModelNotFoundError(&coreauth.Error{HTTPStatus: status, Message: errText}) {
			code = "model_not_found"
		}
	default:
		if status >= http.StatusInternalServerError {
			errType = "server_error"
			code = "internal_server_error"
		}
	}

	payload, err := json.Marshal(ErrorResponse{
		Error: ErrorDetail{
			Message: errText,
			Type:    errType,
			Code:    code,
		},
	})
	if err != nil {
		return []byte(fmt.Sprintf(`{"error":{"message":%q,"type":"server_error","code":"internal_server_error"}}`, errText))
	}
	return payload
}

func statusFromError(err error) int {
	if err == nil {
		return 0
	}
	var se interface{ StatusCode() int }
	if errors.As(err, &se) && se != nil {
		if code := se.StatusCode(); code > 0 {
			return code
		}
	}
	if errors.Is(err, context.Canceled) {
		return 499
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return http.StatusGatewayTimeout
	}
	return 0
}

// ExecutionErrorMessage preserves an execution failure's status, cause, and headers.
func ExecutionErrorMessage(err error) *interfaces.ErrorMessage {
	return executionErrorMessage(err, nil, "")
}

func executionErrorMessage(err error, providers []string, model string) *interfaces.ErrorMessage {
	err = enrichAuthSelectionError(err, providers, model)
	status := http.StatusInternalServerError
	if code := statusFromError(err); code > 0 {
		status = code
	}
	var addon http.Header
	var he interface{ Headers() http.Header }
	if errors.As(err, &he) && he != nil {
		if hdr := he.Headers(); hdr != nil {
			addon = hdr.Clone()
		}
	}
	return &interfaces.ErrorMessage{StatusCode: status, Error: err, Addon: addon}
}

func enrichAuthSelectionError(err error, providers []string, model string) error {
	if err == nil {
		return nil
	}

	var authErr *coreauth.Error
	if !errors.As(err, &authErr) || authErr == nil {
		return err
	}

	code := strings.TrimSpace(authErr.Code)
	if code != "auth_not_found" && code != "auth_unavailable" {
		return err
	}

	providerText := strings.Join(providers, ",")
	if providerText == "" {
		providerText = "unknown"
	}
	modelText := strings.TrimSpace(model)
	if modelText == "" {
		modelText = "unknown"
	}

	baseMessage := strings.TrimSpace(authErr.Message)
	if baseMessage == "" {
		baseMessage = "no auth available"
	}
	detail := fmt.Sprintf("%s (providers=%s, model=%s)", baseMessage, providerText, modelText)
	storedFailure := coreauth.StoredAuthFailureOf(err)
	if storedFailure != nil && storedFailure.HTTPStatus >= 400 && storedFailure.HTTPStatus <= 599 {
		// Expose only a fixed status summary; stored messages may belong to another request.
		detail += fmt.Sprintf("; previous credential failure: HTTP %d %s", storedFailure.HTTPStatus, http.StatusText(storedFailure.HTTPStatus))
	}

	// Clarify the most common alias confusion between Anthropic route names and internal provider keys.
	if strings.Contains(","+providerText+",", ",claude,") {
		detail += "; check Claude auth/key session and cooldown state via /v0/management/auth-files"
	}

	status := authErr.HTTPStatus
	if status <= 0 {
		status = http.StatusServiceUnavailable
	}

	enriched := *authErr
	enriched.Message = detail
	enriched.HTTPStatus = status
	enriched.Diagnostic = authErr.Diagnostic.Clone()
	result := coreauth.WithStoredAuthFailure(&enriched, storedFailure)
	var headerError interface{ Headers() http.Header }
	if errors.As(err, &headerError) && headerError != nil {
		result = coreauth.WithResponseHeaders(result, headerError.Headers())
	}
	if source, ok := coreexecutor.ErrorResponseSourceOf(err); ok {
		result = coreexecutor.WithErrorResponseSource(result, source)
	}
	return result
}

func shouldForwardErrorAddonHeader(key string, passthroughHeaders bool) bool {
	if isLocalCORSHeader(key) {
		return false
	}
	if passthroughHeaders {
		return true
	}
	return strings.EqualFold(key, "Retry-After")
}

func applyErrorAddonHeaders(dst http.Header, addon http.Header, passthroughHeaders bool) {
	if dst == nil || addon == nil {
		return
	}
	for key, values := range addon {
		if len(values) == 0 || !shouldForwardErrorAddonHeader(key, passthroughHeaders) {
			continue
		}
		dst.Del(key)
		for _, value := range values {
			dst.Add(key, value)
		}
	}
}

// WriteErrorResponse writes the final client-facing error.
func (h *BaseAPIHandler) WriteErrorResponse(c *gin.Context, msg *interfaces.ErrorMessage) {
	h.WriteErrorResponseWithCooldownBody(c, msg, nil)
}

// WriteErrorResponseWithCooldownBody allows protocol-specific cooldown envelopes
// to share the same configuration snapshot, headers, and response logging.
func (h *BaseAPIHandler) WriteErrorResponseWithCooldownBody(c *gin.Context, msg *interfaces.ErrorMessage, encode func(int, string) []byte) {
	msg = h.ProjectChatGPTWebImageErrorResponse(c, msg)
	cfg := h.ConfigSnapshot()
	status, errText, cooldown := clientErrorDetails(cfg, msg)
	if IsErrorResponseRewritten(msg) {
		_, bodyRewritten := RewrittenErrorResponseBody(msg)
		for key := range c.Writer.Header() {
			if ShouldRemoveRewrittenErrorHeader(key, status, bodyRewritten) {
				c.Writer.Header().Del(key)
			}
		}
	}
	if msg != nil && msg.Addon != nil {
		applyErrorAddonHeaders(c.Writer.Header(), msg.Addon, PassthroughHeadersEnabled(cfg))
	}

	var body []byte
	if cooldown && encode != nil {
		body = encode(status, errText)
	} else {
		body = BuildErrorResponseBodyForMessage(status, errText, msg)
	}
	logging.RecordResponseError(c, status, body, clientErrorCause(msg, status))
	// Append first to preserve upstream response logs, then drop duplicate payloads if already recorded.
	var previous []byte
	if existing, exists := c.Get("API_RESPONSE"); exists {
		if existingBytes, ok := existing.([]byte); ok && len(existingBytes) > 0 {
			previous = existingBytes
		}
	}
	appendAPIResponse(c, body)
	trimmedErrText := strings.TrimSpace(errText)
	trimmedBody := bytes.TrimSpace(body)
	if len(previous) > 0 {
		if (trimmedErrText != "" && bytes.Contains(previous, []byte(trimmedErrText))) ||
			(len(trimmedBody) > 0 && bytes.Contains(previous, trimmedBody)) {
			c.Set("API_RESPONSE", previous)
		}
	}

	if !c.Writer.Written() {
		c.Writer.Header().Set("Content-Type", "application/json")
	}
	c.Status(status)
	_, _ = c.Writer.Write(body)
}

func (h *BaseAPIHandler) recordResponseError(c *gin.Context, msg *interfaces.ErrorMessage) {
	if c == nil || msg == nil || msg.StatusCode == 499 || (msg.StatusCode < 400 && errors.Is(msg.Error, context.Canceled)) {
		return
	}
	projected := h.ProjectChatGPTWebImageErrorResponse(c, msg)
	status, text, _ := h.ClientErrorDetails(projected)
	body := BuildErrorResponseBodyForMessage(status, text, projected)
	logging.RecordResponseError(c, status, body, clientErrorCause(msg, status))
}

func (h *BaseAPIHandler) LoggingAPIResponseError(ctx context.Context, err *interfaces.ErrorMessage) {
	if ctx == nil {
		return
	}
	if c, ok := ctx.Value("gin").(*gin.Context); ok {
		h.recordResponseError(c, err)
	}
	if cfg := h.ConfigSnapshot(); cfg != nil && cfg.RequestLog {
		if ginContext, ok := ctx.Value("gin").(*gin.Context); ok && ginContext != nil {
			if redactor := util.PromptCacheLogForGin(ginContext); redactor != nil && err != nil {
				copyError := *err
				if err.Error != nil {
					copyError.Error = errors.New(redactor.Redact(err.Error.Error()))
				}
				copyError.Addon = redactor.Headers(err.Addon)
				err = &copyError
			}
			if apiResponseErrors, isExist := ginContext.Get("API_RESPONSE_ERROR"); isExist {
				if slicesAPIResponseError, isOk := apiResponseErrors.([]*interfaces.ErrorMessage); isOk {
					slicesAPIResponseError = append(slicesAPIResponseError, err)
					ginContext.Set("API_RESPONSE_ERROR", slicesAPIResponseError)
				}
			} else {
				// Create new response data entry
				ginContext.Set("API_RESPONSE_ERROR", []*interfaces.ErrorMessage{err})
			}
		}
	}
}

// appendAPIResponse preserves any previously captured API response and appends new data.
func appendAPIResponse(c *gin.Context, data []byte) {
	if c == nil || len(data) == 0 {
		return
	}

	// Capture timestamp on first API response
	if _, exists := c.Get("API_RESPONSE_TIMESTAMP"); !exists {
		c.Set("API_RESPONSE_TIMESTAMP", time.Now())
	}

	if existing, exists := c.Get("API_RESPONSE"); exists {
		if existingBytes, ok := existing.([]byte); ok && len(existingBytes) > 0 {
			combined := make([]byte, 0, len(existingBytes)+len(data)+1)
			combined = append(combined, existingBytes...)
			if existingBytes[len(existingBytes)-1] != '\n' {
				combined = append(combined, '\n')
			}
			combined = append(combined, data...)
			c.Set("API_RESPONSE", combined)
			return
		}
	}

	c.Set("API_RESPONSE", bytes.Clone(data))
}
