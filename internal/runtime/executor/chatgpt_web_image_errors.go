package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/imagetasks"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type chatGPTWebAssetTransportError struct {
	statusErr
	cause      error
	diagnostic *cliproxyauth.ErrorDiagnostic
}

type chatGPTWebImageBodyLimitError struct {
	maxBytes int
}

type chatGPTWebImageMemoryCapacityError struct {
	stage string
}

func (err *chatGPTWebImageMemoryCapacityError) Error() string {
	stage := "download"
	if err != nil && strings.TrimSpace(err.stage) != "" {
		stage = strings.TrimSpace(err.stage)
	}
	payload, _ := json.Marshal(map[string]any{"error": map[string]any{
		"message":       "image request memory capacity is temporarily exhausted",
		"type":          "server_error",
		"code":          "image_memory_capacity",
		"failure_stage": stage,
	}})
	return string(payload)
}

func (*chatGPTWebImageMemoryCapacityError) StatusCode() int { return http.StatusServiceUnavailable }

func (*chatGPTWebImageMemoryCapacityError) SkipAuthResult() bool { return true }

func (*chatGPTWebImageMemoryCapacityError) RetryOtherAuth() bool { return false }

func (*chatGPTWebImageMemoryCapacityError) ExecutionResultErrorCode() string {
	return "image_memory_capacity"
}

func (err *chatGPTWebImageMemoryCapacityError) ChatGPTWebFailureStage() string {
	if err == nil || strings.TrimSpace(err.stage) == "" {
		return "download"
	}
	return strings.TrimSpace(err.stage)
}

func (err *chatGPTWebImageBodyLimitError) Error() string {
	return fmt.Sprintf("chatgpt web image exceeds %d bytes", err.maxBytes)
}

func (e chatGPTWebAssetTransportError) Unwrap() error { return e.cause }

func (e chatGPTWebAssetTransportError) AuthErrorDiagnostic() *cliproxyauth.ErrorDiagnostic {
	return e.diagnostic.Clone()
}

type chatGPTWebImageSettleError struct {
	statusErr
	cause   error
	headers http.Header
}

type chatGPTWebImageSettleStatusError struct {
	statusErr
	errorCode string
}

type chatGPTWebImageQuotaResultError struct {
	cause     error
	committed bool
}

type chatGPTWebImageRateLimitResultError struct {
	cause     error
	committed bool
}

type chatGPTWebImageNoOutputResultError struct {
	statusErr
}

const (
	chatGPTWebImageErrorUpstreamFailed  = "chatgpt_web_image_upstream_failed"
	chatGPTWebImageErrorNoOutput        = "chatgpt_web_image_no_output"
	chatGPTWebImageErrorMissingTerminal = "chatgpt_web_image_missing_terminal"
	chatGPTWebImageErrorPollUnsettled   = "chatgpt_web_image_poll_not_converged"
	chatGPTWebImageErrorPollFailed      = "chatgpt_web_image_poll_failed"
)

func (e chatGPTWebImageSettleStatusError) ExecutionResultErrorCode() string {
	return strings.TrimSpace(e.errorCode)
}

func (chatGPTWebImageNoOutputResultError) ExecutionResultErrorCode() string {
	return chatGPTWebImageErrorNoOutput
}

func (e chatGPTWebImageSettleError) ExecutionResultErrorCode() string {
	var provider interface{ ExecutionResultErrorCode() string }
	if errors.As(e.cause, &provider) && provider != nil {
		if code := strings.TrimSpace(provider.ExecutionResultErrorCode()); code != "" {
			return code
		}
	}
	return chatGPTWebImageErrorPollFailed
}

func chatGPTWebImageResultStatusCode(err error) int {
	var provider interface{ StatusCode() int }
	if errors.As(err, &provider) && provider != nil {
		return provider.StatusCode()
	}
	return 0
}

func chatGPTWebImageResultHeaders(err error) http.Header {
	var provider interface{ Headers() http.Header }
	if !errors.As(err, &provider) || provider == nil {
		return nil
	}
	headers := provider.Headers()
	if headers == nil {
		return nil
	}
	return headers.Clone()
}

func chatGPTWebImageResultRetryAfter(err error) *time.Duration {
	var provider interface{ RetryAfter() *time.Duration }
	if !errors.As(err, &provider) || provider == nil {
		return nil
	}
	retryAfter := provider.RetryAfter()
	if retryAfter == nil {
		return nil
	}
	value := *retryAfter
	return &value
}

func chatGPTWebImageResultSkipAuthResult(err error) bool {
	var provider interface{ SkipAuthResult() bool }
	return errors.As(err, &provider) && provider != nil && provider.SkipAuthResult()
}

func chatGPTWebImageResultRetryOtherAuth(err error) bool {
	var provider interface{ RetryOtherAuth() bool }
	return errors.As(err, &provider) && provider != nil && provider.RetryOtherAuth()
}

func (e *chatGPTWebImageRateLimitResultError) Error() string {
	return chatGPTWebImageRateLimitClientBody
}

func (e *chatGPTWebImageRateLimitResultError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

func (*chatGPTWebImageRateLimitResultError) ExecutionResultModel() string {
	return chatgptwebauth.ImageModel
}

func (e *chatGPTWebImageRateLimitResultError) RequestCommitted() bool {
	return e != nil && e.committed
}

func (e *chatGPTWebImageRateLimitResultError) StatusCode() int {
	if e == nil {
		return 0
	}
	return chatGPTWebImageResultStatusCode(e.cause)
}

func (e *chatGPTWebImageRateLimitResultError) Headers() http.Header {
	if e == nil {
		return nil
	}
	return chatGPTWebImageResultHeaders(e.cause)
}

func (e *chatGPTWebImageRateLimitResultError) RetryAfter() *time.Duration {
	if e == nil {
		return nil
	}
	return chatGPTWebImageResultRetryAfter(e.cause)
}

func (e *chatGPTWebImageRateLimitResultError) SkipAuthResult() bool {
	return e != nil && chatGPTWebImageResultSkipAuthResult(e.cause)
}

func (e *chatGPTWebImageRateLimitResultError) RetryOtherAuth() bool {
	return e != nil && chatGPTWebImageResultRetryOtherAuth(e.cause)
}

func (e *chatGPTWebImageQuotaResultError) Error() string {
	return chatGPTWebImageRateLimitClientBody
}

func (e *chatGPTWebImageQuotaResultError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

func (*chatGPTWebImageQuotaResultError) ExecutionResultModel() string {
	return chatgptwebauth.ImageModel
}

func (*chatGPTWebImageQuotaResultError) ExecutionResultErrorCode() string {
	return "chatgpt_web_image_quota"
}

func (e *chatGPTWebImageQuotaResultError) RequestCommitted() bool {
	return e != nil && e.committed
}

func (e *chatGPTWebImageQuotaResultError) StatusCode() int {
	if e == nil {
		return 0
	}
	return chatGPTWebImageResultStatusCode(e.cause)
}

func (e *chatGPTWebImageQuotaResultError) Headers() http.Header {
	if e == nil {
		return nil
	}
	return chatGPTWebImageResultHeaders(e.cause)
}

func (e *chatGPTWebImageQuotaResultError) RetryAfter() *time.Duration {
	if e == nil {
		return nil
	}
	return chatGPTWebImageResultRetryAfter(e.cause)
}

func (e *chatGPTWebImageQuotaResultError) SkipAuthResult() bool {
	return false
}

func (e *chatGPTWebImageQuotaResultError) RetryOtherAuth() bool {
	return e != nil && chatGPTWebImageResultRetryOtherAuth(e.cause)
}

func chatGPTWebImageRequestError(err error) (projectedError error) {
	if err == nil {
		return nil
	}
	defer func() {
		projectedError = preserveChatGPTWebFailureStage(err, projectedError)
	}()
	var uploadError chatGPTWebHTTPError
	if errors.As(err, &uploadError) && uploadError.uploadRateLimited {
		return err
	}
	var projected *chatGPTWebImageQuotaResultError
	if errors.As(err, &projected) {
		return err
	}
	var rateLimited *chatGPTWebImageRateLimitResultError
	if errors.As(err, &rateLimited) {
		return err
	}
	var status interface{ StatusCode() int }
	if !errors.As(err, &status) || status == nil || status.StatusCode() != http.StatusTooManyRequests {
		return err
	}
	if !chatGPTWebImageQuotaErrorEvidence(err) {
		return &chatGPTWebImageRateLimitResultError{cause: err}
	}
	return &chatGPTWebImageQuotaResultError{cause: err}
}

func chatGPTWebImageRequestErrorWithRefresh(err error, triggerRefresh func(force bool)) error {
	projected := chatGPTWebImageRequestError(err)
	var rateLimited *chatGPTWebImageRateLimitResultError
	var quotaExhausted *chatGPTWebImageQuotaResultError
	if triggerRefresh != nil {
		switch {
		case errors.As(projected, &quotaExhausted):
			triggerRefresh(true)
		case errors.As(projected, &rateLimited):
			triggerRefresh(false)
		}
	}
	return projected
}

func (e *ChatGPTWebExecutor) handleChatGPTWebImageRequestError(authID string, err error) error {
	projected := chatGPTWebImageRequestErrorWithRefresh(err, func(force bool) {
		if force {
			e.triggerImageQuotaEvidenceAccountInfoRefresh(authID)
			return
		}
		e.TriggerAutomaticAccountInfoRefresh(authID)
	})
	var noOutput *chatGPTWebImageNoOutputResultError
	if errors.As(projected, &noOutput) {
		e.triggerAmbiguousImageAccountInfoRefresh(authID)
	}
	return projected
}

func newChatGPTWebImageNoOutputResultError() error {
	return &chatGPTWebImageNoOutputResultError{statusErr: statusErr{
		code:           http.StatusBadGateway,
		msg:            chatGPTWebImageNoOutputMessage,
		skipAuthResult: true,
		retryOtherAuth: true,
	}}
}

func newChatGPTWebImageModerationResultError() error {
	return helps.NewOpenAIImageModerationError()
}

func chatGPTWebImageQuotaErrorEvidence(err error) bool {
	var upstream chatGPTWebHTTPError
	if errors.As(err, &upstream) {
		if !chatGPTWebImageConversationPath(upstream.path) {
			return false
		}
		return chatGPTWebImageQuotaTextEvidence(upstream.statusErr.msg)
	}
	return chatGPTWebImageQuotaTextEvidence(err.Error())
}

func chatGPTWebImageQuotaTextEvidence(value string) bool {
	body := strings.ToLower(strings.TrimSpace(value))
	if body == "" {
		return false
	}
	for _, marker := range []string{
		"image_quota_exhausted",
		"image_generation_quota_exhausted",
		"image_generation_limit_reached",
		"image_gen_limit_reached",
		"you've hit your limit",
		"you’ve hit your limit",
	} {
		if strings.Contains(body, marker) {
			return true
		}
	}
	exhausted := false
	for _, marker := range []string{"exhausted", "depleted", "reached", "no remaining", `"remaining":0`} {
		if strings.Contains(body, marker) {
			exhausted = true
			break
		}
	}
	if !exhausted {
		return false
	}
	for _, marker := range []string{
		"image quota",
		"image credit",
		"image generation limit",
		"image-generation limit",
		"image_gen limit",
		"limit for creating images",
	} {
		if strings.Contains(body, marker) {
			return true
		}
	}
	return false
}

func chatGPTWebImageConversationPath(path string) bool {
	path = strings.TrimSpace(path)
	return path == "/backend-api/conversation" ||
		strings.HasPrefix(path, "/backend-api/conversation/") ||
		path == "/backend-api/f/conversation" ||
		strings.HasPrefix(path, "/backend-api/f/conversation/")
}

func newChatGPTWebImageSettleError(cause error) chatGPTWebImageSettleError {
	err := chatGPTWebImageSettleError{
		statusErr: statusErr{
			code:           http.StatusBadGateway,
			msg:            "chatgpt web image conversation did not settle: " + cause.Error(),
			skipAuthResult: true,
			retryOtherAuth: true,
		},
		cause: cause,
	}
	var retryAfter interface{ RetryAfter() *time.Duration }
	if errors.As(cause, &retryAfter) {
		err.statusErr.retryAfter = retryAfter.RetryAfter()
	}
	var responseHeaders interface{ Headers() http.Header }
	if errors.As(cause, &responseHeaders) {
		err.headers = responseHeaders.Headers().Clone()
	}
	return err
}

func newChatGPTWebImageSettleStatusError(code, message string) error {
	return chatGPTWebImageSettleStatusError{
		statusErr: statusErr{
			code:           http.StatusBadGateway,
			msg:            strings.TrimSpace(message),
			skipAuthResult: true,
			retryOtherAuth: true,
		},
		errorCode: strings.TrimSpace(code),
	}
}

func (e chatGPTWebImageSettleError) Unwrap() error { return e.cause }

func (e chatGPTWebImageSettleError) Headers() http.Header {
	if len(e.headers) == 0 {
		return nil
	}
	return e.headers.Clone()
}

func chatGPTWebImageFailureError(status string) error {
	if chatGPTWebImageModerationFailure(status) {
		return newChatGPTWebImageModerationResultError()
	}
	if limited, retryAfter := helps.ChatGPTWebImageRateLimit(status); limited {
		return &chatGPTWebImageRateLimitResultError{cause: chatGPTWebImageSettleStatusError{
			statusErr: statusErr{
				code:       http.StatusTooManyRequests,
				msg:        "chatgpt web image rate limit: " + strings.TrimSpace(status),
				retryAfter: retryAfter,
			},
			errorCode: "chatgpt_web_image_rate_limit",
		}}
	}
	if chatGPTWebImageQuotaTextEvidence(status) {
		return statusErr{
			code:           http.StatusTooManyRequests,
			msg:            "chatgpt web image quota exhausted: " + strings.TrimSpace(status),
			skipAuthResult: true,
		}
	}
	return newChatGPTWebImageSettleStatusError(
		chatGPTWebImageErrorUpstreamFailed,
		"chatgpt web image generation failed: "+strings.TrimSpace(status),
	)
}

func chatGPTWebImageModerationFailure(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "blocked", "content_filter", "moderation_blocked":
		return true
	default:
		return false
	}
}

func chatGPTWebAssetRetryDelay(err error, fallback time.Duration) (time.Duration, bool) {
	statusCode := statusCodeFromError(err)
	if statusCode != 0 && !chatGPTWebAssetSettleStatusRetryable(statusCode) {
		return 0, false
	}
	var retryAfter interface{ RetryAfter() *time.Duration }
	if errors.As(err, &retryAfter) {
		if delay := retryAfter.RetryAfter(); delay != nil && *delay >= 0 {
			return *delay, true
		}
	}
	if fallback < 0 {
		fallback = 0
	}
	return fallback, true
}

func chatGPTWebAssetSettleStatusRetryable(code int) bool {
	switch code {
	case http.StatusNotFound, http.StatusRequestTimeout, http.StatusConflict,
		http.StatusLocked, http.StatusTooEarly, http.StatusTooManyRequests:
		return true
	default:
		return code >= http.StatusInternalServerError
	}
}

func chatGPTWebFinalAssetError(err error) error {
	if err == nil {
		return statusErr{
			code:           http.StatusBadGateway,
			msg:            "chatgpt web image asset did not become available",
			skipAuthResult: true,
		}
	}
	var transportErr chatGPTWebAssetTransportError
	if errors.As(err, &transportErr) {
		transportErr.skipAuthResult = true
		transportErr.retryOtherAuth = false
		return transportErr
	}
	var httpErr chatGPTWebHTTPError
	if errors.As(err, &httpErr) {
		httpErr.statusErr.skipAuthResult = true
		httpErr.statusErr.retryOtherAuth = false
		return httpErr
	}
	var localErr statusErr
	if errors.As(err, &localErr) {
		localErr.skipAuthResult = true
		localErr.retryOtherAuth = false
		return localErr
	}
	diagnostic := helps.ClassifyChatGPTWebTransportDiagnostic(err, "/")
	diagnostic.Stage = "image_download"
	diagnostic.TargetHost = ""
	diagnostic.TargetPath = ""
	return chatGPTWebAssetTransportError{
		statusErr: statusErr{
			code:           http.StatusBadGateway,
			msg:            "chatgpt web image asset request failed",
			skipAuthResult: true,
		},
		cause:      sanitizeChatGPTWebAssetTransportCause(err),
		diagnostic: diagnostic,
	}
}

func chatGPTWebCommittedRequestError(ctx context.Context, err error) (committedError error) {
	if err == nil {
		return nil
	}
	defer func() {
		committedError = preserveChatGPTWebFailureStage(err, committedError)
	}()
	if ctx != nil && errors.Is(context.Cause(ctx), imagetasks.ErrCanceledByAdmin) {
		return normalizeChatGPTWebImageTaskCancellation(ctx, err)
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	var imageQuotaErr *chatGPTWebImageQuotaResultError
	if errors.As(err, &imageQuotaErr) {
		return &chatGPTWebImageQuotaResultError{cause: imageQuotaErr.cause, committed: true}
	}
	var imageRateLimitErr *chatGPTWebImageRateLimitResultError
	if errors.As(err, &imageRateLimitErr) {
		return &chatGPTWebImageRateLimitResultError{cause: imageRateLimitErr.cause, committed: true}
	}
	var moderationErr *helps.OpenAIImageModerationError
	if errors.As(err, &moderationErr) {
		return moderationErr
	}
	var settleErr chatGPTWebImageSettleError
	if errors.As(err, &settleErr) {
		settleErr.skipAuthResult = true
		settleErr.retryOtherAuth = false
		return settleErr
	}
	var settleStatusErr chatGPTWebImageSettleStatusError
	if errors.As(err, &settleStatusErr) {
		settleStatusErr.skipAuthResult = true
		settleStatusErr.retryOtherAuth = false
		return settleStatusErr
	}
	var noOutputErr *chatGPTWebImageNoOutputResultError
	if errors.As(err, &noOutputErr) && noOutputErr != nil {
		projected := *noOutputErr
		projected.skipAuthResult = true
		projected.retryOtherAuth = false
		return &projected
	}
	var transportErr chatGPTWebAssetTransportError
	if errors.As(err, &transportErr) {
		transportErr.skipAuthResult = true
		transportErr.retryOtherAuth = false
		return transportErr
	}
	var httpErr chatGPTWebHTTPError
	if errors.As(err, &httpErr) {
		httpErr.statusErr.skipAuthResult = !httpErr.uploadRateLimited
		httpErr.statusErr.retryOtherAuth = false
		httpErr.requestCommitted = true
		return httpErr
	}
	var localErr statusErr
	if errors.As(err, &localErr) {
		localErr.skipAuthResult = true
		localErr.retryOtherAuth = false
		return localErr
	}
	var limitErr *helps.ChatGPTWebResponseLimitError
	if errors.As(err, &limitErr) {
		return err
	}
	var memoryErr *chatGPTWebImageMemoryCapacityError
	if errors.As(err, &memoryErr) {
		return err
	}
	code := statusCodeFromError(err)
	if code == 0 {
		code = http.StatusBadGateway
	}
	return statusErr{
		code:           code,
		msg:            err.Error(),
		skipAuthResult: true,
	}
}

func chatGPTWebAssetNetworkError(ctx context.Context, action string, err error) error {
	if err == nil || statusCodeFromError(err) != 0 {
		return err
	}
	return newChatGPTWebAssetTransportError(ctx, action, err)
}

func newChatGPTWebAssetTransportError(ctx context.Context, action string, cause error) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	diagnostic := helps.ClassifyChatGPTWebTransportDiagnostic(cause, "/")
	diagnostic.TargetHost = ""
	diagnostic.TargetPath = ""
	if strings.HasPrefix(strings.TrimSpace(action), "download") {
		diagnostic.Stage = "image_download"
	} else {
		diagnostic.Stage = "file_upload"
	}
	return chatGPTWebAssetTransportError{
		statusErr: statusErr{
			code:           http.StatusBadGateway,
			msg:            "chatgpt web image asset " + strings.TrimSpace(action) + " failed",
			skipAuthResult: true,
			retryOtherAuth: true,
		},
		cause:      sanitizeChatGPTWebAssetTransportCause(cause),
		diagnostic: diagnostic,
	}
}

func sanitizeChatGPTWebAssetTransportCause(cause error) error {
	var urlError *url.Error
	if !errors.As(cause, &urlError) {
		return cause
	}
	return &url.Error{
		Op:  urlError.Op,
		URL: "<redacted>",
		Err: sanitizeChatGPTWebAssetTransportCause(urlError.Err),
	}
}

func newChatGPTWebAssetStatusError(code int, targetURL string, body []byte, headers fhttp.Header, stage string) chatGPTWebHTTPError {
	err := newChatGPTWebStatusError(code, chatGPTWebAssetErrorPath(targetURL), body, headers)
	err.statusErr.skipAuthResult = true
	err.statusErr.retryOtherAuth = chatGPTWebAssetStatusRetryable(code)
	err.diagnostic = helps.ClassifyChatGPTWebHTTPDiagnostic(code, targetURL, body, headers)
	err.diagnostic.Stage = stage
	return err
}

func chatGPTWebAssetErrorPath(rawURL string) string {
	parsed, errParse := url.Parse(strings.TrimSpace(rawURL))
	if errParse != nil || strings.TrimSpace(parsed.Path) == "" {
		return "/"
	}
	return parsed.EscapedPath()
}

func chatGPTWebAssetStatusRetryable(code int) bool {
	switch code {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound,
		http.StatusRequestTimeout, http.StatusConflict, http.StatusLocked,
		http.StatusTooEarly, http.StatusTooManyRequests:
		return true
	default:
		return code >= http.StatusInternalServerError
	}
}

func statusCodeFromError(err error) int {
	var status interface{ StatusCode() int }
	if errors.As(err, &status) && status != nil {
		return status.StatusCode()
	}
	return 0
}
