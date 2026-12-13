package codex

import (
	"errors"
	"strings"
)

// RefreshOutcomeUnknownCode is stable across transport errors, restarts and
// manager error conversion.
const RefreshOutcomeUnknownCode = "refresh_outcome_unknown"

// RefreshOutcomeUnknownError signals that the grant must not be submitted
// again. Do not unwrap a raw cause: HTTP errors can include URLs, credentials
// and context.Canceled, which the scheduler would treat as a harmless abort.
type RefreshOutcomeUnknownError struct {
	Stage string
}

func (e *RefreshOutcomeUnknownError) Error() string {
	return RefreshOutcomeUnknownCode + ": " + safeRefreshStage(e.Stage) + " (recover the latest credentials or sign in again)"
}

func (*RefreshOutcomeUnknownError) ExecutionResultErrorCode() string {
	return RefreshOutcomeUnknownCode
}

// RefreshOutcomeUnknown also recognizes the safe string retained by the auth
// manager after it converts a provider error to its own error type.
func RefreshOutcomeUnknown(err error) bool {
	if err == nil {
		return false
	}
	var unknown *RefreshOutcomeUnknownError
	return errors.As(err, &unknown) || err.Error() == RefreshOutcomeUnknownCode || strings.HasPrefix(err.Error(), RefreshOutcomeUnknownCode+":")
}

// RefreshPreSendError is the only failure for which a new attempt is safe.
type RefreshPreSendError struct {
	Stage string
}

func (e *RefreshPreSendError) Error() string {
	return "token refresh failed before send: " + safeRefreshStage(e.Stage)
}

func (*RefreshPreSendError) ExecutionResultErrorCode() string { return "refresh_pre_send" }

// IsRefreshPreSendError reports whether the token endpoint could not have
// received the grant. An uncertain journal operation overrides this evidence.
func IsRefreshPreSendError(err error) bool {
	var preSend *RefreshPreSendError
	return errors.As(err, &preSend) && !RefreshOutcomeUnknown(err)
}

// RefreshRejectedError carries an allowlisted code and optional endpoint
// status. Do not implement StatusCode: this is not an inference response.
type RefreshRejectedError struct {
	Code       string
	HTTPStatus int
}

// RejectionStatus returns only statuses accepted by the token response parser.
// Older receipts have no known status.
func (e *RefreshRejectedError) RejectionStatus() int {
	switch e.HTTPStatus {
	case 400, 401, 403:
		return e.HTTPStatus
	}
	return 0
}

func (e *RefreshRejectedError) Error() string {
	return "token refresh rejected: " + e.ExecutionResultErrorCode()
}

func (e *RefreshRejectedError) ExecutionResultErrorCode() string {
	if code := refreshRejectionCode(e.Code); code != "" {
		return code
	}
	return "refresh_rejected"
}

// RefreshFailureStage returns a diagnostic suitable for a management response.
func RefreshFailureStage(err error) string {
	var unknown *RefreshOutcomeUnknownError
	var preSend *RefreshPreSendError
	var rejected *RefreshRejectedError
	switch {
	case errors.As(err, &unknown):
		return safeRefreshStage(unknown.Stage)
	case errors.As(err, &preSend):
		return safeRefreshStage(preSend.Stage)
	case errors.As(err, &rejected):
		return "response-status"
	}
	return ""
}

func safeRefreshStage(stage string) string {
	switch stage {
	case "request-create", "connect", "write-zero", "transport", "response-read", "response-status", "response-decode",
		"claim", "claim-probe", "claim-release", "claim-released", "pending", "receipt-read", "receipt-write",
		"receipt-encode", "receipt-decode", "receipt-chain-limit", "receipt-cycle", "receipt-expired", "identity":
		return stage
	}
	return "unknown"
}

func refreshRejectionCode(code string) string {
	switch code = strings.ToLower(strings.TrimSpace(code)); code {
	case "invalid_grant", "invalid_client", "refresh_token_reused", "refresh_token_expired", "refresh_token_invalidated", "refresh_token_revoked", "token_revoked":
		return code
	}
	return ""
}
