package management

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxypool"
)

func classifyChatGPTWebManagementError(err error) (category, message string, status int, lifecycle string) {
	if err == nil {
		return "", "", http.StatusOK, ""
	}
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled", "login canceled", http.StatusRequestTimeout, ""
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout", "login timed out", http.StatusGatewayTimeout, ""
	case errors.Is(err, errChatGPTWebCredentialLookup):
		return "credential_lookup_failed", "unable to inspect existing credentials", http.StatusServiceUnavailable, ""
	}
	var unavailable *proxypool.UnavailableError
	if errors.As(err, &unavailable) {
		return "proxy_unavailable", "no proxy node is currently available", http.StatusServiceUnavailable, ""
	}
	if authError, ok := chatgptwebauth.AsAuthError(err); ok {
		category = safeChatGPTWebErrorCategory(authError.Code)
		message = safeChatGPTWebErrorMessage(category)
		status = chatGPTWebManagementAuthStatus(authError, category)
		state := authError.State
		if state == "" {
			state = authError.LifecycleState
		}
		return category, message, status, string(chatgptwebauth.SafeLifecycleState(string(state)))
	}
	var coded interface{ ChatGPTWebErrorCode() string }
	if errors.As(err, &coded) {
		category = safeChatGPTWebErrorCategory(coded.ChatGPTWebErrorCode())
		status = http.StatusUnprocessableEntity
		switch category {
		case "source_auth_missing", "source_auth_disabled", "source_auth_replaced", "source_auth_changed", "source_identity_changed", "source_identity_mismatch":
			status = http.StatusConflict
		case "source_refresh_unavailable":
			status = http.StatusServiceUnavailable
		}
		return category, safeChatGPTWebErrorMessage(category), status, string(chatgptwebauth.LifecycleReauthRequired)
	}
	return "login_failed", "chatgpt web login failed", http.StatusBadGateway, ""
}

func chatGPTWebManagementAuthStatus(authError *chatgptwebauth.AuthError, category string) int {
	if authError == nil {
		return http.StatusBadGateway
	}
	if authError.Retryable {
		if authError.StatusCode == http.StatusTooManyRequests {
			return http.StatusTooManyRequests
		}
		return http.StatusServiceUnavailable
	}
	switch category {
	case "account_deleted", "account_deactivated":
		return http.StatusGone
	case "email_otp_required",
		"password_reset_required",
		"sms_otp_required",
		"passkey_required",
		"browser_confirmation_required",
		"turnstile_required",
		"arkose_required",
		"interaction_required",
		"access_denied":
		return http.StatusConflict
	case "invalid_password",
		"incorrect_code",
		"invalid_totp",
		"invalid_totp_secret",
		"totp_required",
		"totp_factor_missing",
		"missing_credentials",
		"authorization_completion_required",
		"refresh_token_missing",
		"access_token_missing",
		"invalid_grant",
		"app_session_terminated",
		"credential_invalid":
		return http.StatusUnprocessableEntity
	}
	status := authError.StatusCode
	if status < 400 || status > 599 {
		return http.StatusUnprocessableEntity
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return http.StatusUnprocessableEntity
	}
	if status == http.StatusNotFound || status >= http.StatusInternalServerError {
		return http.StatusBadGateway
	}
	return status
}

func safeChatGPTWebErrorCategory(value string) string {
	normalized := strings.ToLower(strings.TrimSpace(value))
	switch normalized {
	case "rate_limited", "credential_cooldown":
		return normalized
	}
	safe := chatgptwebauth.SafeLifecycleReason(normalized)
	if safe == "" {
		return "authentication_failed"
	}
	return safe
}

func safeChatGPTWebErrorMessage(category string) string {
	switch category {
	case "not_found":
		return "upstream resource was not found"
	case "permission_denied":
		return "upstream permission was denied"
	case "access_restricted":
		return "upstream access is restricted"
	case "upstream_error":
		return "upstream service failed"
	case "request_rejected":
		return "upstream request was rejected"
	case "request_failed":
		return "request failed"
	case "network_timeout":
		return "network request timed out"
	case "request_canceled":
		return "request was canceled"
	case "dns_error", "tls_error", "proxy_error", "network_error":
		return "network request failed"
	case "account_deleted":
		return "account is deleted"
	case "account_deactivated":
		return "account is deactivated"
	case "invalid_password":
		return "password was rejected"
	case "password_reset_required":
		return "upstream requires a password reset; the current password cannot complete login"
	case "incorrect_code":
		return "authenticator verification code was rejected"
	case "invalid_totp", "invalid_totp_secret":
		return "TOTP verification failed"
	case "totp_required":
		return "a TOTP secret is required"
	case "email_otp_required", "sms_otp_required", "passkey_required", "browser_confirmation_required", "interaction_required", "access_denied":
		return "additional user verification is required"
	case "rate_limited":
		return "credential was rate limited"
	case "credential_cooldown":
		return "credential is cooling down"
	case "cloudflare_challenge":
		return "Cloudflare challenge blocked authentication"
	case "login_proxy_invalid":
		return "login proxy configuration is invalid"
	case "advanced_security_credential_invalid":
		return "advanced account security credential is invalid"
	case "advanced_security_state_persist_failed":
		return "advanced account security state could not be saved"
	case "advanced_security_challenge_unavailable":
		return "advanced account security challenge is unavailable"
	case "advanced_security_credential_not_allowed":
		return "advanced account security credential is not allowed"
	case "advanced_security_assertion_invalid":
		return "advanced account security assertion is invalid"
	case "advanced_security_verification_failed":
		return "advanced account security verification failed"
	case "advanced_security_finalize_failed":
		return "advanced account security login could not be finalized"
	default:
		return "chatgpt web authentication failed"
	}
}

var errChatGPTWebLoginTaskInputTooLarge = errors.New("chatgpt web login file is too large")

func readChatGPTWebLoginTaskInput(c *gin.Context) ([]chatGPTWebLoginInput, error) {
	if c == nil || c.Request == nil {
		return nil, errors.New("request is unavailable")
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, chatGPTWebLoginTaskMaxBodyBytes)
	mediaType, _, errMediaType := mime.ParseMediaType(c.GetHeader("Content-Type"))
	if errMediaType != nil && strings.TrimSpace(c.GetHeader("Content-Type")) != "" {
		return nil, errors.New("invalid content type")
	}

	requestedName := strings.TrimSpace(c.Query("name"))
	var data []byte
	var errRead error
	if mediaType == "multipart/form-data" {
		file, _, errFile := c.Request.FormFile("file")
		if errFile != nil {
			var maxBytesError *http.MaxBytesError
			if errors.As(errFile, &maxBytesError) {
				return nil, errFile
			}
			return nil, errors.New("file is required")
		}
		data, errRead = readLimitedChatGPTWebLoginInput(file)
		if errClose := file.Close(); errRead == nil && errClose != nil {
			errRead = errClose
		}
		formName := strings.TrimSpace(c.PostForm("name"))
		if requestedName != "" && formName != "" && requestedName != formName {
			return nil, errors.New("custom credential name is ambiguous")
		}
		if formName != "" {
			requestedName = formName
		}
	} else {
		data, errRead = readLimitedChatGPTWebLoginInput(c.Request.Body)
	}
	if errRead != nil {
		return nil, errRead
	}
	inputs, errParse := parseChatGPTWebLoginInputs(data)
	if errParse != nil {
		return nil, errParse
	}
	targetName, errName := normalizeChatGPTWebCredentialTargetName(requestedName)
	if errName != nil {
		return nil, errName
	}
	if targetName != "" {
		if len(inputs) != 1 {
			return nil, errors.New("custom credential name requires exactly one account")
		}
		inputs[0].TargetName = targetName
	}
	return inputs, nil
}

func readLimitedChatGPTWebLoginInput(reader io.Reader) ([]byte, error) {
	data, errRead := io.ReadAll(io.LimitReader(reader, chatGPTWebLoginTaskMaxBodyBytes+1))
	if errRead != nil {
		return nil, errRead
	}
	if len(data) > chatGPTWebLoginTaskMaxBodyBytes {
		return nil, errChatGPTWebLoginTaskInputTooLarge
	}
	return data, nil
}

func parseChatGPTWebLoginInputs(data []byte) ([]chatGPTWebLoginInput, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, errors.New("login file is empty")
	}
	if bytes.IndexByte(data, 0) >= 0 {
		return nil, errors.New("login file contains invalid data")
	}
	inputs := make([]chatGPTWebLoginInput, 0, chatGPTWebLoginTaskMaxAccounts)
	seen := make(map[string]int, chatGPTWebLoginTaskMaxAccounts)
	const delimiter = "---"
	for lineNumber := 1; len(data) > 0; lineNumber++ {
		rawLine := data
		if lineEnd := bytes.IndexByte(data, '\n'); lineEnd >= 0 {
			rawLine = data[:lineEnd]
			data = data[lineEnd+1:]
		} else {
			data = nil
		}
		rawLine = bytes.TrimSuffix(rawLine, []byte{'\r'})
		if len(bytes.TrimSpace(rawLine)) == 0 {
			continue
		}
		if len(rawLine) > chatGPTWebLoginTaskMaxLineBytes {
			return nil, fmt.Errorf("line %d is too long", lineNumber)
		}
		line := string(rawLine)
		first := strings.Index(line, delimiter)
		last := strings.LastIndex(line, delimiter)
		if first <= 0 || last <= first {
			return nil, fmt.Errorf("line %d must use email---password---totp_secret", lineNumber)
		}
		email := strings.Clone(strings.TrimSpace(line[:first]))
		password := line[first+len(delimiter) : last]
		totpSecret := strings.TrimSpace(line[last+len(delimiter):])
		if email == "" || strings.TrimSpace(password) == "" {
			return nil, fmt.Errorf("line %d has an empty email or password", lineNumber)
		}
		key := normalizeChatGPTWebLoginEmail(email)
		if previous := seen[key]; previous > 0 {
			return nil, fmt.Errorf("line %d duplicates email from line %d", lineNumber, previous)
		}
		if len(inputs) >= chatGPTWebLoginTaskMaxAccounts {
			return nil, fmt.Errorf("login file exceeds %d accounts", chatGPTWebLoginTaskMaxAccounts)
		}
		seen[key] = lineNumber
		inputs = append(inputs, chatGPTWebLoginInput{
			Line:       lineNumber,
			Email:      email,
			Password:   password,
			TOTPSecret: totpSecret,
		})
	}
	if len(inputs) == 0 {
		return nil, errors.New("login file contains no accounts")
	}
	return inputs, nil
}
