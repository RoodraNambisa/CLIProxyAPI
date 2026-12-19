package auth

import (
	"errors"
	"net/http"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/clienterror"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

func cloneError(err *Error) *Error {
	if err == nil {
		return nil
	}
	return &Error{
		Code:                err.Code,
		Message:             err.Message,
		Retryable:           err.Retryable,
		HTTPStatus:          err.HTTPStatus,
		Diagnostic:          err.Diagnostic.Clone(),
		requestScopedAction: err.requestScopedAction,
		modelCooldown:       err.modelCooldown,
	}
}

func executionResultError(auth *Auth, err error) *Error {
	if err == nil {
		return nil
	}
	result := &Error{
		Code:       executionResultErrorCode(err),
		Message:    err.Error(),
		HTTPStatus: statusCodeFromError(err),
	}
	result.Diagnostic = providerErrorDiagnostic(err)
	if result.Diagnostic != nil {
		if result.HTTPStatus == 0 {
			result.HTTPStatus = result.Diagnostic.HTTPStatus
		}
		result.Retryable = result.Diagnostic.Retryable
		enrichExecutionErrorDiagnostic(result.Diagnostic, auth)
	}
	return result
}

// NewProviderError converts a provider failure into the manager's safe error shape.
func NewProviderError(auth *Auth, err error) *Error {
	return executionResultError(auth, err)
}

func providerErrorDiagnostic(err error) *ErrorDiagnostic {
	if err == nil {
		return nil
	}
	type diagnosticProvider interface {
		AuthErrorDiagnostic() *ErrorDiagnostic
	}
	var provider diagnosticProvider
	if errors.As(err, &provider) && provider != nil {
		return provider.AuthErrorDiagnostic().Clone()
	}
	authError, ok := chatgptwebauth.AsAuthError(err)
	if !ok || authError == nil {
		return nil
	}
	code := chatgptwebauth.SafeDiagnosticCode(authError.DiagnosticCode)
	if code == "" {
		code = chatgptwebauth.SafeDiagnosticCode(authError.Code)
	}
	return &ErrorDiagnostic{
		Provider:              chatgptwebauth.Provider,
		Stage:                 strings.TrimSpace(authError.FailureStage),
		Code:                  code,
		ResponseType:          strings.TrimSpace(authError.ResponseType),
		ContentType:           strings.TrimSpace(authError.ContentType),
		CFRay:                 strings.TrimSpace(authError.CFRay),
		TargetHost:            strings.TrimSpace(authError.TargetHost),
		TargetPath:            strings.TrimSpace(authError.TargetPath),
		ResponseBytes:         authError.ResponseBytes,
		ResponseBody:          authError.ResponseBody,
		ResponseBodyTruncated: authError.ResponseBodyTruncated,
		Attempts:              authError.Attempts,
		HTTPStatus:            authError.StatusCode,
		Cloudflare:            authError.Cloudflare,
		Retryable:             authError.Retryable,
	}
}

func enrichExecutionErrorDiagnostic(diagnostic *ErrorDiagnostic, auth *Auth) {
	if diagnostic == nil || auth == nil {
		return
	}
	if diagnostic.Provider == "" {
		diagnostic.Provider = executorKeyFromAuth(auth)
	}
	diagnostic.AuthIndex = auth.EnsureIndex()
	if !strings.EqualFold(diagnostic.Provider, chatgptwebauth.Provider) || len(auth.Metadata) == 0 {
		return
	}
	credential, errCredential := chatgptwebauth.ParseCredential(auth.Metadata)
	if errCredential != nil || credential == nil {
		return
	}
	chatgptwebauth.ResolveCredentialPersona(credential, auth.ID)
	browserEnvironment := chatgptwebauth.ResolveCredentialBrowserEnvironment(credential, auth.ID)
	if diagnostic.Persona == "" {
		diagnostic.Persona = strings.TrimSpace(credential.Persona.Profile)
	}
	if diagnostic.CatalogVersion == "" {
		diagnostic.CatalogVersion = strings.TrimSpace(credential.Persona.CatalogVersion)
	}
	if diagnostic.CatalogID == "" {
		diagnostic.CatalogID = strings.TrimSpace(credential.Persona.CatalogID)
	}
	if diagnostic.TransportPersonaID == "" {
		diagnostic.TransportPersonaID = strings.TrimSpace(credential.Persona.CatalogID)
	}
	if diagnostic.BrowserEnvironmentID == "" {
		diagnostic.BrowserEnvironmentID = strings.TrimSpace(browserEnvironment.CatalogID)
	}
	if diagnostic.TLSProfile == "" {
		diagnostic.TLSProfile = strings.TrimSpace(credential.Persona.Profile)
	}
	if diagnostic.Platform == "" {
		diagnostic.Platform = strings.TrimSpace(credential.Persona.Platform)
	}
	if diagnostic.UAMajor == "" {
		diagnostic.UAMajor = userAgentMajorVersion(credential.Persona.UserAgent)
	}
}

func userAgentMajorVersion(userAgent string) string {
	for _, marker := range []string{"Chrome/", "CriOS/", "Firefox/", "Version/"} {
		index := strings.Index(userAgent, marker)
		if index < 0 {
			continue
		}
		version := userAgent[index+len(marker):]
		if end := strings.IndexAny(version, ". ;)"); end >= 0 {
			version = version[:end]
		}
		return strings.TrimSpace(version)
	}
	return ""
}

func statusCodeFromError(err error) int {
	if err == nil {
		return 0
	}
	type statusCoder interface {
		StatusCode() int
	}
	var sc statusCoder
	if errors.As(err, &sc) && sc != nil {
		return sc.StatusCode()
	}
	return 0
}

func isUnauthorizedError(err error) bool {
	if err == nil {
		return false
	}
	if statusCodeFromError(err) == http.StatusUnauthorized {
		return true
	}
	raw := strings.ToLower(err.Error())
	return strings.Contains(raw, "status 401") || strings.Contains(raw, "401 unauthorized")
}

func isChatGPTWebAuthenticationRecoveryError(err error) bool {
	if isUnauthorizedError(err) {
		return true
	}
	if statusCodeFromError(err) != http.StatusForbidden || clienterror.IsCloudflareSignatureBlock(http.StatusForbidden, err) {
		return false
	}
	var lifecycleProvider interface {
		ChatGPTWebLifecycleError() *chatgptwebauth.AuthError
	}
	return errors.As(err, &lifecycleProvider) && lifecycleProvider != nil && lifecycleProvider.ChatGPTWebLifecycleError() != nil
}

func retryAfterFromError(err error) *time.Duration {
	if err == nil {
		return nil
	}
	type retryAfterProvider interface {
		RetryAfter() *time.Duration
	}
	var rap retryAfterProvider
	if !errors.As(err, &rap) || rap == nil {
		return nil
	}
	retryAfter := rap.RetryAfter()
	if retryAfter == nil {
		return nil
	}
	return new(*retryAfter)
}

func skipAuthResultForError(err error) bool {
	if err == nil {
		return false
	}
	type skipAuthResultError interface {
		SkipAuthResult() bool
	}
	var target skipAuthResultError
	return errors.As(err, &target) && target.SkipAuthResult()
}

func persistAuthUpdateForError(err error) bool {
	if err == nil {
		return false
	}
	type persistAuthUpdateError interface {
		PersistAuthUpdateOnError() bool
	}
	var target persistAuthUpdateError
	return errors.As(err, &target) && target.PersistAuthUpdateOnError()
}

func retryOtherAuthForError(err error) bool {
	if err == nil {
		return false
	}
	type retryOtherAuthError interface {
		RetryOtherAuth() bool
	}
	var target retryOtherAuthError
	return errors.As(err, &target) && target.RetryOtherAuth()
}

func statusCodeFromResult(err *Error) int {
	if err == nil {
		return 0
	}
	return err.StatusCode()
}

func isModelSupportErrorMessage(message string) bool {
	lower := strings.ToLower(strings.TrimSpace(message))
	if lower == "" {
		return false
	}
	patterns := [...]string{
		"model_not_supported",
		"requested model is not supported",
		"requested model is unsupported",
		"requested model is unavailable",
		"model is not supported",
		"model not supported",
		"unsupported model",
		"model unavailable",
		"not available for your plan",
		"not available for your account",
	}
	for _, pattern := range patterns {
		if strings.Contains(lower, pattern) {
			return true
		}
	}
	return false
}

func isModelSupportError(err error) bool {
	if err == nil {
		return false
	}
	if IsModelNotFoundError(err) {
		return true
	}
	status := statusCodeFromError(err)
	if status != http.StatusBadRequest && status != http.StatusUnprocessableEntity {
		return false
	}
	return isModelSupportErrorMessage(err.Error())
}

func isInvalidGrantErrorMessage(message string) bool {
	return strings.Contains(strings.ToLower(message), "invalid_grant")
}

func isInvalidGrantError(err error) bool {
	if err == nil {
		return false
	}
	status := statusCodeFromError(err)
	if status != http.StatusBadRequest && status != http.StatusUnauthorized {
		return false
	}
	return isInvalidGrantErrorMessage(err.Error())
}

func isInvalidGrantResultError(err *Error) bool {
	if err == nil {
		return false
	}
	status := statusCodeFromResult(err)
	if status != http.StatusBadRequest && status != http.StatusUnauthorized {
		return false
	}
	return isInvalidGrantErrorMessage(err.Code) || isInvalidGrantErrorMessage(err.Message)
}

func disableAuthForInvalidGrant(auth *Auth, resultErr *Error, now time.Time) {
	if auth == nil {
		return
	}
	auth.Disabled = true
	auth.Status = StatusDisabled
	auth.StatusMessage = "invalid_grant"
	auth.Unavailable = true
	auth.LastError = cloneError(resultErr)
	auth.NextRetryAfter = time.Time{}
	auth.CooldownScope = ""
	auth.Quota = QuotaState{}
	auth.UpdatedAt = now
	if auth.Metadata == nil {
		auth.Metadata = make(map[string]any)
	}
	auth.Metadata["disabled"] = true
}

func isModelSupportResultError(err *Error) bool {
	if err == nil {
		return false
	}
	if IsModelNotFoundError(err) {
		return true
	}
	status := statusCodeFromResult(err)
	if status != http.StatusBadRequest && status != http.StatusUnprocessableEntity {
		return false
	}
	return isModelSupportErrorMessage(err.Message)
}

func isRequestScopedNotFoundMessage(message string) bool {
	if message == "" {
		return false
	}
	lower := strings.ToLower(message)
	return strings.Contains(lower, "item with id") &&
		strings.Contains(lower, "not found") &&
		strings.Contains(lower, "items are not persisted when `store` is set to false")
}

func isRequestScopedNotFoundResultError(err *Error) bool {
	if err == nil || statusCodeFromResult(err) != http.StatusNotFound {
		return false
	}
	return isRequestScopedNotFoundMessage(err.Message)
}

// isRequestInvalidErrorWithConfig returns true if the error represents a client
// request error that should not be retried. Built-in request-shape failures are
// preserved, and custom non-retryable error rules can add stable upstream errors.
func isRequestInvalidErrorWithConfig(err error, cfg *internalconfig.Config) bool {
	return isRequestInvalidErrorWithRules(err, nonRetryableErrorRulesForConfig(cfg))
}

func isRequestInvalidErrorWithRules(err error, rules []internalconfig.NonRetryableErrorRule) bool {
	if err == nil {
		return false
	}
	if cliproxyexecutor.IsResponseGuardError(err) {
		return !retryOtherAuthForError(err)
	}
	if isRequestScopedStopError(err) {
		return true
	}
	authResultErr := err
	var unauthorized *chatGPTWebUnauthorizedRequestError
	if errors.As(err, &unauthorized) && unauthorized != nil {
		if unauthorized.StatusCode() != http.StatusUnauthorized {
			return true
		}
		// SkipAuthResult on the recovery wrapper only defers credential state
		// mutation. It must not turn a replayable 401 into a request-wide stop.
		authResultErr = unauthorized.cause
	}
	var committed interface{ RequestCommitted() bool }
	if errors.As(err, &committed) && committed.RequestCommitted() {
		return true
	}
	if skipAuthResultForError(authResultErr) && !retryOtherAuthForError(authResultErr) {
		return true
	}
	if isInvalidGrantError(err) {
		return false
	}
	if isModelSupportError(err) {
		return false
	}
	if isKnownRequestFault(err) {
		return true
	}
	status := statusCodeFromError(err)
	switch status {
	case http.StatusBadRequest:
		if strings.Contains(strings.ToLower(err.Error()), "invalid_request_error") {
			return true
		}
	case http.StatusNotFound:
		return isRequestScopedNotFoundMessage(err.Error())
	case http.StatusUnprocessableEntity:
		return true
	}
	return matchesNonRetryableErrorRules(err, status, rules)
}

func matchesNonRetryableErrorRules(err error, statusCode int, rules []internalconfig.NonRetryableErrorRule) bool {
	if err == nil {
		return false
	}
	if len(rules) == 0 {
		return false
	}
	fields := nonRetryableErrorFieldsFromError(err)
	for _, rule := range rules {
		if rule.StatusCode != 0 && rule.StatusCode != statusCode {
			continue
		}
		if rule.Type != "" && !strings.EqualFold(rule.Type, fields.errType) {
			continue
		}
		if rule.Code != "" && !strings.EqualFold(rule.Code, fields.code) {
			continue
		}
		if rule.MessageContains != "" {
			needle := strings.ToLower(strings.TrimSpace(rule.MessageContains))
			if needle == "" {
				continue
			}
			if !strings.Contains(fields.messageLower, needle) && !strings.Contains(fields.rawLower, needle) {
				continue
			}
		}
		return true
	}
	return false
}

func nonRetryableErrorRulesForConfig(cfg *internalconfig.Config) []internalconfig.NonRetryableErrorRule {
	if cfg == nil || cfg.NonRetryableErrors == nil {
		return internalconfig.DefaultNonRetryableErrorRules()
	}
	return cfg.NonRetryableErrors
}

type nonRetryableErrorFields struct {
	errType      string
	code         string
	messageLower string
	rawLower     string
}

func nonRetryableErrorFieldsFromError(err error) nonRetryableErrorFields {
	raw := ""
	if err != nil {
		raw = strings.TrimSpace(err.Error())
	}
	payload := raw
	if idx := strings.Index(payload, "{"); idx >= 0 {
		payload = payload[idx:]
	}
	errType := strings.TrimSpace(gjson.Get(payload, "error.type").String())
	if errType == "" {
		errType = strings.TrimSpace(gjson.Get(payload, "type").String())
	}
	code := strings.TrimSpace(gjson.Get(payload, "error.code").String())
	if code == "" {
		code = strings.TrimSpace(gjson.Get(payload, "code").String())
	}
	message := strings.TrimSpace(gjson.Get(payload, "error.message").String())
	if message == "" {
		message = strings.TrimSpace(gjson.Get(payload, "message").String())
	}
	if message == "" {
		message = raw
	}
	return nonRetryableErrorFields{
		errType:      strings.ToLower(errType),
		code:         strings.ToLower(code),
		messageLower: strings.ToLower(message),
		rawLower:     strings.ToLower(raw),
	}
}
