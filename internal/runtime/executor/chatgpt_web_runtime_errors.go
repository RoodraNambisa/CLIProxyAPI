package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/clienterror"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
)

type chatGPTWebHTTPError struct {
	statusErr
	headers                    http.Header
	path                       string
	lifecycleError             *chatgptwebauth.AuthError
	cloudflareSignatureBlock   bool
	turnstileFinalizeRejection bool
	sentinelFinalizeRejection  bool
	libraryStorageRejected     bool
	libraryUploadBytes         int64
	uploadRateLimited          bool
	requestCommitted           bool
	diagnostic                 *cliproxyauth.ErrorDiagnostic
}

func (e chatGPTWebHTTPError) RequestCommitted() bool { return e.requestCommitted }

// Keep only the classification when the non-JSON body is redacted.
func (e chatGPTWebHTTPError) IsCloudflareSignatureBlock() bool { return e.cloudflareSignatureBlock }

func (e chatGPTWebHTTPError) ExecutionResultErrorCode() string {
	if e.uploadRateLimited {
		return "chatgpt_web_upload_rate_limit"
	}
	return ""
}

type chatGPTWebDiagnosticError struct {
	cause      error
	diagnostic *cliproxyauth.ErrorDiagnostic
}

func (e chatGPTWebDiagnosticError) Error() string {
	if e.cause == nil {
		return "chatgpt web upstream request failed"
	}
	return e.cause.Error()
}

func (e chatGPTWebDiagnosticError) Unwrap() error { return e.cause }

func (e chatGPTWebDiagnosticError) AuthErrorDiagnostic() *cliproxyauth.ErrorDiagnostic {
	return e.diagnostic.Clone()
}

func chatGPTWebTransportDiagnosticError(err error, path string) error {
	if err == nil {
		return nil
	}
	type diagnosticProvider interface {
		AuthErrorDiagnostic() *cliproxyauth.ErrorDiagnostic
	}
	var existing diagnosticProvider
	if errors.As(err, &existing) && existing != nil {
		return err
	}
	return chatGPTWebDiagnosticError{
		cause:      err,
		diagnostic: helps.ClassifyChatGPTWebTransportDiagnostic(err, path),
	}
}

// AuthErrorDiagnostic returns a redacted diagnostic safe for management views.
func (e chatGPTWebHTTPError) AuthErrorDiagnostic() *cliproxyauth.ErrorDiagnostic {
	return e.diagnostic.Clone()
}

func (e chatGPTWebHTTPError) Headers() http.Header {
	if len(e.headers) == 0 {
		return nil
	}
	return e.headers.Clone()
}

// ChatGPTWebRequestPath identifies the upstream stage that returned the error.
func (e chatGPTWebHTTPError) ChatGPTWebRequestPath() string {
	return e.path
}

// ChatGPTWebLifecycleError returns a structured lifecycle transition carried by
// the upstream response.
func (e chatGPTWebHTTPError) ChatGPTWebLifecycleError() *chatgptwebauth.AuthError {
	if e.lifecycleError == nil {
		return nil
	}
	result := *e.lifecycleError
	return &result
}

func newChatGPTWebStatusError(code int, path string, body []byte, headers fhttp.Header) chatGPTWebHTTPError {
	signatureBlock := code == http.StatusForbidden && clienterror.IsCloudflareSignatureBlockText(string(body))
	sanitizedBody := chatGPTWebStatusErrorBody(path, body)
	lifecycleError := chatgptwebauth.ClassifyPermanentAccountResponse(code, body)
	if lifecycleError == nil {
		lifecycleError = chatgptwebauth.ClassifyRevokedAccessTokenResponse(code, body)
	}
	turnstileFinalizeRejection := false
	sentinelFinalizeRejection := false
	if path == "/backend-api/sentinel/chat-requirements/finalize" &&
		(code == http.StatusBadRequest || code == http.StatusForbidden) {
		lowerBody := bytes.ToLower(body)
		turnstileFinalizeRejection = bytes.Contains(lowerBody, []byte("turnstile"))
		sentinelFinalizeRejection = turnstileFinalizeRejection ||
			bytes.Contains(lowerBody, []byte("sentinel")) ||
			bytes.Contains(lowerBody, []byte("session observer")) ||
			bytes.Contains(lowerBody, []byte("so_token")) ||
			bytes.Contains(lowerBody, []byte("so-token"))
	}
	err := chatGPTWebHTTPError{
		statusErr:                  statusErr{code: code, msg: strings.TrimSpace(string(sanitizedBody))},
		path:                       path,
		lifecycleError:             lifecycleError,
		cloudflareSignatureBlock:   signatureBlock,
		turnstileFinalizeRejection: turnstileFinalizeRejection,
		sentinelFinalizeRejection:  sentinelFinalizeRejection,
		diagnostic:                 helps.ClassifyChatGPTWebHTTPDiagnostic(code, path, body, headers),
		libraryStorageRejected:     (path == "/backend-api/files" || path == "/backend-api/files/process_upload_stream" || strings.HasSuffix(path, "/uploaded")) && chatgptwebauth.LibraryStorageRejection(body),
	}
	switch code {
	case http.StatusBadRequest, http.StatusNotFound, http.StatusMethodNotAllowed,
		http.StatusConflict, http.StatusRequestEntityTooLarge,
		http.StatusUnsupportedMediaType, http.StatusUnprocessableEntity:
		err.statusErr.skipAuthResult = true
	}
	if lifecycleError != nil {
		err.statusErr.skipAuthResult = true
		err.statusErr.retryOtherAuth = true
	} else {
		if signatureBlock || (code == http.StatusForbidden && chatGPTWebRequestScopedForbidden(path, body)) {
			err.statusErr.skipAuthResult = true
			err.statusErr.retryOtherAuth = false
		}
		if sentinelFinalizeRejection {
			err.statusErr.skipAuthResult = true
			err.statusErr.retryOtherAuth = false
		}
	}
	if code == http.StatusNotFound {
		err.statusErr.retryOtherAuth = true
	}
	retryAfter := ""
	if headers != nil {
		retryAfter = headers.Get("Retry-After")
	}
	if strings.TrimSpace(retryAfter) != "" {
		err.statusErr.retryAfter = parseXAIRetryAfterHeader(retryAfter, time.Now())
		err.headers = http.Header{"Retry-After": []string{retryAfter}}
	}
	limited, delay := helps.ChatGPTWebUploadRateLimit(code, path, body)
	err.uploadRateLimited = limited
	if err.statusErr.retryAfter == nil {
		if delay != nil {
			err.statusErr.retryAfter = delay
			err.headers = err.statusErr.Headers()
		}
	}
	return err
}

func newChatGPTWebChallengeResponseError(status int, path string, body []byte, headers fhttp.Header) error {
	if status < http.StatusOK || status >= http.StatusMultipleChoices {
		return nil
	}
	diagnostic := helps.ClassifyChatGPTWebHTTPDiagnostic(status, path, body, headers)
	if diagnostic == nil || !diagnostic.Cloudflare {
		return nil
	}
	err := newChatGPTWebStatusError(http.StatusBadGateway, path, body, headers)
	err.statusErr.msg = "chatgpt web upstream returned a Cloudflare challenge"
	err.statusErr.skipAuthResult = true
	err.statusErr.retryOtherAuth = true
	err.diagnostic = diagnostic
	return err
}

func logChatGPTWebSafeDiagnostic(ctx context.Context, auth *cliproxyauth.Auth, err error) {
	if err == nil {
		return
	}
	type diagnosticProvider interface {
		AuthErrorDiagnostic() *cliproxyauth.ErrorDiagnostic
	}
	var provider diagnosticProvider
	if !errors.As(err, &provider) || provider == nil {
		return
	}
	diagnostic := provider.AuthErrorDiagnostic()
	if diagnostic == nil {
		return
	}
	if auth != nil {
		diagnostic.AuthIndex = auth.EnsureIndex()
		if credential, errCredential := chatgptwebauth.ParseCredential(auth.Metadata); errCredential == nil && credential != nil {
			chatgptwebauth.ResolveCredentialPersona(credential, auth.ID)
			browserEnvironment := chatgptwebauth.ResolveCredentialBrowserEnvironment(credential, auth.ID)
			diagnostic.Persona = strings.TrimSpace(credential.Persona.Profile)
			diagnostic.CatalogVersion = strings.TrimSpace(credential.Persona.CatalogVersion)
			diagnostic.CatalogID = strings.TrimSpace(credential.Persona.CatalogID)
			diagnostic.TransportPersonaID = strings.TrimSpace(credential.Persona.CatalogID)
			diagnostic.BrowserEnvironmentID = strings.TrimSpace(browserEnvironment.CatalogID)
			diagnostic.TLSProfile = strings.TrimSpace(credential.Persona.Profile)
			diagnostic.Platform = strings.TrimSpace(credential.Persona.Platform)
			diagnostic.UAMajor = chatGPTWebUserAgentMajor(credential.Persona.UserAgent)
		}
	}
	fields := helps.ChatGPTWebDiagnosticLogFields(diagnostic)
	logging.SetRequestUpstreamDiagnostic(ctx, diagnostic.AuthIndex, log.Fields(fields))
	helps.LogWithRequestID(ctx).WithFields(log.Fields(fields)).Warn("chatgpt web upstream request failed")
}

func chatGPTWebUserAgentMajor(userAgent string) string {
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

func chatGPTWebRequestScopedForbidden(path string, body []byte) bool {
	classifications := chatGPTWebStructuredErrorClassifications(body)
	for _, classification := range classifications {
		switch classification {
		case "access_denied", "account_restricted", "account_suspended", "account_inactive",
			"account_unavailable", "insufficient_quota", "permission_error", "unauthorized":
			return false
		}
	}
	if strings.HasPrefix(path, "/backend-api/sentinel/") || path == "/sentinel/sdk.js" {
		return true
	}
	if chatGPTWebSentinelConversationRejection(path, body) {
		return true
	}
	for _, classification := range classifications {
		switch classification {
		case "bad_request", "content_policy_violation", "invalid_prompt", "invalid_request",
			"invalid_request_error", "invalid_value", "moderation_blocked", "unsupported_parameter",
			"unsupported_value", "validation_error":
			return true
		}
	}
	return false
}

func chatGPTWebSentinelConversationRejection(path string, body []byte) bool {
	if path != "/backend-api/conversation" && path != "/backend-api/f/conversation" {
		return false
	}
	for _, classification := range chatGPTWebStructuredErrorClassifications(body) {
		if chatGPTWebSentinelErrorClassification(classification) {
			return true
		}
	}
	return false
}

func chatGPTWebStructuredErrorClassifications(body []byte) []string {
	paths := [...]string{
		"error",
		"error.code",
		"error.type",
		"code",
		"type",
		"detail.code",
		"detail.type",
		"page.payload.code",
		"page.payload.type",
		"page.payload.error",
		"page.payload.error.code",
		"page.payload.error.type",
	}
	values := make([]string, 0, len(paths))
	seen := make(map[string]struct{}, len(paths))
	for _, path := range paths {
		result := gjson.GetBytes(body, path)
		if result.Type != gjson.String {
			continue
		}
		normalized := normalizeChatGPTWebErrorClassification(result.String())
		if normalized == "" {
			continue
		}
		if _, ok := seen[normalized]; ok {
			continue
		}
		seen[normalized] = struct{}{}
		values = append(values, normalized)
	}
	return values
}

func normalizeChatGPTWebErrorClassification(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	value = strings.NewReplacer("-", "_", " ", "_", ".", "_").Replace(value)
	return strings.Trim(value, "_")
}

func chatGPTWebSentinelErrorClassification(value string) bool {
	switch value {
	case "chat_requirements", "chat_requirements_failed", "invalid_proof_token",
		"invalid_so_token", "proof_token", "session_observer", "session_observer_failed",
		"so_token", "turnstile", "turnstile_required":
		return true
	}
	return strings.HasPrefix(value, "sentinel_") ||
		strings.HasPrefix(value, "invalid_sentinel_") ||
		strings.HasPrefix(value, "turnstile_") ||
		strings.HasPrefix(value, "invalid_turnstile_")
}

func chatGPTWebLocalProtocolError(code int, message string) statusErr {
	return statusErr{
		code:           code,
		msg:            strings.TrimSpace(message),
		skipAuthResult: true,
	}
}

func chatGPTWebTurnstileProtocolError(message string) statusErr {
	payload, err := json.Marshal(map[string]any{
		"error": map[string]any{
			"message": strings.TrimSpace(message),
			"type":    "upstream_protocol_error",
			"code":    "turnstile_required",
		},
	})
	if err != nil {
		return chatGPTWebLocalProtocolError(http.StatusBadGateway, message)
	}
	return chatGPTWebLocalProtocolError(http.StatusBadGateway, string(payload))
}

func cloneChatGPTWebHeaders(headers fhttp.Header) http.Header {
	if headers == nil {
		return nil
	}
	cloned := make(http.Header, len(headers))
	for key, values := range headers {
		if strings.HasPrefix(key, ":") ||
			strings.EqualFold(key, "Set-Cookie") ||
			strings.EqualFold(key, "Set-Cookie2") {
			continue
		}
		cloned[key] = append([]string(nil), values...)
	}
	return cloned
}

func chatGPTWebResponseLogHeaders(headers fhttp.Header) http.Header {
	cloned := cloneChatGPTWebHeaders(headers)
	if cloned == nil {
		return nil
	}
	cloned.Del("Cookie")
	cloned.Del("Set-Cookie")
	cloned.Del("Set-Cookie2")
	if cloned.Get("Location") != "" {
		cloned.Set("Location", "<redacted-location>")
	}
	return cloned
}

func requiredJSONFlag(root map[string]any, key, field string) bool {
	value, _ := root[key].(map[string]any)
	required, _ := value[field].(bool)
	return required
}

func normalizeChatGPTWebThinkingEffort(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "low", "medium", "high":
		return strings.ToLower(strings.TrimSpace(value))
	case "xhigh", "extended":
		return "extended"
	default:
		return ""
	}
}

func chatGPTWebClientContext() map[string]any {
	return map[string]any{
		"is_dark_mode":      false,
		"time_since_loaded": 120,
		"page_height":       900,
		"page_width":        1400,
		"pixel_ratio":       2,
		"screen_height":     1440,
		"screen_width":      2560,
		"app_name":          "chatgpt.com",
	}
}

func chatGPTWebRequestUsesSearch(prepared *chatGPTWebPreparedRequest) bool {
	return prepared != nil && (prepared.request.WebSearch || chatGPTWebSearchAlias(prepared.routeModel))
}

func chatGPTWebSearchAlias(model string) bool {
	model = strings.ToLower(strings.TrimSpace(model))
	return strings.HasPrefix(model, "gpt-4o-search-preview") ||
		strings.HasPrefix(model, "gpt-4o-mini-search-preview") ||
		strings.HasPrefix(model, "gpt-5-search-api")
}

func chatGPTWebOriginalRequestUsesSearch(payload []byte) bool {
	if len(payload) == 0 {
		return false
	}
	return gjson.GetBytes(payload, "web_search_options").Exists()
}
