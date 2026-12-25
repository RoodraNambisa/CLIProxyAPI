package chatgptweb

import (
	"encoding/json"
	"mime"
	"net/url"
	"strings"
	"unicode/utf8"

	http "github.com/bogdanfinn/fhttp"
)

const passkeyDiagnosticResponseBodyMaxBytes = 4096

func classifyPasskeyVerificationResponse(status int, payload []byte, pendingState LifecycleState) *AuthError {
	classified := classifyHTTPResponse("passkey_verify", status, payload, pendingState)
	if classified == nil {
		return passkeyProtocolStatusError(
			"passkey_verify",
			"passkey_verification_failed",
			"Passkey verification returned an unexpected response",
			status,
		)
	}
	if classified.State == LifecycleDead || classified.State == LifecycleInteractionRequired {
		return classified
	}
	if classified.Retryable {
		classified.Code = "passkey_verification_failed"
		classified.Message = "Passkey verification service is temporarily unavailable"
		return classified
	}
	code, message := responseError(payload)
	normalized := strings.ToLower(code + " " + message)
	resultCode := "passkey_verification_failed"
	if strings.Contains(normalized, "not_allowed") || strings.Contains(normalized, "not allowed") || strings.Contains(normalized, "credential") {
		resultCode = "passkey_credential_not_allowed"
	}
	authError := passkeyCredentialError(resultCode, "Passkey credential was rejected", nil)
	authError.Status = status
	authError.StatusCode = status
	authError.FailureStage = "passkey_verify"
	return authError
}

func attachPasskeyHTTPDiagnostic(authError *AuthError, response *http.Response, payload []byte, fallbackURL string) *AuthError {
	if authError == nil {
		return nil
	}
	authError.ResponseBytes = int64(len(payload))
	if code, _ := responseError(payload); code != "" {
		authError.DiagnosticCode = SafeDiagnosticCode(code)
	}
	if authError.DiagnosticCode == "" {
		authError.DiagnosticCode = SafeDiagnosticCode(authError.Code)
	}
	if json.Valid(payload) {
		authError.ResponseType = "json"
	} else if len(payload) == 0 {
		authError.ResponseType = "empty"
	} else if utf8.Valid(payload) {
		authError.ResponseType = "text"
	} else {
		authError.ResponseType = "binary"
	}
	rawURL := strings.TrimSpace(fallbackURL)
	if response != nil {
		if response.StatusCode > 0 {
			authError.Status = response.StatusCode
			authError.StatusCode = response.StatusCode
		}
		if response.Header != nil {
			authError.ContentType = safePasskeyDiagnosticContentType(response.Header.Get("Content-Type"))
			authError.CFRay = safePasskeyDiagnosticToken(response.Header.Get("cf-ray"), 128)
		}
		if response.Request != nil && response.Request.URL != nil {
			rawURL = response.Request.URL.String()
		}
		authError.Cloudflare = isCloudflareChallenge(response, payload)
	}
	if authError.ResponseType == "text" && authError.ContentType == "text/html" {
		authError.ResponseType = "html"
	}
	authError.ResponseBody, authError.ResponseBodyTruncated = boundedPasskeyDiagnosticResponseBody(payload, authError.ResponseType)
	authError.TargetHost, authError.TargetPath = safePasskeyDiagnosticTarget(rawURL)
	return authError
}

func boundedPasskeyDiagnosticResponseBody(payload []byte, responseType string) (string, bool) {
	if len(payload) == 0 || responseType == "binary" {
		return "", false
	}
	value := strings.ToValidUTF8(string(payload), "\uFFFD")
	if len(value) <= passkeyDiagnosticResponseBodyMaxBytes {
		return value, false
	}
	value = value[:passkeyDiagnosticResponseBodyMaxBytes]
	for len(value) > 0 && !utf8.ValidString(value) {
		value = value[:len(value)-1]
	}
	return value, true
}

func safePasskeyDiagnosticContentType(value string) string {
	mediaType, _, errParse := mime.ParseMediaType(strings.TrimSpace(value))
	if errParse != nil {
		mediaType = strings.TrimSpace(strings.SplitN(value, ";", 2)[0])
	}
	return safePasskeyDiagnosticToken(strings.ToLower(mediaType), 128)
}

func safePasskeyDiagnosticToken(value string, limit int) string {
	value = strings.TrimSpace(value)
	if limit > 0 && len(value) > limit {
		value = value[:limit]
	}
	for _, character := range value {
		if character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' ||
			character >= '0' && character <= '9' || strings.ContainsRune("._-/", character) {
			continue
		}
		return ""
	}
	return value
}

func safePasskeyDiagnosticTarget(rawURL string) (string, string) {
	parsed, errParse := url.Parse(strings.TrimSpace(rawURL))
	if errParse != nil || parsed == nil {
		return "", ""
	}
	host := strings.ToLower(strings.TrimSpace(parsed.Hostname()))
	if host != "auth.openai.com" && host != "chatgpt.com" {
		return "", ""
	}
	path := parsed.EscapedPath()
	if path == "" {
		path = "/"
	}
	if len(path) > 128 {
		path = path[:128]
	}
	return host, path
}

func classifyPasskeyChallengeResponse(status int, payload []byte, pendingState LifecycleState) *AuthError {
	return classifyPasskeyProtocolResponse(
		"passkey_challenge",
		"passkey_challenge_unavailable",
		"Passkey challenge could not be acquired",
		status,
		payload,
		pendingState,
	)
}

func classifyPasskeyProtocolResponse(stage, code, message string, status int, payload []byte, defaultState LifecycleState) *AuthError {
	if status == http.StatusOK {
		return nil
	}
	classified := classifyHTTPResponse(stage, status, payload, defaultState)
	if classified == nil {
		return passkeyProtocolStatusError(stage, code, message, status)
	}
	if classified.State == LifecycleDead || classified.State == LifecycleInteractionRequired {
		return classified
	}
	if classified.Retryable {
		classified.Code = code
		classified.Message = message
		return classified
	}
	authError := passkeyCredentialError(code, message, nil)
	authError.Status = status
	authError.StatusCode = status
	authError.FailureStage = stage
	return authError
}

func passkeyProtocolStatusError(stage, code, message string, status int) *AuthError {
	authError := passkeyCredentialError(code, message, nil)
	authError.Status = status
	authError.StatusCode = status
	authError.FailureStage = stage
	return authError
}
