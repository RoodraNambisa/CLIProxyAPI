package chatgptweb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strings"

	fhttp "github.com/bogdanfinn/fhttp"
)

func ensureAuthError(err error, defaultState LifecycleState) *AuthError {
	if IsLoginInfrastructureError(err) {
		return newAuthError(computeUnavailable, defaultState, 0, false, false, "Sentinel computation is unavailable", err)
	}
	if authError, ok := AsAuthError(err); ok {
		return authError
	}
	return networkAuthError("authentication_network_error", defaultState, err)
}

func networkAuthError(code string, state LifecycleState, err error) *AuthError {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		message := "authentication acquisition was canceled"
		code = "acquisition_canceled"
		if errors.Is(err, context.DeadlineExceeded) {
			code = "acquisition_deadline_exceeded"
			message = "authentication acquisition deadline exceeded"
		}
		authError := newAuthError(code, state, 0, true, false, message, err)
		if requestError, ok := loginRequestErrorDetails(err); ok {
			authError.Status = requestError.status
			authError.StatusCode = requestError.status
			authError.FailureStage = requestError.stage
			authError.Attempts = requestError.attempts
		}
		return authError
	}
	if requestError, ok := loginRequestErrorDetails(err); ok {
		if requestError.cloudflare {
			authError := newAuthError(
				"cloudflare_challenge",
				state,
				requestError.status,
				true,
				false,
				"Cloudflare challenge blocked authentication",
				err,
			)
			authError.FailureStage = requestError.stage
			authError.Attempts = requestError.attempts
			if diagnostic := requestError.diagnostic; diagnostic != nil {
				authError.DiagnosticCode = diagnostic.DiagnosticCode
				authError.ResponseType = diagnostic.ResponseType
				authError.ContentType = diagnostic.ContentType
				authError.CFRay = diagnostic.CFRay
				authError.TargetHost = diagnostic.TargetHost
				authError.TargetPath = diagnostic.TargetPath
				authError.ResponseBytes = diagnostic.ResponseBytes
			}
			return authError
		}
		authError := newAuthError(code, state, requestError.status, true, false, "network request failed", err)
		authError.FailureStage = requestError.stage
		authError.Attempts = requestError.attempts
		return authError
	}
	return newAuthError(code, state, 0, true, false, "network request failed", err)
}

func loginFailureStage(code string) string {
	code = strings.ToLower(strings.TrimSpace(code))
	switch {
	case strings.HasPrefix(code, "authorize_continue"):
		return "authorize_continue"
	case strings.HasPrefix(code, "authorize_redirect"):
		return "authorize_redirect"
	case strings.HasPrefix(code, "authorize"):
		return "authorize"
	case strings.HasPrefix(code, "password"):
		return "password_verify"
	case strings.HasPrefix(code, "mfa"), strings.Contains(code, "totp"):
		return "mfa_verify"
	case strings.HasPrefix(code, "passkey_challenge"):
		return "passkey_challenge"
	case strings.HasPrefix(code, "passkey_credential"), strings.HasPrefix(code, "passkey_verification"):
		return "passkey_verify"
	case strings.HasPrefix(code, "passkey_session"):
		return "passkey_session"
	case strings.HasPrefix(code, "api798_email_otp"):
		return "email_otp_validate"
	case strings.HasPrefix(code, "api798"):
		return "api798_poll"
	case strings.HasPrefix(code, "login_method"), strings.HasPrefix(code, "password_missing"):
		return "login_method"
	case strings.HasPrefix(code, "token_exchange"), strings.HasPrefix(code, "token_response"):
		return "token_exchange"
	case strings.HasPrefix(code, "oauth_redirect"), strings.HasPrefix(code, "invalid_state"):
		return "oauth_redirect"
	case strings.HasPrefix(code, "sentinel"):
		return "sentinel"
	case strings.HasPrefix(code, "client_"), strings.HasPrefix(code, "cookie_"), strings.HasPrefix(code, "login_proxy"):
		return "client_initialization"
	default:
		return ""
	}
}

type apiEnvelope struct {
	ContinueURL string
	PageType    string
	Payload     map[string]any
}

func parseAPIEnvelope(payload []byte) apiEnvelope {
	var decoded map[string]any
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if err := decoder.Decode(&decoded); err != nil {
		return apiEnvelope{}
	}
	envelope := apiEnvelope{ContinueURL: stringValue(decoded["continue_url"])}
	if page, ok := decoded["page"].(map[string]any); ok {
		envelope.PageType = stringValue(page["type"])
		if payload, okPayload := page["payload"].(map[string]any); okPayload {
			envelope.Payload = payload
			if strings.TrimSpace(envelope.ContinueURL) == "" && normalizeCode(envelope.PageType) == "external_url" {
				envelope.ContinueURL = stringValue(payload["url"])
			}
		}
	}
	if envelope.Payload == nil {
		envelope.Payload = decoded
	} else {
		mergeMFAHints(envelope.Payload, decoded)
	}
	return envelope
}

func parseAuthorizationEnvelope(response *fhttp.Response, payload []byte) apiEnvelope {
	envelope := parseAPIEnvelope(payload)
	if challenge, ok := mfaChallengeFromURL(envelope.ContinueURL); ok {
		if envelope.Payload == nil {
			envelope.Payload = make(map[string]any)
		}
		mergeMFAHints(envelope.Payload, challenge.Payload)
		if strings.TrimSpace(envelope.PageType) == "" {
			envelope.PageType = challenge.PageType
		}
	}
	requestURL := responseRequestURL(response)
	if challenge, ok := mfaChallengeFromURL(requestURL); ok {
		if envelope.Payload == nil {
			envelope.Payload = challenge.Payload
		} else {
			mergeMFAHints(envelope.Payload, challenge.Payload)
		}
		if strings.TrimSpace(envelope.ContinueURL) == "" {
			if strings.TrimSpace(envelope.PageType) == "" {
				envelope.ContinueURL = challenge.ContinueURL
				envelope.PageType = challenge.PageType
			} else if isMFAChallenge(envelope.PageType, "") {
				envelope.ContinueURL = challenge.ContinueURL
			}
		}
		return envelope
	}
	if strings.TrimSpace(envelope.PageType) == "" && strings.TrimSpace(envelope.ContinueURL) == "" {
		parsedURL, err := url.Parse(requestURL)
		if err != nil {
			return envelope
		}
		if authError := classifyPageType(parsedURL.Path); authError != nil {
			envelope.PageType = parsedURL.Path
			envelope.ContinueURL = requestURL
		}
	}
	return envelope
}

func mergeMFAHints(target, source map[string]any) {
	if target == nil || source == nil {
		return
	}
	for _, key := range []string{
		"mfa_request_id", "mfaRequestId", "factor_id", "factorId", "factor_type", "factorType",
		"factors", "mfa_factors", "mfa_challenge_factors",
		"oai-client-auth-session", "client_auth_session", "auth_session",
	} {
		if _, exists := target[key]; exists {
			continue
		}
		if value, found := source[key]; found {
			target[key] = value
		}
	}
	factorType := firstNonEmptyString(stringValue(source["factor_type"]), stringValue(source["factorType"]), stringValue(source["type"]))
	if isMFAFactorType(factorType) {
		for _, key := range []string{"id", "type"} {
			if _, exists := target[key]; exists {
				continue
			}
			if value, found := source[key]; found {
				target[key] = value
			}
		}
	}
}

func isMFAFactorType(value string) bool {
	return normalizeMFAFactorType(value) != ""
}
