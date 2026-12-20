package chatgptweb

import (
	"context"
	"net/http"
	"net/url"
	"strings"

	fhttp "github.com/bogdanfinn/fhttp"
)

func mfaRequestID(payload map[string]any) string {
	if payload == nil {
		return ""
	}
	requestID := firstNonEmptyString(stringValue(payload["mfa_request_id"]), stringValue(payload["mfaRequestId"]))
	if requestID != "" {
		return requestID
	}
	for _, key := range []string{"oai-client-auth-session", "client_auth_session", "auth_session"} {
		if session, ok := payload[key].(map[string]any); ok {
			if requestID = mfaRequestID(session); requestID != "" {
				return requestID
			}
		}
	}
	return ""
}

func isEmailOTPChallenge(pageType, continueURL string) bool {
	normalizedPage := normalizeCode(pageType)
	normalizedURL := strings.ToLower(strings.TrimSpace(continueURL))
	return (strings.Contains(normalizedPage, "email") &&
		(strings.Contains(normalizedPage, "otp") || strings.Contains(normalizedPage, "verification") || strings.Contains(normalizedPage, "code"))) ||
		strings.Contains(normalizedPage, "passwordless") || strings.Contains(normalizedURL, "/email-verification")
}

func (service *Service) verifyTOTPChallenge(ctx context.Context, client *Client, credential *Credential, deviceID string, challenge apiEnvelope) (apiEnvelope, error) {
	factorID, requestID := selectMFAFactor(challenge.Payload, "totp")
	if factorID == "" {
		return apiEnvelope{}, unsupportedMFAError(challenge.Payload)
	}
	if strings.TrimSpace(credential.TOTPSecret) == "" {
		return apiEnvelope{}, newAuthError("totp_required", LifecycleInteractionRequired, 0, false, true, "authentication requires a TOTP secret", nil)
	}
	code, err := GenerateTOTP(credential.TOTPSecret, service.options.Now())
	if err != nil {
		return apiEnvelope{}, newAuthError("invalid_totp_secret", LifecycleReauthRequired, 0, false, true, "TOTP secret is invalid", err)
	}
	body := map[string]any{
		"id":   factorID,
		"type": "totp",
		"code": code,
	}
	if requestID != "" {
		body["mfa_request_id"] = requestID
	}
	referer := resolveURL(service.options.AuthBaseURL, challenge.ContinueURL)
	if strings.TrimSpace(challenge.ContinueURL) == "" {
		referer = service.options.AuthBaseURL + "/mfa-challenge/" + url.PathEscape(factorID)
	}
	targetURL := service.options.AuthBaseURL + "/api/accounts/mfa/verify"
	var response *fhttp.Response
	var payload []byte
	for redirects := 0; ; redirects++ {
		response, payload, err = client.DoJSONOnce(ctx, false, http.MethodPost,
			targetURL, service.mfaHeaders(deviceID, referer), body)
		if err != nil {
			return apiEnvelope{}, networkAuthError("mfa_verify_network_error", LifecycleLoginPending, err)
		}
		if response.StatusCode < http.StatusMultipleChoices || response.StatusCode >= http.StatusBadRequest {
			break
		}
		location := strings.TrimSpace(response.Header.Get("Location"))
		if location == "" {
			break
		}
		nextURL := resolveURL(targetURL, location)
		if response.StatusCode != http.StatusTemporaryRedirect && response.StatusCode != http.StatusPermanentRedirect {
			return apiEnvelope{ContinueURL: nextURL}, nil
		}
		if authError := validateOAuthContinuationOrigin(nextURL, service.options.AuthBaseURL); authError != nil {
			return apiEnvelope{ContinueURL: nextURL}, nil
		}
		if redirects >= 9 {
			return apiEnvelope{}, newAuthError("oauth_redirect_limit", LifecycleLoginPending, response.StatusCode, true, false, "MFA redirect limit exceeded", nil)
		}
		referer = targetURL
		targetURL = nextURL
	}
	if authError := classifyHTTPResponse("mfa_verify", response.StatusCode, payload, LifecycleLoginPending); authError != nil {
		return apiEnvelope{}, authError
	}
	if authError := classifyPermanentAccountPayload(payload); authError != nil {
		return apiEnvelope{}, authError
	}
	verified := parseAuthorizationEnvelope(response, payload)
	if isMFAChallenge(verified.PageType, verified.ContinueURL) {
		return apiEnvelope{}, newAuthError("invalid_totp", LifecycleReauthRequired, response.StatusCode, false, true, "TOTP was rejected", nil)
	}
	if authError := classifyPageType(verified.PageType); authError != nil {
		return apiEnvelope{}, authError
	}
	return verified, nil
}

func (service *Service) mfaHeaders(deviceID, referer string) map[string]string {
	return map[string]string{
		"accept":         "application/json",
		"content-type":   "application/json",
		"oai-device-id":  deviceID,
		"origin":         service.options.AuthBaseURL,
		"referer":        referer,
		"sec-fetch-dest": "empty",
		"sec-fetch-mode": "cors",
		"sec-fetch-site": "same-origin",
	}
}

func isMFAChallenge(pageType, continueURL string) bool {
	normalizedPage := normalizeCode(pageType)
	normalizedURL := strings.ToLower(strings.TrimSpace(continueURL))
	return normalizedPage == "mfa_challenge" || strings.Contains(normalizedPage, "totp") || strings.Contains(normalizedURL, "/mfa")
}

func mfaChallengeFromURL(rawURL string) (apiEnvelope, bool) {
	parsedURL, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return apiEnvelope{}, false
	}
	path := strings.Trim(parsedURL.EscapedPath(), "/")
	parts := strings.Split(path, "/")
	if len(parts) != 2 || !strings.EqualFold(parts[0], "mfa-challenge") {
		return apiEnvelope{}, false
	}
	factorID, err := url.PathUnescape(parts[1])
	if err != nil || strings.TrimSpace(factorID) == "" {
		return apiEnvelope{}, false
	}
	query := parsedURL.Query()
	factorType := firstNonEmptyString(query.Get("factor_type"), query.Get("factorType"), query.Get("type"))
	factorType = normalizeMFAFactorType(factorType)
	if factorType == "" {
		factorType = mfaFactorTypeFromID(factorID)
	}
	payload := map[string]any{
		"factor_id":   factorID,
		"factor_type": factorType,
	}
	if requestID := strings.TrimSpace(query.Get("mfa_request_id")); requestID != "" {
		payload["mfa_request_id"] = requestID
	}
	return apiEnvelope{
		ContinueURL: rawURL,
		PageType:    "mfa_challenge",
		Payload:     payload,
	}, true
}

func mfaFactorTypeFromID(factorID string) string {
	return normalizeMFAFactorType(factorID)
}

func normalizeMFAFactorType(value string) string {
	normalized := normalizeCode(value)
	switch {
	case normalized == "email":
		return "email"
	case normalized == "email_otp" || strings.HasPrefix(normalized, "email_otp_"):
		return "email"
	case normalized == "sms":
		return "sms"
	case normalized == "sms_otp" || strings.HasPrefix(normalized, "sms_otp_"):
		return "sms"
	case normalized == "phone":
		return "phone"
	case normalized == "phone_otp" || strings.HasPrefix(normalized, "phone_otp_"):
		return "phone"
	case normalized == "passkey" || strings.HasPrefix(normalized, "passkey_"):
		return "passkey"
	case normalized == "webauthn" || strings.HasPrefix(normalized, "webauthn_"):
		return "webauthn"
	case normalized == "totp" || strings.HasPrefix(normalized, "totp_") ||
		normalized == "authenticator" || strings.HasPrefix(normalized, "authenticator_"):
		return "totp"
	default:
		return ""
	}
}

func isPasswordChallenge(pageType, continueURL string) bool {
	normalizedPage := normalizeCode(pageType)
	normalizedURL := strings.ToLower(strings.TrimSpace(continueURL))
	return normalizedPage == "password" || normalizedPage == "login_password" ||
		strings.Contains(normalizedURL, "/log-in/password") || strings.Contains(normalizedURL, "/password-page")
}

func selectMFAFactor(payload map[string]any, factorType string) (string, string) {
	wanted := normalizeMFAFactorType(factorType)
	if payload == nil || wanted == "" {
		return "", ""
	}
	candidates := []map[string]any{payload}
	for _, key := range []string{"oai-client-auth-session", "client_auth_session", "auth_session"} {
		if session, ok := payload[key].(map[string]any); ok {
			candidates = append(candidates, session)
		}
	}
	fallbackFactorID := ""
	fallbackRequestID := ""
	for _, candidate := range candidates {
		candidateRequestID := firstNonEmptyString(stringValue(candidate["mfa_request_id"]), stringValue(candidate["mfaRequestId"]))
		for _, factorListKey := range []string{"factors", "mfa_factors", "mfa_challenge_factors"} {
			factors, ok := candidate[factorListKey].([]any)
			if !ok {
				continue
			}
			for _, item := range factors {
				factor, okFactor := item.(map[string]any)
				if !okFactor {
					continue
				}
				actualType := normalizeMFAFactorType(firstNonEmptyString(stringValue(factor["factor_type"]), stringValue(factor["type"])))
				if actualType != wanted {
					continue
				}
				factorID := firstNonEmptyString(stringValue(factor["id"]), stringValue(factor["factor_id"]), stringValue(factor["factorId"]))
				if factorID == "" {
					continue
				}
				requestID := ""
				if metadata, okMetadata := factor["metadata"].(map[string]any); okMetadata {
					requestID = firstNonEmptyString(stringValue(metadata["mfa_request_id"]), stringValue(metadata["mfaRequestId"]), stringValue(factor["mfa_request_id"]), stringValue(factor["mfaRequestId"]), candidateRequestID)
				} else {
					requestID = firstNonEmptyString(stringValue(factor["mfa_request_id"]), stringValue(factor["mfaRequestId"]), candidateRequestID)
				}
				if requestID != "" {
					return strings.TrimSpace(factorID), strings.TrimSpace(requestID)
				}
				if fallbackFactorID == "" {
					fallbackFactorID = factorID
					fallbackRequestID = requestID
				}
			}
		}
		topType := normalizeMFAFactorType(firstNonEmptyString(stringValue(candidate["factor_type"]), stringValue(candidate["factorType"]), stringValue(candidate["type"])))
		if topType == wanted {
			factorID := firstNonEmptyString(stringValue(candidate["factor_id"]), stringValue(candidate["factorId"]), stringValue(candidate["id"]))
			if factorID != "" {
				if candidateRequestID != "" {
					return strings.TrimSpace(factorID), strings.TrimSpace(candidateRequestID)
				}
				if fallbackFactorID == "" {
					fallbackFactorID = factorID
					fallbackRequestID = candidateRequestID
				}
			}
		}
	}
	return strings.TrimSpace(fallbackFactorID), strings.TrimSpace(fallbackRequestID)
}

func unsupportedMFAError(payload map[string]any) *AuthError {
	for _, factorType := range []string{"email", "sms", "phone", "passkey", "webauthn"} {
		if factorID, _ := selectMFAFactor(payload, factorType); factorID != "" {
			code := factorType + "_otp_required"
			if factorType == "sms" || factorType == "phone" {
				code = "sms_otp_required"
			} else if factorType == "passkey" || factorType == "webauthn" {
				code = "passkey_required"
			}
			return newAuthError(code, LifecycleInteractionRequired, 0, false, true, "authentication requires user interaction", nil)
		}
	}
	return newAuthError("totp_factor_missing", LifecycleInteractionRequired, 0, false, true, "MFA challenge did not provide a TOTP factor", nil)
}

func firstNonEmptyString(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}
