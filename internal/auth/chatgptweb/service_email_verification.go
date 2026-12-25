package chatgptweb

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
)

func (v *verificationClient) ensureAPI798EmailOTPChallenge(
	ctx context.Context,
	client *Client,
	mailbox *api798MailboxSession,
	envelope apiEnvelope,
	referer string,
	issuedAt time.Time,
	pendingState LifecycleState,
) (time.Time, bool, *AuthError) {
	if isEmailOTPChallenge(envelope.PageType, envelope.ContinueURL) {
		return issuedAt, true, nil
	}
	if !shouldStartAPI798EmailOTP(envelope.PageType, envelope.ContinueURL) {
		return issuedAt, false, nil
	}
	if mailbox == nil {
		return issuedAt, false, api798AuthError("api798_url_missing", http.StatusBadRequest, false, true, "api798_poll", nil)
	}
	if authError := mailbox.prepare(ctx); authError != nil {
		return issuedAt, false, authError
	}
	referer = v.api798ChallengeReferer(envelope, referer)
	headers := authorizationNavigationHeaders(referer)
	issuedAt = v.now().Add(-api798MailClockSkew)
	response, payload, errRequest := client.DoFollow(
		ctx,
		http.MethodGet,
		v.authURL+"/api/accounts/email-otp/send",
		headers,
		nil,
	)
	if errRequest != nil {
		authError := networkAuthError("api798_email_otp_network_error", pendingState, errRequest)
		authError.FailureStage = "email_otp_send"
		return issuedAt, false, authError
	}
	statusCode := responseStatusCode(response)
	if authError := classifyPermanentAccountPayload(payload); authError != nil {
		return issuedAt, false, authError
	}
	if authError := classifyAPI798EmailOTPActivationResponse("email_otp_send", statusCode, payload, pendingState); authError != nil {
		return issuedAt, false, authError
	}

	response, payload, errRequest = client.DoFollow(
		ctx,
		http.MethodGet,
		v.authURL+"/email-verification",
		headers,
		nil,
	)
	if errRequest != nil {
		authError := networkAuthError("api798_email_otp_network_error", pendingState, errRequest)
		authError.FailureStage = "email_otp_page"
		return issuedAt, false, authError
	}
	statusCode = responseStatusCode(response)
	if authError := classifyPermanentAccountPayload(payload); authError != nil {
		return issuedAt, false, authError
	}
	if authError := classifyAPI798EmailOTPActivationResponse("email_otp_page", statusCode, payload, pendingState); authError != nil {
		return issuedAt, false, authError
	}
	return issuedAt, true, nil
}

func classifyAPI798EmailOTPActivationResponse(stage string, status int, payload []byte, pendingState LifecycleState) *AuthError {
	authError := classifyHTTPResponse(stage, status, payload, pendingState)
	if authError == nil {
		return nil
	}
	if authError.State == LifecycleDead {
		return authError
	}
	if isConfirmedAPI798EmailOTPUnavailable(status, payload) {
		return api798AuthError("api798_email_otp_unavailable", status, false, true, stage, nil)
	}
	if status >= http.StatusBadRequest && status < http.StatusInternalServerError && authError.State == pendingState {
		retryable := *authError
		retryable.Retryable = true
		retryable.Terminal = false
		retryable.Message = "email OTP challenge is temporarily unavailable"
		return &retryable
	}
	return authError
}

func isConfirmedAPI798EmailOTPUnavailable(status int, payload []byte) bool {
	switch status {
	case http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusGone:
		return true
	}
	normalized := strings.ToLower(strings.TrimSpace(string(payload)))
	if normalized == "" {
		return false
	}
	for _, marker := range []string{
		"email_otp_unavailable",
		"email_otp_not_available",
		"email_otp_not_supported",
		"email_otp_disabled",
		"email otp unavailable",
		"email otp not available",
		"email otp not supported",
		"email otp disabled",
	} {
		if strings.Contains(normalized, marker) {
			return true
		}
	}
	return normalized == "unavailable" || normalized == "unsupported"
}

func (v *verificationClient) api798ChallengeReferer(envelope apiEnvelope, fallback string) string {
	for _, candidate := range []string{envelope.ContinueURL, fallback} {
		if strings.TrimSpace(candidate) == "" {
			continue
		}
		candidate = resolveURL(v.authURL, candidate)
		if validateOAuthContinuationOrigin(candidate, v.authURL) != nil {
			continue
		}
		return candidate
	}
	return v.authURL + "/log-in"
}

func shouldStartAPI798EmailOTP(pageType, continueURL string) bool {
	if isPasswordChallenge(pageType, continueURL) {
		return true
	}
	normalizedPage := normalizeCode(pageType)
	normalizedURL := strings.ToLower(strings.TrimSpace(continueURL))
	return strings.Contains(normalizedPage, "passkey") || strings.Contains(normalizedPage, "webauthn") ||
		strings.Contains(normalizedURL, "/passkey") || strings.Contains(normalizedURL, "/webauthn")
}

func authorizationNavigationHeaders(referer string) map[string]string {
	return map[string]string{
		"accept":                    "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
		"cache-control":             "no-cache",
		"pragma":                    "no-cache",
		"referer":                   strings.TrimSpace(referer),
		"sec-fetch-dest":            "document",
		"sec-fetch-mode":            "navigate",
		"sec-fetch-site":            "same-origin",
		"sec-fetch-user":            "?1",
		"upgrade-insecure-requests": "1",
	}
}

func responseStatusCode(response *fhttp.Response) int {
	if response == nil {
		return 0
	}
	return response.StatusCode
}

func (f *authorizationFlow) completeAPI798EmailOTPAttempt(
	ctx context.Context, a *loginAuthorization, issuedAt time.Time, attemptsRemaining int) (string, *AuthError) {
	client, sentinel, beginObserver := a.client, a.sentinel, a.beginObserver
	mailbox, deviceID, pendingState, expectedState := a.mailbox, a.deviceID, a.pending, a.state
	if mailbox == nil {
		return "", api798AuthError("api798_url_missing", http.StatusBadRequest, false, true, "api798_poll", nil)
	}
	verificationCode, authError := mailbox.waitForCode(ctx, issuedAt)
	if authError != nil {
		return "", authError
	}
	sentinelHeaders, errSentinel := sentinel.Headers(ctx, "email_otp_validate", beginObserver)
	if errSentinel != nil {
		return "", ensureAuthError(errSentinel, pendingState)
	}
	headers := authHeaders(f.protocol.authURL, deviceID, f.protocol.authURL+"/email-verification", sentinelHeaders.Token)
	if sentinelHeaders.SOToken != "" {
		headers["openai-sentinel-so-token"] = sentinelHeaders.SOToken
	}
	response, payload, errRequest := client.DoJSONOnce(
		ctx,
		false,
		http.MethodPost,
		f.protocol.authURL+"/api/accounts/email-otp/validate",
		headers,
		map[string]string{"code": verificationCode},
	)
	if errRequest != nil {
		authError := networkAuthError("api798_email_otp_network_error", pendingState, errRequest)
		authError.FailureStage = "email_otp_validate"
		return "", authError
	}
	response, payload, authorizationCode, errRedirect := f.protocol.followAuthorizationRedirects(
		ctx, client, response, payload, expectedState, pendingState,
	)
	if errRedirect != nil {
		return "", ensureAuthError(errRedirect, pendingState)
	}
	if authorizationCode != "" {
		return authorizationCode, nil
	}
	if authError := classifyPermanentAccountPayload(payload); authError != nil {
		return "", authError
	}
	statusCode := 0
	if response != nil {
		statusCode = response.StatusCode
	}
	envelope := parseAuthorizationEnvelope(response, payload)
	if isRejectedAPI798EmailOTP(statusCode, payload, envelope) {
		if attemptsRemaining > 1 {
			if authError = mailbox.prepare(ctx); authError != nil {
				return "", authError
			}
			resentAt := f.checks.now().Add(-api798MailClockSkew)
			if authError = f.checks.resendAPI798EmailOTP(ctx, client, deviceID, pendingState); authError != nil {
				return "", authError
			}
			return f.completeAPI798EmailOTPAttempt(ctx, a, resentAt, attemptsRemaining-1)
		}
		authError := api798AuthError("api798_email_otp_rejected", statusCode, true, false, "email_otp_validate", nil)
		return "", authError
	}
	if authError := classifyHTTPResponse("email_otp_validate", statusCode, payload, pendingState); authError != nil {
		authError.FailureStage = "email_otp_validate"
		return "", authError
	}
	if code, matched, callbackError := parseOAuthCallback(responseRequestURL(response), f.protocol.redirectURL, expectedState); matched {
		if callbackError != nil {
			return "", callbackError
		}
		return code, nil
	}
	if envelope.ContinueURL == "" {
		authError := api798AuthError("api798_email_otp_rejected", statusCode, false, true, "email_otp_validate", nil)
		return "", authError
	}
	code, errFollow := f.protocol.followOAuthCode(ctx, client, envelope.ContinueURL, expectedState, pendingState)
	if errFollow != nil {
		return "", ensureAuthError(errFollow, pendingState)
	}
	return code, nil
}

func (v *verificationClient) resendAPI798EmailOTP(ctx context.Context, client *Client, deviceID string, pendingState LifecycleState) *AuthError {
	response, payload, errRequest := client.DoJSONOnce(
		ctx,
		false,
		http.MethodPost,
		v.authURL+"/api/accounts/email-otp/resend",
		authHeaders(v.authURL, deviceID, v.authURL+"/email-verification", ""),
		map[string]any{},
	)
	if errRequest != nil {
		authError := networkAuthError("api798_email_otp_network_error", pendingState, errRequest)
		authError.FailureStage = "email_otp_resend"
		return authError
	}
	statusCode := 0
	if response != nil {
		statusCode = response.StatusCode
	}
	if authError := classifyHTTPResponse("email_otp_resend", statusCode, payload, pendingState); authError != nil {
		authError.FailureStage = "email_otp_resend"
		return authError
	}
	return nil
}

func isRejectedAPI798EmailOTP(statusCode int, payload []byte, envelope apiEnvelope) bool {
	if isAPI798OTPChallengeResponse(statusCode) && isEmailOTPChallenge(envelope.PageType, envelope.ContinueURL) {
		return true
	}
	return isRejectedAPI798OTPStatus(statusCode, payload)
}

func (v *verificationClient) verifyAPI798MFAEmailChallenge(
	ctx context.Context,
	client *Client,
	mailbox *api798MailboxSession,
	deviceID string,
	challenge apiEnvelope,
	pendingState LifecycleState,
) (apiEnvelope, error) {
	if mailbox == nil {
		return apiEnvelope{}, api798AuthError("api798_url_missing", http.StatusBadRequest, false, true, "api798_poll", nil)
	}
	factorID, requestID := selectMFAFactor(challenge.Payload, "email")
	if factorID == "" {
		factorID = "email-otp"
		requestID = mfaRequestID(challenge.Payload)
	}
	for attempt := 1; attempt <= DefaultAPI798OTPAttempts; attempt++ {
		if authError := mailbox.prepare(ctx); authError != nil {
			return apiEnvelope{}, authError
		}
		issuedAt := v.now().Add(-api798MailClockSkew)
		if authError := v.issueAPI798MFAEmailChallenge(
			ctx, client, deviceID, challenge, factorID, requestID, attempt > 1, pendingState,
		); authError != nil {
			return apiEnvelope{}, authError
		}
		verificationCode, authError := mailbox.waitForCode(ctx, issuedAt)
		if authError != nil {
			return apiEnvelope{}, authError
		}
		verified, rejected, authError := v.verifyAPI798MFAEmailCode(
			ctx, client, deviceID, challenge, factorID, requestID, verificationCode, pendingState,
		)
		if authError != nil {
			return apiEnvelope{}, authError
		}
		if !rejected {
			return verified, nil
		}
	}
	return apiEnvelope{}, api798AuthError("api798_email_otp_rejected", http.StatusBadRequest, true, false, "mfa_email_otp_verify", nil)
}

func (v *verificationClient) issueAPI798MFAEmailChallenge(
	ctx context.Context,
	client *Client,
	deviceID string,
	challenge apiEnvelope,
	factorID string,
	requestID string,
	forceFresh bool,
	pendingState LifecycleState,
) *AuthError {
	body := map[string]any{
		"id":                    factorID,
		"type":                  "email",
		"force_fresh_challenge": forceFresh,
	}
	if requestID != "" {
		body["mfa_request_id"] = requestID
	}
	referer := resolveURL(v.authURL, challenge.ContinueURL)
	response, payload, errRequest := client.DoJSONOnce(
		ctx,
		false,
		http.MethodPost,
		v.authURL+"/api/accounts/mfa/issue_challenge",
		v.mfaHeaders(deviceID, referer),
		body,
	)
	if errRequest != nil {
		authError := networkAuthError("api798_email_otp_network_error", pendingState, errRequest)
		authError.FailureStage = "mfa_email_otp_issue"
		return authError
	}
	statusCode := 0
	if response != nil {
		statusCode = response.StatusCode
	}
	if authError := classifyHTTPResponse("mfa_email_otp_issue", statusCode, payload, pendingState); authError != nil {
		authError.FailureStage = "mfa_email_otp_issue"
		return authError
	}
	return nil
}

func (v *verificationClient) verifyAPI798MFAEmailCode(
	ctx context.Context,
	client *Client,
	deviceID string,
	challenge apiEnvelope,
	factorID string,
	requestID string,
	verificationCode string,
	pendingState LifecycleState,
) (apiEnvelope, bool, *AuthError) {
	body := map[string]any{"id": factorID, "type": "email", "code": verificationCode}
	if requestID != "" {
		body["mfa_request_id"] = requestID
	}
	referer := resolveURL(v.authURL, challenge.ContinueURL)
	if strings.TrimSpace(challenge.ContinueURL) == "" {
		referer = v.authURL + "/mfa-challenge/" + url.PathEscape(factorID)
	}
	targetURL := v.authURL + "/api/accounts/mfa/verify"
	var response *fhttp.Response
	var payload []byte
	for redirects := 0; ; redirects++ {
		var errRequest error
		response, payload, errRequest = client.DoJSONOnce(
			ctx,
			false,
			http.MethodPost,
			targetURL,
			v.mfaHeaders(deviceID, referer),
			body,
		)
		if errRequest != nil {
			authError := networkAuthError("api798_email_otp_network_error", pendingState, errRequest)
			authError.FailureStage = "mfa_email_otp_verify"
			return apiEnvelope{}, false, authError
		}
		if response == nil || !isChatGPTWebRedirectStatus(response.StatusCode) {
			break
		}
		location := strings.TrimSpace(response.Header.Get("Location"))
		if location == "" {
			break
		}
		nextURL := resolveURL(targetURL, location)
		if response.StatusCode != http.StatusTemporaryRedirect && response.StatusCode != http.StatusPermanentRedirect {
			return apiEnvelope{ContinueURL: nextURL}, false, nil
		}
		if authError := validateOAuthContinuationOrigin(nextURL, v.authURL); authError != nil {
			return apiEnvelope{}, false, authError
		}
		if redirects >= 9 {
			authError := newAuthError("oauth_redirect_limit", pendingState, response.StatusCode, true, false, "MFA redirect limit exceeded", nil)
			authError.FailureStage = "mfa_email_otp_verify"
			return apiEnvelope{}, false, authError
		}
		referer = targetURL
		targetURL = nextURL
	}
	statusCode := 0
	if response != nil {
		statusCode = response.StatusCode
	}
	if authError := classifyPermanentAccountPayload(payload); authError != nil {
		return apiEnvelope{}, false, authError
	}
	verified := parseAuthorizationEnvelope(response, payload)
	if isRejectedAPI798MFAEmailOTP(statusCode, payload, verified) {
		return apiEnvelope{}, true, nil
	}
	if authError := classifyHTTPResponse("mfa_email_otp_verify", statusCode, payload, pendingState); authError != nil {
		authError.FailureStage = "mfa_email_otp_verify"
		return apiEnvelope{}, false, authError
	}
	if authError := classifyPageType(verified.PageType); authError != nil {
		if authError.Code == "passkey_required" {
			authError = api798AuthError("api798_email_otp_unavailable", statusCode, false, true, "mfa_email_otp_verify", nil)
		}
		return apiEnvelope{}, false, authError
	}
	return verified, false, nil
}

func isRejectedAPI798MFAEmailOTP(statusCode int, payload []byte, envelope apiEnvelope) bool {
	if isAPI798OTPChallengeResponse(statusCode) && isMFAChallenge(envelope.PageType, envelope.ContinueURL) {
		return true
	}
	return isRejectedAPI798OTPStatus(statusCode, payload)
}

func isAPI798OTPChallengeResponse(statusCode int) bool {
	return statusCode >= http.StatusOK && statusCode < http.StatusMultipleChoices ||
		statusCode == http.StatusBadRequest || statusCode == http.StatusUnauthorized
}

func isRejectedAPI798OTPStatus(statusCode int, payload []byte) bool {
	if statusCode != http.StatusBadRequest && statusCode != http.StatusUnauthorized {
		return false
	}
	normalizedPayload := strings.ToLower(string(payload))
	return statusCode == http.StatusUnauthorized ||
		strings.Contains(normalizedPayload, "wrong_email_otp_code") ||
		strings.Contains(normalizedPayload, "wrong code") ||
		strings.Contains(normalizedPayload, "invalid code") ||
		strings.Contains(normalizedPayload, "invalid_otp") ||
		strings.Contains(normalizedPayload, "otp_invalid") ||
		strings.Contains(normalizedPayload, "expired_otp") ||
		strings.Contains(normalizedPayload, "otp_expired") ||
		strings.Contains(normalizedPayload, "verification_code_invalid")
}
