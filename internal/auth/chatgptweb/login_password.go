package chatgptweb

import (
	"context"
	"net/http"
)

func (f *authorizationFlow) completeLoginChallenge(ctx context.Context, attempt *loginAuthorization, authorizeEnvelope apiEnvelope, statusCode int) (string, *AuthError) {
	client, pendingState := attempt.client, attempt.pending
	loginMethod, api798Session, deviceID := attempt.method, attempt.mailbox, attempt.deviceID
	state := attempt.state
	var err error
	if isMFAChallenge(authorizeEnvelope.PageType, authorizeEnvelope.ContinueURL) {
		if loginMethod == LoginMethodAPI798 {
			authorizeEnvelope, err = f.checks.verifyAPI798MFAEmailChallenge(
				ctx, client, api798Session, deviceID, authorizeEnvelope, pendingState,
			)
		} else {
			authorizeEnvelope, err = f.checks.verifyTOTPChallenge(ctx, client, attempt.totpSecret, deviceID, authorizeEnvelope)
		}
		if err != nil {
			return "", ensureAuthError(err, pendingState)
		}
		if authorizeEnvelope.ContinueURL == "" {
			authError := authorizationCompletionError("mfa_verify", statusCode, "MFA verification did not return an OAuth continuation")
			return "", authError
		}
		code, followError := f.protocol.followOAuthCode(ctx, client, authorizeEnvelope.ContinueURL, state, pendingState)
		if followError != nil {
			return "", ensureAuthError(followError, pendingState)
		}
		return code, nil
	}
	if loginMethod == LoginMethodAPI798 {
		authError := api798AuthError("api798_email_otp_unavailable", statusCode, false, true, "authorize", nil)
		return "", authError
	}
	return f.verifyLoginPassword(ctx, attempt)
}

func (f *authorizationFlow) verifyLoginPassword(ctx context.Context, attempt *loginAuthorization) (string, *AuthError) {
	client, pendingState := attempt.client, attempt.pending
	state, sentinel, deviceID := attempt.state, attempt.sentinel, attempt.deviceID
	passwordSentinel, err := sentinel.Token(ctx, "password_verify")
	if err != nil {
		return "", ensureAuthError(err, pendingState)
	}
	response, payload, err := client.DoJSON(ctx, false, http.MethodPost,
		f.protocol.authURL+"/api/accounts/password/verify",
		authHeaders(f.protocol.authURL, deviceID, f.protocol.authURL+"/log-in/password", passwordSentinel),
		map[string]string{"password": attempt.password})
	if err != nil {
		return "", networkAuthError("password_verify_network_error", pendingState, err)
	}
	var redirectCode string
	response, payload, redirectCode, err = f.protocol.followPasswordRedirects(
		ctx,
		client,
		response,
		payload,
		attempt.password,
		deviceID,
		passwordSentinel,
		state,
		pendingState,
	)
	if err != nil {
		return "", ensureAuthError(err, pendingState)
	}
	if redirectCode != "" {
		return redirectCode, nil
	}
	if authError := classifyHTTPResponse("password_verify", response.StatusCode, payload, pendingState); authError != nil {
		return "", authError
	}
	if authError := classifyPermanentAccountPayload(payload); authError != nil {
		return "", authError
	}
	passwordEnvelope := parseAuthorizationEnvelope(response, payload)
	if isMFAChallenge(passwordEnvelope.PageType, passwordEnvelope.ContinueURL) {
		passwordEnvelope, err = f.checks.verifyTOTPChallenge(ctx, client, attempt.totpSecret, deviceID, passwordEnvelope)
		if err != nil {
			return "", ensureAuthError(err, pendingState)
		}
	} else if authError := classifyPageType(passwordEnvelope.PageType); authError != nil {
		authError.FailureStage = "password_verify"
		return "", authError
	}
	if passwordEnvelope.ContinueURL == "" {
		authError := authorizationCompletionError("password_verify", response.StatusCode, "password verification did not return an OAuth continuation")
		return "", authError
	}

	code, err := f.protocol.followOAuthCode(ctx, client, passwordEnvelope.ContinueURL, state, pendingState)
	if err != nil {
		return "", ensureAuthError(err, pendingState)
	}
	return code, nil
}
