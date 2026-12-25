package chatgptweb

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strings"

	http "github.com/bogdanfinn/fhttp"
)

const (
	advancedSecurityChallengeIssuePath   = "/api/accounts/auth_challenge/issue_method_challenge"
	advancedSecuritySessionDumpPath      = "/api/accounts/client_auth_session_dump"
	advancedSecurityChallengeVerifyPath  = "/api/accounts/auth_challenge/verify"
	advancedSecurityPostAuthFinalizePath = "/api/accounts/post-auth/finalize"
)

func (p *passkeyLogin) loginWithAdvancedSecurityPasskey(
	ctx context.Context,
	client *Client,
	credential *Credential,
	callbacks passkeyCallbacks,
	pendingState LifecycleState,
) (*Credential, error) {
	if credential == nil || ValidateAdvancedAccountSecurityCredential(credential.AdvancedAccountSecurity) != nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, advancedSecurityCredentialError("advanced_security_credential_invalid", "Advanced account security credential is unavailable", nil))
	}
	if callbacks.persistAdvanced == nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, advancedSecurityStatePersistenceError(pendingState, "advanced_security_challenge", nil))
	}

	entryPayload, entryURL, errEntry := p.beginPasskeyLogin(ctx, client, credential, pendingState, callbacks.sessions)
	if errEntry != nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, ensureAuthError(errEntry, pendingState))
	}
	if !isAdvancedSecurityAuthChallenge(entryPayload, entryURL) {
		return p.accounts.loginFailure(credential, callbacks.relogin, advancedSecurityChallengeUnavailableError("Advanced account security challenge is unavailable", nil))
	}
	if authError := p.protocol.issueAdvancedSecurityPasskeyChallenge(ctx, client, credential.DeviceID, pendingState); authError != nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, authError)
	}
	requestOptions, requestID, authError := p.protocol.fetchAdvancedSecurityPasskeyChallenge(ctx, client, credential.DeviceID, pendingState)
	if authError != nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, authError)
	}
	keyIndex, errSelect := selectAdvancedSecurityPasskey(credential.AdvancedAccountSecurity, requestOptions)
	if errSelect != nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, advancedSecurityCredentialError("advanced_security_credential_not_allowed", "Advanced account security challenge did not allow a persisted credential", errSelect))
	}
	selectedAuthenticator := cloneWebAuthnCredential(&credential.AdvancedAccountSecurity.Passkeys[keyIndex].Credential)

	var persistedAAS *AdvancedAccountSecurityCredential
	assertion, errAssertion := createWebAuthnAssertion(
		&credential.AdvancedAccountSecurity.Passkeys[keyIndex].Credential,
		requestOptions,
		func(updated WebAuthnCredential) (WebAuthnCredential, error) {
			candidate := CloneAdvancedAccountSecurityCredential(credential.AdvancedAccountSecurity)
			candidate.Passkeys[keyIndex].Credential = *cloneWebAuthnCredential(&updated)
			persisted, errPersist := callbacks.persistAdvanced(ctx, *candidate)
			if errPersist != nil {
				return WebAuthnCredential{}, errPersist
			}
			if errValidate := ValidateAdvancedAccountSecurityCredential(&persisted); errValidate != nil {
				return WebAuthnCredential{}, errValidate
			}
			persistedIndex := findAdvancedSecurityAuthenticator(&persisted, &updated)
			if persistedIndex < 0 || persisted.Passkeys[persistedIndex].Credential.SignCount != updated.SignCount {
				return WebAuthnCredential{}, errors.New("persisted advanced account security counter did not match the credential")
			}
			persistedAAS = CloneAdvancedAccountSecurityCredential(&persisted)
			return *cloneWebAuthnCredential(&persisted.Passkeys[persistedIndex].Credential), nil
		},
	)
	if errAssertion != nil {
		if errors.Is(errAssertion, errWebAuthnStatePersistence) {
			return p.accounts.loginFailure(credential, callbacks.relogin, advancedSecurityStatePersistenceError(pendingState, "advanced_security_verify", errAssertion))
		}
		return p.accounts.loginFailure(credential, callbacks.relogin, advancedSecurityCredentialError("advanced_security_assertion_invalid", "Advanced account security assertion could not be created", errAssertion))
	}
	if persistedAAS == nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, advancedSecurityStatePersistenceError(pendingState, "advanced_security_verify", nil))
	}
	credential.AdvancedAccountSecurity = persistedAAS
	keyIndex = findAdvancedSecurityAuthenticator(persistedAAS, selectedAuthenticator)
	if keyIndex < 0 {
		return p.accounts.loginFailure(credential, callbacks.relogin, advancedSecurityCredentialError("advanced_security_credential_invalid", "Persisted advanced account security credential is unavailable", nil))
	}

	continueURL, authError := p.protocol.verifyAdvancedSecurityPasskeyChallenge(ctx, client, credential.DeviceID, requestID, assertion, pendingState)
	if authError != nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, authError)
	}
	if !p.protocol.isAdvancedSecurityCallbackURL(continueURL) {
		continueURL, authError = p.protocol.finalizeAdvancedSecurityLogin(ctx, client, credential.DeviceID, pendingState)
		if authError != nil {
			return p.accounts.loginFailure(credential, callbacks.relogin, authError)
		}
	}
	if !p.protocol.isAdvancedSecurityCallbackURL(continueURL) {
		return p.accounts.loginFailure(credential, callbacks.relogin, advancedSecurityCredentialError("advanced_security_finalize_failed", "Advanced account security login did not return a callback", nil))
	}
	if errCallback := p.protocol.consumePasskeyCallback(ctx, client, continueURL, pendingState); errCallback != nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, ensureAuthError(errCallback, pendingState))
	}
	return p.finishAdvancedSecurityLogin(ctx, client, credential, callbacks, keyIndex, pendingState)
}

func (p *passkeyProtocol) issueAdvancedSecurityPasskeyChallenge(ctx context.Context, client *Client, deviceID string, pendingState LifecycleState) *AuthError {
	endpoint := p.authURL + advancedSecurityChallengeIssuePath
	response, payload, errRequest := client.DoJSON(ctx, true, http.MethodPost, endpoint,
		authHeaders(p.authURL, deviceID, p.authURL+"/auth-challenge", ""),
		map[string]string{"method_id": "passkey"})
	return classifyAdvancedSecurityProtocolResponse(response, payload, errRequest, pendingState, "advanced_security_challenge", "advanced_security_challenge_unavailable", endpoint)
}

func (p *passkeyProtocol) fetchAdvancedSecurityPasskeyChallenge(ctx context.Context, client *Client, deviceID string, pendingState LifecycleState) (map[string]any, string, *AuthError) {
	endpoint := p.authURL + advancedSecuritySessionDumpPath
	response, payload, errRequest := client.DoFollow(ctx, http.MethodGet, endpoint,
		authHeaders(p.authURL, deviceID, p.authURL+"/advanced-account-security/secure-methods", ""), nil)
	if authError := classifyAdvancedSecurityProtocolResponse(response, payload, errRequest, pendingState, "advanced_security_challenge", "advanced_security_challenge_unavailable", endpoint); authError != nil {
		return nil, "", authError
	}
	var decoded map[string]any
	if errDecode := json.Unmarshal(payload, &decoded); errDecode != nil {
		return nil, "", advancedSecurityChallengeUnavailableError("Advanced account security session is invalid", errDecode)
	}
	session, _ := decoded["client_auth_session"].(map[string]any)
	options, requestID, ok := extractAdvancedSecurityPasskeyChallenge(session)
	if !ok {
		return nil, "", advancedSecurityChallengeUnavailableError("Advanced account security session did not contain an AAS Passkey challenge", nil)
	}
	return options, requestID, nil
}

func (p *passkeyProtocol) verifyAdvancedSecurityPasskeyChallenge(ctx context.Context, client *Client, deviceID string, requestID string, assertion map[string]any, pendingState LifecycleState) (string, *AuthError) {
	endpoint := p.authURL + advancedSecurityChallengeVerifyPath
	response, payload, errRequest := client.DoJSONOnce(ctx, false, http.MethodPost, endpoint,
		authHeaders(p.authURL, deviceID, p.authURL+"/auth-challenge", ""),
		map[string]any{
			"method_id": "passkey",
			"passkey_challenge_response": map[string]any{
				"mfa_request_id":          requestID,
				"signed_passkey_response": assertion,
			},
		})
	if shouldRecoverAdvancedSecurityVerify(ctx, response, errRequest) {
		continueURL, recoveryError := p.finalizeAdvancedSecurityLogin(ctx, client, deviceID, pendingState)
		if recoveryError == nil && p.isAdvancedSecurityCallbackURL(continueURL) {
			return continueURL, nil
		}
	}
	if authError := classifyAdvancedSecurityProtocolResponse(response, payload, errRequest, pendingState, "advanced_security_verify", "advanced_security_verification_failed", endpoint); authError != nil {
		return "", authError
	}
	return strings.TrimSpace(parseAPIEnvelope(payload).ContinueURL), nil
}

func shouldRecoverAdvancedSecurityVerify(ctx context.Context, response *http.Response, errRequest error) bool {
	if ctx == nil || ctx.Err() != nil {
		return false
	}
	if requestError, ok := loginRequestErrorDetails(errRequest); ok {
		if requestError.cloudflare || requestError.status == http.StatusTooManyRequests {
			return false
		}
		return requestError.status == 0 ||
			requestError.status >= http.StatusOK && requestError.status < http.StatusMultipleChoices ||
			requestError.status >= http.StatusInternalServerError
	}
	if errRequest != nil {
		return true
	}
	return response != nil && response.StatusCode >= http.StatusInternalServerError
}

func (p *passkeyProtocol) finalizeAdvancedSecurityLogin(ctx context.Context, client *Client, deviceID string, pendingState LifecycleState) (string, *AuthError) {
	endpoint := p.authURL + advancedSecurityPostAuthFinalizePath
	response, payload, errRequest := client.DoFollowOnce(ctx, http.MethodPost, endpoint,
		authHeaders(p.authURL, deviceID, p.authURL+"/advanced-account-security/enrolled", ""), nil)
	if authError := classifyAdvancedSecurityProtocolResponse(response, payload, errRequest, pendingState, "advanced_security_finalize", "advanced_security_finalize_failed", endpoint); authError != nil {
		return "", authError
	}
	return strings.TrimSpace(parseAPIEnvelope(payload).ContinueURL), nil
}

func classifyAdvancedSecurityProtocolResponse(response *http.Response, payload []byte, errRequest error, pendingState LifecycleState, stage, code, endpoint string) *AuthError {
	if errRequest != nil {
		authError := networkAuthError(code, pendingState, errRequest)
		authError.FailureStage = stage
		return authError
	}
	if isCloudflareChallenge(response, payload) {
		authError := newAuthError("cloudflare_challenge", pendingState, response.StatusCode, true, false, "Cloudflare challenge blocked advanced account security login", nil)
		authError.FailureStage = stage
		return attachPasskeyHTTPDiagnostic(authError, response, payload, endpoint)
	}
	if response == nil || response.StatusCode != http.StatusOK {
		status := 0
		if response != nil {
			status = response.StatusCode
		}
		return attachPasskeyHTTPDiagnostic(classifyPasskeyProtocolResponse(stage, code, "Advanced account security login was rejected", status, payload, pendingState), response, payload, endpoint)
	}
	return nil
}

func selectAdvancedSecurityPasskey(aas *AdvancedAccountSecurityCredential, rawOptions any) (int, error) {
	options, errOptions := decodeWebAuthnRequestOptions(rawOptions)
	if errOptions != nil || len(options.AllowCredentials) == 0 {
		return -1, errWebAuthnRequestOptionsInvalid
	}
	for index := range aas.Passkeys {
		if webAuthnRequestAllowsCredential(options.AllowCredentials, aas.Passkeys[index].Credential.CredentialID) {
			return index, nil
		}
	}
	return -1, errWebAuthnCredentialNotAllowed
}

func findAdvancedSecurityAuthenticator(aas *AdvancedAccountSecurityCredential, credential *WebAuthnCredential) int {
	if aas == nil || credential == nil {
		return -1
	}
	for index := range aas.Passkeys {
		if WebAuthnAuthenticatorMatches(&aas.Passkeys[index].Credential, credential) {
			return index
		}
	}
	return -1
}

func extractPasskeyChallengeFromValue(value any) (map[string]any, string, bool) {
	payload, errMarshal := json.Marshal(value)
	if errMarshal != nil {
		return nil, "", false
	}
	return extractPasskeyChallenge(payload)
}

func extractAdvancedSecurityPasskeyChallenge(session map[string]any) (map[string]any, string, bool) {
	challengeData, ok := session["auth_challenge_data"].(map[string]any)
	if !ok || normalizeCode(stringValue(challengeData["challenge_type"])) != "aas" {
		return nil, "", false
	}
	challengeOption, ok := session["passkey_challenge_option"].(map[string]any)
	if !ok {
		return nil, "", false
	}
	return extractPasskeyChallengeFromValue(challengeOption)
}

func isAdvancedSecurityAuthChallenge(payload []byte, rawURL string) bool {
	if code, _ := responseError(payload); normalizeCode(code) == "passkey_required" {
		return true
	}
	combined := strings.ToLower(string(payload) + " " + rawURL)
	return strings.Contains(combined, "advanced_account_security") || strings.Contains(combined, "auth_challenge") || strings.Contains(combined, "auth-challenge")
}

func (p *passkeyProtocol) isAdvancedSecurityCallbackURL(rawURL string) bool {
	target := resolveURL(p.authURL+"/", rawURL)
	parsed, errParse := url.Parse(target)
	if errParse != nil {
		return false
	}
	sessionBase, errSession := url.Parse(p.sessionURL)
	return errSession == nil && sameOAuthEndpointOrigin(parsed, sessionBase) && isPasskeyCallbackPath(parsed.Path)
}

func advancedSecurityCredentialError(code, message string, cause error) *AuthError {
	authError := newAuthError(code, LifecycleReauthRequired, http.StatusBadRequest, false, true, message, cause)
	authError.FailureStage = "advanced_security_login"
	return authError
}

func advancedSecurityChallengeUnavailableError(message string, cause error) *AuthError {
	authError := advancedSecurityCredentialError("advanced_security_challenge_unavailable", message, cause)
	authError.FailureStage = "advanced_security_challenge"
	return authError
}

func advancedSecurityStatePersistenceError(state LifecycleState, stage string, cause error) *AuthError {
	authError := newAuthError("advanced_security_state_persist_failed", state, 0, true, false, "Advanced account security state could not be persisted", cause)
	authError.FailureStage = stage
	return authError
}
