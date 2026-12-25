package chatgptweb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strings"

	http "github.com/bogdanfinn/fhttp"
)

const passkeyVerifyPath = "/api/accounts/passkey/verify"

type passkeyLogin struct {
	accounts *credentialLifecycle
	protocol passkeyProtocol
}

type passkeyCallbacks struct {
	sessions        *loginSessionSource
	relogin         bool
	persistWebAuthn func(context.Context, WebAuthnCredential) (WebAuthnCredential, error)
	persistAdvanced func(context.Context, AdvancedAccountSecurityCredential) (AdvancedAccountSecurityCredential, error)
}

func (p *passkeyLogin) loginWithPasskey(
	ctx context.Context,
	client *Client,
	credential *Credential,
	callbacks passkeyCallbacks,
	pendingState LifecycleState,
) (*Credential, error) {
	if credential == nil || credential.WebAuthn == nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, passkeyCredentialError("passkey_credential_invalid", "Passkey credential is unavailable", nil))
	}
	if errValidate := ValidateWebAuthnCredential(credential.WebAuthn); errValidate != nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, passkeyCredentialError("passkey_credential_invalid", "Passkey credential is invalid", errValidate))
	}

	challengePayload, _, errChallenge := p.beginPasskeyLogin(ctx, client, credential, pendingState, callbacks.sessions)
	if errChallenge != nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, ensureAuthError(errChallenge, pendingState))
	}
	requestOptions, requestID, ok := extractPasskeyChallenge(challengePayload)
	if !ok {
		return p.accounts.loginFailure(credential, callbacks.relogin, passkeyCredentialError("passkey_challenge_unavailable", "Passkey challenge is unavailable", nil))
	}
	assertion, errAssertion := createWebAuthnAssertion(
		credential.WebAuthn,
		requestOptions,
		func(updated WebAuthnCredential) (WebAuthnCredential, error) {
			if callbacks.persistWebAuthn == nil {
				return WebAuthnCredential{}, errors.New("Passkey counter persistence is unavailable")
			}
			return callbacks.persistWebAuthn(ctx, updated)
		},
	)
	if errAssertion != nil {
		code := "passkey_credential_invalid"
		message := "Passkey assertion could not be created"
		switch {
		case errors.Is(errAssertion, errWebAuthnStatePersistence):
			return p.accounts.loginFailure(credential, callbacks.relogin, passkeyStatePersistenceError(pendingState, "passkey_verify", errAssertion))
		case errors.Is(errAssertion, errWebAuthnCredentialNotAllowed):
			code = "passkey_credential_not_allowed"
			message = "Passkey credential is not allowed by the challenge"
		case errors.Is(errAssertion, errWebAuthnRequestOptionsInvalid):
			code = "passkey_challenge_unavailable"
			message = "Passkey challenge is invalid"
		}
		return p.accounts.loginFailure(credential, callbacks.relogin, passkeyCredentialError(code, message, errAssertion))
	}

	response, payload, errVerify := client.DoJSONOnce(ctx, false, http.MethodPost,
		p.protocol.authURL+passkeyVerifyPath,
		authHeaders(p.protocol.authURL, credential.DeviceID, p.protocol.authURL+"/log-in/passkey", ""),
		map[string]any{
			"mfa_request_id":             requestID,
			"passkey_challenge_response": assertion,
			"using_conditional_ui":       false,
		})
	if errVerify != nil {
		authError := networkAuthError("passkey_verification_failed", pendingState, errVerify)
		authError.FailureStage = "passkey_verify"
		return p.accounts.loginFailure(credential, callbacks.relogin, authError)
	}
	if isCloudflareChallenge(response, payload) {
		authError := newAuthError("cloudflare_challenge", pendingState, response.StatusCode, true, false, "Cloudflare challenge blocked Passkey verification", nil)
		authError.FailureStage = "passkey_verify"
		return p.accounts.loginFailure(credential, callbacks.relogin, attachPasskeyHTTPDiagnostic(authError, response, payload, p.protocol.authURL+passkeyVerifyPath))
	}
	if response.StatusCode != http.StatusOK {
		authError := attachPasskeyHTTPDiagnostic(classifyPasskeyVerificationResponse(response.StatusCode, payload, pendingState), response, payload, p.protocol.authURL+passkeyVerifyPath)
		return p.accounts.loginFailure(credential, callbacks.relogin, authError)
	}
	continueURL := parseAPIEnvelope(payload).ContinueURL
	if strings.TrimSpace(continueURL) == "" {
		authError := passkeyCredentialError("passkey_verification_failed", "Passkey verification did not return a callback", nil)
		return p.accounts.loginFailure(credential, callbacks.relogin, attachPasskeyHTTPDiagnostic(authError, response, payload, p.protocol.authURL+passkeyVerifyPath))
	}
	if errCallback := p.protocol.consumePasskeyCallback(ctx, client, continueURL, pendingState); errCallback != nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, ensureAuthError(errCallback, pendingState))
	}
	return p.finishPasskeyLogin(ctx, client, credential, callbacks, pendingState)
}

func (p *passkeyLogin) beginPasskeyLogin(ctx context.Context, client *Client, credential *Credential, pendingState LifecycleState, sessions *loginSessionSource) ([]byte, string, error) {
	authURL, failure := p.protocol.signInURL(ctx, client, credential.DeviceID, credential.Email, pendingState)
	if failure != nil {
		return nil, "", failure
	}
	response, payload, failure := p.protocol.entry(ctx, client, authURL, pendingState)
	if failure != nil {
		return nil, "", failure
	}
	if credential.CredentialSchemaVersion == CredentialSchemaVersionAdvancedAccountSecurity &&
		isAdvancedSecurityAuthChallenge(payload, responseRequestURL(response)) {
		return payload, responseRequestURL(response), nil
	}
	if authError := classifyPasskeyChallengeResponse(response.StatusCode, payload, pendingState); authError != nil {
		return nil, "", attachPasskeyHTTPDiagnostic(authError, response, payload, authURL)
	}
	if deviceID, errCookie := credentialCookieValueForURL(client.ExportCookies(), p.protocol.authURL, "oai-did"); errCookie == nil && strings.TrimSpace(deviceID) != "" {
		credential.DeviceID = strings.TrimSpace(deviceID)
		if errSet := client.SetCookie(p.protocol.sessionURL, "oai-did", credential.DeviceID); errSet != nil {
			authError := newAuthError("cookie_initialization_failed", pendingState, 0, false, true, "synchronize Passkey device cookie", errSet)
			authError.FailureStage = "passkey_challenge"
			return nil, "", authError
		}
	}
	if _, _, ok := extractPasskeyChallenge(payload); ok {
		return payload, responseRequestURL(response), nil
	}

	sentinel, errSentinel := sessions.open(client, credential.DeviceID, ResolveCredentialBrowserEnvironment(credential, ""))
	if errSentinel != nil {
		return nil, "", newAuthError("sentinel_initialization_failed", pendingState, 0, false, true, "initialize Passkey login sentinel", errSentinel)
	}
	return p.protocol.continueLogin(ctx, client, sentinel, credential.DeviceID, credential.Email, pendingState)
}

type passkeySessionStatePersist func(context.Context, string) *AuthError

func (p *passkeyLogin) finishPasskeyLogin(ctx context.Context, client *Client, credential *Credential, callbacks passkeyCallbacks, pendingState LifecycleState) (*Credential, error) {
	return p.finishPasskeySession(ctx, client, credential, callbacks, pendingState, func(ctx context.Context, lastUsedAt string) *AuthError {
		updatedWebAuthn := cloneWebAuthnCredential(credential.WebAuthn)
		if CompareWebAuthnLastUsedAt(updatedWebAuthn.LastUsedAt, lastUsedAt) > 0 {
			lastUsedAt = updatedWebAuthn.LastUsedAt
		}
		updatedWebAuthn.LastUsedAt = lastUsedAt
		if callbacks.persistWebAuthn == nil {
			return passkeyStatePersistenceError(pendingState, "passkey_session", nil)
		}
		persisted, errPersist := callbacks.persistWebAuthn(ctx, *updatedWebAuthn)
		if errPersist != nil {
			return passkeyStatePersistenceError(pendingState, "passkey_session", errPersist)
		}
		if errValidate := ValidateWebAuthnCredential(&persisted); errValidate != nil ||
			!WebAuthnAuthenticatorMatches(&persisted, updatedWebAuthn) ||
			persisted.SignCount < updatedWebAuthn.SignCount ||
			CompareWebAuthnLastUsedAt(persisted.LastUsedAt, updatedWebAuthn.LastUsedAt) < 0 {
			return passkeyCredentialError("passkey_credential_invalid", "Persisted Passkey state is invalid", errValidate)
		}
		credential.WebAuthn = cloneWebAuthnCredential(&persisted)
		return nil
	})
}

func (p *passkeyLogin) finishAdvancedSecurityLogin(
	ctx context.Context,
	client *Client,
	credential *Credential,
	callbacks passkeyCallbacks,
	keyIndex int,
	pendingState LifecycleState,
) (*Credential, error) {
	return p.finishPasskeySession(ctx, client, credential, callbacks, pendingState, func(ctx context.Context, lastUsedAt string) *AuthError {
		if credential.AdvancedAccountSecurity == nil || keyIndex < 0 || keyIndex >= len(credential.AdvancedAccountSecurity.Passkeys) {
			return advancedSecurityCredentialError("advanced_security_credential_invalid", "Advanced account security credential is unavailable", nil)
		}
		updatedAAS := CloneAdvancedAccountSecurityCredential(credential.AdvancedAccountSecurity)
		updatedKey := &updatedAAS.Passkeys[keyIndex].Credential
		if CompareWebAuthnLastUsedAt(updatedKey.LastUsedAt, lastUsedAt) > 0 {
			lastUsedAt = updatedKey.LastUsedAt
		}
		updatedKey.LastUsedAt = lastUsedAt
		if callbacks.persistAdvanced == nil {
			return advancedSecurityStatePersistenceError(pendingState, "advanced_security_session", nil)
		}
		persisted, errPersist := callbacks.persistAdvanced(ctx, *updatedAAS)
		if errPersist != nil {
			return advancedSecurityStatePersistenceError(pendingState, "advanced_security_session", errPersist)
		}
		if errValidate := ValidateAdvancedAccountSecurityCredential(&persisted); errValidate != nil {
			return advancedSecurityCredentialError("advanced_security_credential_invalid", "Persisted advanced account security state is invalid", errValidate)
		}
		persistedIndex := findAdvancedSecurityAuthenticator(&persisted, updatedKey)
		if persistedIndex < 0 || persisted.Passkeys[persistedIndex].Credential.SignCount < updatedKey.SignCount ||
			CompareWebAuthnLastUsedAt(persisted.Passkeys[persistedIndex].Credential.LastUsedAt, updatedKey.LastUsedAt) < 0 {
			return advancedSecurityCredentialError("advanced_security_credential_invalid", "Persisted advanced account security state is invalid", nil)
		}
		credential.AdvancedAccountSecurity = CloneAdvancedAccountSecurityCredential(&persisted)
		return nil
	})
}

func (p *passkeyLogin) finishPasskeySession(ctx context.Context, client *Client, credential *Credential, callbacks passkeyCallbacks, pendingState LifecycleState, persist passkeySessionStatePersist) (*Credential, error) {
	session, failure := p.protocol.fetchSession(ctx, client, pendingState)
	if failure != nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, failure)
	}
	incoming := &Credential{
		Email:       strings.TrimSpace(session.User.Email),
		AccountID:   strings.TrimSpace(session.Account.ID),
		UserID:      strings.TrimSpace(session.User.ID),
		AccessToken: strings.TrimSpace(session.AccessToken),
	}
	PopulateCredentialIdentity(credential)
	PopulateCredentialIdentity(incoming)
	if !passkeySessionIdentityMatches(credential, incoming) {
		return p.accounts.loginFailure(credential, callbacks.relogin, passkeyCredentialError("passkey_session_invalid", "Passkey session identity could not be verified", nil))
	}
	cookies := client.ExportCookies()
	cookies, sessionToken := normalizeSessionCookies(cookies)
	if !HasSessionCookieForURL(cookies, p.protocol.sessionURL) {
		return p.accounts.loginFailure(credential, callbacks.relogin, passkeyCredentialError("passkey_session_invalid", "Passkey session cookie is unavailable", nil))
	}

	if persist == nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, passkeyStatePersistenceError(pendingState, "passkey_session", nil))
	}
	if authError := persist(ctx, p.accounts.timestamp()); authError != nil {
		return p.accounts.loginFailure(credential, callbacks.relogin, authError)
	}
	credential.AccessToken = strings.TrimSpace(session.AccessToken)
	credential.RefreshToken = ""
	credential.IDToken = strings.TrimSpace(session.IDToken)
	credential.RefreshStrategy = RefreshStrategyChatGPTSession
	credential.CredentialMode = CredentialModeNative
	credential.Expired = tokenExpiryString(credential.AccessToken, credential.IDToken)
	if credential.Expired == "" {
		credential.Expired = strings.TrimSpace(session.Expires)
	}
	if incoming.Email != "" {
		credential.Email = incoming.Email
	}
	if incoming.AccountID != "" {
		credential.AccountID = incoming.AccountID
	}
	if incoming.UserID != "" {
		credential.UserID = incoming.UserID
	}
	if planType := strings.TrimSpace(session.Account.PlanType); planType != "" {
		credential.PlanType = planType
	}
	PopulateCredentialIdentity(credential)
	credential.Cookies = cookies
	credential.SessionToken = sessionToken
	credential.Persona = client.Persona()
	now := p.accounts.timestamp()
	credential.LastLoginAt = now
	if callbacks.relogin {
		credential.LastReloginAt = now
	}
	p.accounts.updateLifecycle(credential, LifecycleActive, "")
	return credential, nil
}

func passkeySessionIdentityMatches(expected, incoming *Credential) bool {
	if expected == nil || incoming == nil || NormalizeEmail(incoming.Email) == "" ||
		NormalizeEmail(expected.Email) != NormalizeEmail(incoming.Email) ||
		credentialIdentitySetConflicts(credentialIdentityEvidence(expected)) ||
		credentialIdentitySetConflicts(credentialIdentityEvidence(incoming)) ||
		credentialIdentityConflicts(expected, incoming) {
		return false
	}
	for _, values := range [][2]string{
		{expected.AccountID, incoming.AccountID},
		{expected.UserID, incoming.UserID},
	} {
		if strings.TrimSpace(values[0]) != "" && strings.TrimSpace(values[1]) == "" {
			return false
		}
	}
	return true
}

func extractPasskeyChallenge(payload []byte) (map[string]any, string, bool) {
	var decoded any
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if errDecode := decoder.Decode(&decoded); errDecode != nil {
		return nil, "", false
	}
	var options map[string]any
	var requestID string
	var visit func(any)
	visit = func(value any) {
		if options != nil && requestID != "" {
			return
		}
		switch current := value.(type) {
		case map[string]any:
			if requestID == "" {
				requestID = strings.TrimSpace(stringValue(current["mfa_request_id"]))
			}
			if options == nil {
				if candidate, ok := current["passkey_request_options"].(map[string]any); ok {
					options = candidate
				}
			}
			for _, nested := range current {
				visit(nested)
			}
		case []any:
			for _, nested := range current {
				visit(nested)
			}
		}
	}
	visit(decoded)
	return options, requestID, options != nil && requestID != ""
}

func passkeyStatePersistenceError(state LifecycleState, stage string, cause error) *AuthError {
	authError := newAuthError(
		"passkey_state_persist_failed",
		state,
		0,
		true,
		false,
		"Passkey state could not be persisted",
		cause,
	)
	authError.FailureStage = stage
	return authError
}

func passkeyCredentialError(code, message string, cause error) *AuthError {
	authError := newAuthError(code, LifecycleReauthRequired, 0, false, true, message, cause)
	authError.FailureStage = loginFailureStage(code)
	return authError
}

func sameOAuthEndpointOrigin(left, right *url.URL) bool {
	if left == nil || right == nil {
		return false
	}
	return strings.EqualFold(left.Scheme, right.Scheme) && strings.EqualFold(left.Host, right.Host)
}
