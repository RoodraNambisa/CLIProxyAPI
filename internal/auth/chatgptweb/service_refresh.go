package chatgptweb

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

func (service *Service) Refresh(ctx context.Context, credential Credential, proxyURL string) (*Credential, error) {
	refreshed := credential.Clone()
	refreshed.Type = Provider
	refreshed.Persona = browserprofile.NormalizePersona(refreshed.Persona)
	if strings.TrimSpace(refreshed.RefreshToken) == "" {
		authError := newAuthError("refresh_token_missing", LifecycleReauthRequired, 0, false, true, "refresh token is required", nil)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}

	service.updateLifecycle(refreshed, LifecycleRefreshing, "")
	if err := EnsureCredentialRuntimeIDsForURL(refreshed, service.options.Rand, service.options.AuthBaseURL); err != nil {
		authError := newAuthError("random_generation_failed", LifecycleActive, 0, false, true, "initialize browser identity", err)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	acquisitionContext, cancel := service.acquisitionContext(ctx)
	defer cancel()
	client, err := NewAcquisitionClient(refreshed.Persona, proxyURL, refreshed.Cookies, service.options.AcquisitionTimeout, TLSOptionsFromContext(ctx))
	if err != nil {
		authError := newAuthError("client_initialization_failed", LifecycleActive, 0, true, false, "initialize browser client", err)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	defer client.CloseIdleConnections()
	defer client.CloseActiveAcquisitionConnections()
	if err := client.SetCookie(service.options.AuthBaseURL, "oai-did", refreshed.DeviceID); err != nil {
		authError := newAuthError("cookie_initialization_failed", LifecycleActive, 0, false, true, "initialize device cookie", err)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}

	if err := service.prepareBrowserRegionClient(acquisitionContext, client); err != nil {
		return refreshed, err
	}
	form := url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {refreshed.RefreshToken},
		"client_id":     {service.options.ClientID},
	}
	response, payload, err := client.DoNoRedirect(acquisitionContext, http.MethodPost,
		service.options.AuthBaseURL+"/oauth/token",
		map[string]string{
			"accept":       "application/json",
			"content-type": "application/x-www-form-urlencoded",
		}, strings.NewReader(form.Encode()))
	if err != nil {
		authError := networkAuthError("token_refresh_network_error", LifecycleActive, err)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	if isCloudflareChallenge(response, payload) {
		authError := newAuthError("cloudflare_challenge", LifecycleActive, response.StatusCode, true, false, "Cloudflare challenge blocked token refresh", nil)
		authError.FailureStage = "token_refresh"
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	if authError := classifyHTTPResponse("token_refresh", response.StatusCode, payload, LifecycleActive); authError != nil {
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	var tokenResponse tokenPayload
	if err := json.Unmarshal(payload, &tokenResponse); err != nil {
		authError := newAuthError("token_response_invalid", LifecycleActive, response.StatusCode, true, false, "refresh endpoint returned invalid JSON", err)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	if strings.TrimSpace(tokenResponse.AccessToken) == "" {
		authError := newAuthError("access_token_missing", LifecycleReauthRequired, response.StatusCode, false, true, "refresh endpoint did not return an access token", nil)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	incomingIdentity := &Credential{
		AccessToken: strings.TrimSpace(tokenResponse.AccessToken),
		IDToken:     strings.TrimSpace(tokenResponse.IDToken),
	}
	PopulateCredentialIdentity(incomingIdentity)
	if credentialIdentityConflicts(&credential, incomingIdentity) {
		authError := newAuthError("identity_conflict", LifecycleReauthRequired, http.StatusConflict, false, true, "refreshed credential belongs to a different account", nil)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	refreshed.AccessToken = strings.TrimSpace(tokenResponse.AccessToken)
	if strings.TrimSpace(tokenResponse.RefreshToken) != "" {
		refreshed.RefreshToken = strings.TrimSpace(tokenResponse.RefreshToken)
	}
	if strings.TrimSpace(tokenResponse.IDToken) != "" {
		refreshed.IDToken = strings.TrimSpace(tokenResponse.IDToken)
	}
	refreshed.Expired = tokenExpiryString(refreshed.AccessToken, refreshed.IDToken)
	PopulateCredentialIdentity(refreshed)
	refreshed.Cookies = client.ExportCookies()
	refreshed.Cookies, refreshed.SessionToken = normalizeSessionCookies(refreshed.Cookies)
	refreshed.LastRefreshAt = service.timestamp()
	service.updateLifecycle(refreshed, LifecycleActive, "")
	return refreshed, nil
}

// RefreshSession exchanges a persisted ChatGPT session cookie for a current
// access token without changing the browser identity or proxy.
func (service *Service) RefreshSession(ctx context.Context, credential Credential, proxyURL string) (*Credential, error) {
	refreshed := credential.Clone()
	refreshed.Type = Provider
	refreshed.RefreshStrategy = RefreshStrategyChatGPTSession
	refreshed.CredentialMode = CredentialModeNative
	refreshed.Persona = browserprofile.NormalizePersona(refreshed.Persona)
	refreshed.Cookies = scopeUnscopedCookiesForURL(refreshed.Cookies, service.options.SessionBaseURL)
	refreshed.Cookies, refreshed.SessionToken = normalizeSessionCookies(refreshed.Cookies)
	if !HasSessionCookieForURL(refreshed.Cookies, service.options.SessionBaseURL) {
		authError := newAuthError("session_cookie_missing", LifecycleReauthRequired, 0, false, true, "chatgpt session cookie is required", nil)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}

	service.updateLifecycle(refreshed, LifecycleRefreshing, "")
	if err := EnsureCredentialRuntimeIDsForURL(refreshed, service.options.Rand, service.options.SessionBaseURL); err != nil {
		authError := newAuthError("random_generation_failed", LifecycleActive, 0, false, true, "initialize browser identity", err)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	acquisitionContext, cancel := service.acquisitionContext(ctx)
	defer cancel()
	client, err := NewAcquisitionClient(refreshed.Persona, proxyURL, refreshed.Cookies, service.options.AcquisitionTimeout, TLSOptionsFromContext(ctx))
	if err != nil {
		authError := newAuthError("client_initialization_failed", LifecycleActive, 0, true, false, "initialize browser client", err)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	defer client.CloseIdleConnections()
	defer client.CloseActiveAcquisitionConnections()
	if err := service.prepareBrowserRegionClient(acquisitionContext, client); err != nil {
		return refreshed, err
	}
	if err = client.SetCookie(service.options.SessionBaseURL, "oai-did", refreshed.DeviceID); err != nil {
		authError := newAuthError("cookie_initialization_failed", LifecycleActive, 0, false, true, "initialize device cookie", err)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}

	session, authError := service.refreshSessionToken(acquisitionContext, client)
	incomingIdentity := &Credential{
		Email:       strings.TrimSpace(session.User.Email),
		AccountID:   strings.TrimSpace(session.Account.ID),
		UserID:      strings.TrimSpace(session.User.ID),
		AccessToken: strings.TrimSpace(session.AccessToken),
	}
	PopulateCredentialIdentity(incomingIdentity)
	if credentialIdentityConflicts(&credential, incomingIdentity) {
		authError := newAuthError("identity_conflict", LifecycleReauthRequired, http.StatusConflict, false, true, "chatgpt session belongs to a different account", nil)
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	refreshed.Cookies = client.ExportCookies()
	refreshed.Cookies, refreshed.SessionToken = normalizeSessionCookies(refreshed.Cookies)
	if authError != nil {
		service.applyFailure(refreshed, authError, false)
		return refreshed, authError
	}
	refreshed.AccessToken = strings.TrimSpace(session.AccessToken)
	refreshed.Expired = tokenExpiryString(refreshed.AccessToken)
	if email := strings.TrimSpace(session.User.Email); email != "" {
		refreshed.Email = email
	}
	if accountID := strings.TrimSpace(session.Account.ID); accountID != "" {
		refreshed.AccountID = accountID
	}
	if userID := strings.TrimSpace(session.User.ID); userID != "" {
		refreshed.UserID = userID
	}
	if planType := strings.TrimSpace(session.Account.PlanType); planType != "" {
		refreshed.PlanType = planType
	}
	refreshed.LastRefreshAt = service.timestamp()
	service.updateLifecycle(refreshed, LifecycleActive, "")
	return refreshed, nil
}

type credentialIdentity struct {
	accountID string
	userID    string
	subject   string
	email     string
}

func credentialIdentityEvidence(credential *Credential) []credentialIdentity {
	if credential == nil {
		return nil
	}
	evidence := make([]credentialIdentity, 0, 3)
	explicit := credentialIdentity{
		accountID: strings.TrimSpace(credential.AccountID),
		userID:    strings.TrimSpace(credential.UserID),
		email:     NormalizeEmail(credential.Email),
	}
	if !credentialIdentityEmpty(explicit) {
		evidence = append(evidence, explicit)
	}
	for _, token := range []string{credential.AccessToken, credential.IDToken} {
		claims := jwtClaims(token)
		if len(claims) == 0 {
			continue
		}
		authClaims, _ := claims["https://api.openai.com/auth"].(map[string]any)
		identity := credentialIdentity{
			accountID: firstStringValue(authClaims, "chatgpt_account_id", "account_id"),
			userID:    firstStringValue(authClaims, "chatgpt_user_id", "user_id"),
			subject:   strings.TrimSpace(stringValue(claims["sub"])),
			email:     NormalizeEmail(stringValue(claims["email"])),
		}
		if identity.accountID == "" {
			identity.accountID = firstStringValue(claims, "chatgpt_account_id", "account_id")
		}
		if identity.userID == "" {
			identity.userID = firstStringValue(claims, "chatgpt_user_id", "user_id")
		}
		if !credentialIdentityEmpty(identity) {
			evidence = append(evidence, identity)
		}
	}
	return evidence
}

func credentialIdentityEmpty(identity credentialIdentity) bool {
	return identity.accountID == "" && identity.userID == "" && identity.subject == "" && identity.email == ""
}

func credentialIdentityEvidenceConflicts(current, next credentialIdentity) bool {
	if current.accountID != "" && next.accountID != "" {
		if current.accountID != next.accountID {
			return true
		}
		return (current.userID != "" && next.userID != "" && current.userID != next.userID) ||
			(current.subject != "" && next.subject != "" && current.subject != next.subject)
	}
	return (current.userID != "" && next.userID != "" && current.userID != next.userID) ||
		(current.subject != "" && next.subject != "" && current.subject != next.subject) ||
		(current.email != "" && next.email != "" && current.email != next.email)
}

func credentialIdentitySetConflicts(evidence []credentialIdentity) bool {
	for i := range evidence {
		for j := i + 1; j < len(evidence); j++ {
			if credentialIdentityEvidenceConflicts(evidence[i], evidence[j]) {
				return true
			}
		}
	}
	return false
}

func credentialIdentityConflicts(existing, incoming *Credential) bool {
	currentEvidence := credentialIdentityEvidence(existing)
	nextEvidence := credentialIdentityEvidence(incoming)
	if credentialIdentitySetConflicts(currentEvidence) || credentialIdentitySetConflicts(nextEvidence) {
		return true
	}
	for _, current := range currentEvidence {
		for _, next := range nextEvidence {
			if credentialIdentityEvidenceConflicts(current, next) {
				return true
			}
		}
	}
	return false
}

// EnsureCredentialRuntimeIDs restores or creates the stable browser identity
// fields required by login, refresh, and runtime requests.
func EnsureCredentialRuntimeIDs(credential *Credential, reader io.Reader) error {
	return EnsureCredentialRuntimeIDsForURL(credential, reader, AuthBaseURL)
}

// EnsureCredentialRuntimeIDsForURL restores a scoped device cookie or creates
// the stable browser identity required for the supplied ChatGPT origin.
func EnsureCredentialRuntimeIDsForURL(credential *Credential, reader io.Reader, rawURL string) error {
	if credential == nil {
		return nil
	}
	if strings.TrimSpace(credential.DeviceID) == "" {
		deviceID, err := credentialCookieValueForURL(credential.Cookies, rawURL, "oai-did")
		if err != nil {
			return err
		}
		credential.DeviceID = deviceID
	}
	var err error
	if strings.TrimSpace(credential.DeviceID) == "" {
		credential.DeviceID, err = browserprofile.GenerateDeviceID(reader)
		if err != nil {
			return err
		}
	}
	if strings.TrimSpace(credential.SessionID) == "" {
		credential.SessionID, err = browserprofile.GenerateDeviceID(reader)
		if err != nil {
			return err
		}
	}
	resolveCredentialPersona(credential, "")
	resolveCredentialBrowserEnvironment(credential, "")
	return nil
}
