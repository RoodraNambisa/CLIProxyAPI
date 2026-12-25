package chatgptweb

import (
	"context"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

type credentialRefresh struct {
	accounts *credentialLifecycle
	random   io.Reader
	resolve  browserRegionResolver
	timeout  time.Duration
	token    refreshTokenClient
	session  sessionTokenClient
}

func (r *credentialRefresh) refreshToken(ctx context.Context, credential *Credential, proxyURL string) (*Credential, error) {
	refreshed := credential.Clone()
	refreshed.Type = Provider
	refreshed.Persona = browserprofile.NormalizePersona(refreshed.Persona)
	if strings.TrimSpace(refreshed.RefreshToken) == "" {
		authError := newAuthError("refresh_token_missing", LifecycleReauthRequired, 0, false, true, "refresh token is required", nil)
		return r.accounts.loginFailure(refreshed, false, authError)
	}

	return r.withClient(ctx, refreshed, proxyURL, r.token.baseURL, func(ctx context.Context, client *Client) error {
		return r.applyToken(ctx, client, credential, refreshed)
	})
}

func (r *credentialRefresh) refreshSession(ctx context.Context, credential *Credential, proxyURL string) (*Credential, error) {
	refreshed := credential.Clone()
	refreshed.Type = Provider
	refreshed.RefreshStrategy = RefreshStrategyChatGPTSession
	refreshed.CredentialMode = CredentialModeNative
	refreshed.Persona = browserprofile.NormalizePersona(refreshed.Persona)
	refreshed.Cookies = scopeUnscopedCookiesForURL(refreshed.Cookies, r.session.baseURL)
	refreshed.Cookies, refreshed.SessionToken = normalizeSessionCookies(refreshed.Cookies)
	if !HasSessionCookieForURL(refreshed.Cookies, r.session.baseURL) {
		authError := newAuthError("session_cookie_missing", LifecycleReauthRequired, 0, false, true, "chatgpt session cookie is required", nil)
		return r.accounts.loginFailure(refreshed, false, authError)
	}

	return r.withClient(ctx, refreshed, proxyURL, r.session.baseURL, func(ctx context.Context, client *Client) error {
		return r.applySession(ctx, client, credential, refreshed)
	})
}

// A refresh owns its working copy, timeout and client. The protocol controls
// cookie order and whether a renewed cookie survives a failed exchange.
func (r *credentialRefresh) withClient(ctx context.Context, refreshed *Credential, proxyURL, origin string, use func(context.Context, *Client) error) (*Credential, error) {
	r.accounts.updateLifecycle(refreshed, LifecycleRefreshing, "")
	if err := EnsureCredentialRuntimeIDsForURL(refreshed, r.random, origin); err != nil {
		authError := newAuthError("random_generation_failed", LifecycleActive, 0, false, true, "initialize browser identity", err)
		return r.accounts.loginFailure(refreshed, false, authError)
	}
	acquisitionContext, cancel := withAcquisitionTimeout(ctx, r.timeout)
	defer cancel()
	client, err := NewAcquisitionClient(refreshed.Persona, proxyURL, refreshed.Cookies, r.timeout, TLSOptionsFromContext(ctx))
	if err != nil {
		authError := newAuthError("client_initialization_failed", LifecycleActive, 0, true, false, "initialize browser client", err)
		return r.accounts.loginFailure(refreshed, false, authError)
	}
	defer client.CloseIdleConnections()
	defer client.CloseActiveAcquisitionConnections()

	if err := use(acquisitionContext, client); err != nil {
		if failure, ok := AsAuthError(err); ok {
			r.accounts.applyFailure(refreshed, failure, false)
		}
		return refreshed, err
	}
	refreshed.LastRefreshAt = r.accounts.timestamp()
	r.accounts.updateLifecycle(refreshed, LifecycleActive, "")
	return refreshed, nil
}

func (r *credentialRefresh) applyToken(ctx context.Context, client *Client, original, refreshed *Credential) error {
	if err := client.SetCookie(r.token.baseURL, "oai-did", refreshed.DeviceID); err != nil {
		authError := newAuthError("cookie_initialization_failed", LifecycleActive, 0, false, true, "initialize device cookie", err)
		return authError
	}

	region := browserRegionFlow{resolve: r.resolve}
	if err := region.prepare(ctx, client); err != nil {
		return err
	}

	tokenResponse, failure := r.token.exchange(ctx, client, refreshed.RefreshToken)
	if failure != nil {
		return failure
	}
	incomingIdentity := &Credential{
		AccessToken: strings.TrimSpace(tokenResponse.AccessToken),
		IDToken:     strings.TrimSpace(tokenResponse.IDToken),
	}
	PopulateCredentialIdentity(incomingIdentity)
	if credentialIdentityConflicts(original, incomingIdentity) {
		authError := newAuthError("identity_conflict", LifecycleReauthRequired, http.StatusConflict, false, true, "refreshed credential belongs to a different account", nil)
		return authError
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

	return nil
}

func (r *credentialRefresh) applySession(ctx context.Context, client *Client, original, refreshed *Credential) error {
	region := browserRegionFlow{resolve: r.resolve}
	if err := region.prepare(ctx, client); err != nil {
		return err
	}
	if err := client.SetCookie(r.session.baseURL, "oai-did", refreshed.DeviceID); err != nil {
		authError := newAuthError("cookie_initialization_failed", LifecycleActive, 0, false, true, "initialize device cookie", err)
		return authError
	}

	session, authError := r.session.refreshSessionToken(ctx, client)
	incomingIdentity := &Credential{
		Email:       strings.TrimSpace(session.User.Email),
		AccountID:   strings.TrimSpace(session.Account.ID),
		UserID:      strings.TrimSpace(session.User.ID),
		AccessToken: strings.TrimSpace(session.AccessToken),
	}
	PopulateCredentialIdentity(incomingIdentity)
	if credentialIdentityConflicts(original, incomingIdentity) {
		authError := newAuthError("identity_conflict", LifecycleReauthRequired, http.StatusConflict, false, true, "chatgpt session belongs to a different account", nil)
		return authError
	}
	refreshed.Cookies = client.ExportCookies()
	refreshed.Cookies, refreshed.SessionToken = normalizeSessionCookies(refreshed.Cookies)
	if authError != nil {
		return authError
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

	return nil
}
