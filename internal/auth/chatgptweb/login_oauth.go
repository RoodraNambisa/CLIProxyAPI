package chatgptweb

import (
	"context"
	"strings"
)

type oauthLogin struct {
	accounts *credentialLifecycle
	mailbox  api798Mailbox
	flow     authorizationFlow
}

// Only the outer exchange can update a credential. Redirects and
// verification return a code or a failure, never a partially written account.
func (o *oauthLogin) run(ctx context.Context, client *Client, credential *Credential, loginMethod LoginMethod, pendingState LifecycleState, relogin bool, beginObserver SentinelObserverStarter) (*Credential, error) {
	deviceID := strings.TrimSpace(credential.DeviceID)
	var api798Session *api798MailboxSession
	if loginMethod == LoginMethodAPI798 {
		var authError *AuthError
		api798Session, authError = o.mailbox.open(credential.API798URL, credential.Email)
		if authError != nil {
			return o.accounts.loginFailure(credential, relogin, authError)
		}
		defer api798Session.close()
		if authError = api798Session.prepare(ctx); authError != nil {
			return o.accounts.loginFailure(credential, relogin, authError)
		}
	}

	attempt := loginAuthorization{
		client: client, pending: pendingState, method: loginMethod, mailbox: api798Session, deviceID: deviceID,
		email: credential.Email,
	}
	if loginMethod == LoginMethodAPI798 {
		attempt.beginObserver = beginObserver
	} else {
		attempt.password, attempt.totpSecret = credential.Password, credential.TOTPSecret
	}
	tokens, failure := o.flow.exchange(ctx, &attempt, ResolveCredentialBrowserEnvironment(credential, ""))
	if failure != nil {
		return o.accounts.loginFailure(credential, relogin, failure)
	}
	// A completed exchange may coincide with its acquisition deadline.
	// The caller arbitrates cancellation and version checks before storage.
	o.accounts.recordOAuthLogin(credential, client, tokens, relogin)
	return credential, nil
}

func (a *credentialLifecycle) recordOAuthLogin(credential *Credential, client *Client, tokens tokenPayload, relogin bool) {
	credential.AccessToken = tokens.AccessToken
	credential.RefreshToken = tokens.RefreshToken
	credential.IDToken = tokens.IDToken
	credential.RefreshStrategy = RefreshStrategyWebOAuthRT
	credential.CredentialMode = CredentialModeNative
	credential.Expired = tokenExpiryString(tokens.AccessToken, tokens.IDToken)
	PopulateCredentialIdentity(credential)
	credential.Cookies = client.ExportCookies()
	credential.Cookies, credential.SessionToken = normalizeSessionCookies(credential.Cookies)
	credential.Persona = client.Persona()
	now := a.timestamp()
	credential.LastLoginAt = now
	if relogin {
		credential.LastReloginAt = now
	}
	a.updateLifecycle(credential, LifecycleActive, "")
}
