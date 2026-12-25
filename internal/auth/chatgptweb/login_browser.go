package chatgptweb

import (
	"context"
	"io"
	"time"
)

type loginBrowser struct {
	authURL, sessionURL string
	random              io.Reader
	resolve             browserRegionResolver
}

func withAcquisitionTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if timeout <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, timeout)
}

// A new client and jar are created for each attempt. The caller closes
// active acquisitions before returning idle connections.
func (run *loginRun) open(ctx context.Context, credential *Credential, loginMethod LoginMethod, proxyURL string) (*Client, error) {
	var (
		client *Client
		err    error
	)
	loginCookies := credential.Cookies
	if loginMethod == LoginMethodAdvancedSecurityPasskey {
		// The challenge must belong to this attempt. Restore only the
		// device cookie to avoid binding it to an earlier session.
		loginCookies = nil
	}
	if run.selector != nil {
		client, err = newLoginClient(credential.Persona, loginCookies, run.selector, run.plan.Timeout, TLSOptionsFromContext(ctx))
	} else {
		client, err = NewAcquisitionClient(credential.Persona, proxyURL, loginCookies, run.plan.Timeout, TLSOptionsFromContext(ctx))
		if err == nil {
			client.loginRetry = &loginClientRetry{attempts: 1}
		}
	}

	return client, err
}

func (b *loginBrowser) setDeviceCookies(client *Client, deviceID string, loginMethod LoginMethod, pendingState LifecycleState) *AuthError {
	if err := client.SetCookie(b.authURL, "oai-did", deviceID); err != nil {
		return newAuthError("cookie_initialization_failed", pendingState, 0, false, true, "initialize device cookie", err)
	}
	if loginMethod == LoginMethodPasskey || loginMethod == LoginMethodAdvancedSecurityPasskey {
		if err := client.SetCookie(b.sessionURL, "oai-did", deviceID); err != nil {
			return newAuthError("cookie_initialization_failed", pendingState, 0, false, true, "initialize Passkey device cookie", err)
		}
	}
	return nil
}
