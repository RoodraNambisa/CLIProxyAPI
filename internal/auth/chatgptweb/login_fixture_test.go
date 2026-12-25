package chatgptweb

import (
	"io"
	"time"

	sentinelcore "github.com/router-for-me/CLIProxyAPI/v6/internal/sentinel"
)

// Integration fixtures use the same provider as the executor. Tests of
// individual policies and lifetimes can inject a small session factory.
func newTestWebService(options Options) *Service {
	return NewService(options, sentinelcore.LoginProvider(nil))
}

func newTestLoginSession(client *Client, baseURL, authURL, deviceID string, reader io.Reader, now func() time.Time, start sentinelcore.ObserverStarter) (*loginSession, error) {
	source := loginSessionSource{baseURL: baseURL, authURL: authURL, random: reader, now: now, create: sentinelcore.LoginProvider(start)}
	return source.open(client, deviceID, BrowserEnvironmentIdentity{})
}
