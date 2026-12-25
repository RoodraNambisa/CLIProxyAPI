// Package sentinelcontract defines the boundary between a browser session
// and a computation provider. It owns no clients, runtime or account state.
package sentinelcontract

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

// ErrComputeUnavailable identifies an infrastructure failure even if it
// wraps a deadline. It carries no account lifecycle or retry policy.
var ErrComputeUnavailable = errors.New("sentinel computation unavailable")

// LoginFactory binds a single attempt to the caller's browser transport.
// Observers and local or remote runtime selection stay with the provider.
type LoginFactory func(LoginTransport, LoginOptions) (LoginSession, error)

type LoginSession interface {
	Token(context.Context, string) (string, error)
	Headers(context.Context, string) (LoginHeaders, error)
}

// LoginTransport is provided by the account client. Compute nodes never
// receive a browser client, credential, proxy or cookie jar.
type LoginTransport interface {
	Request(context.Context, map[string]any) (int, []byte, error)
	Commit(string) error
	TransportKey() string
	SDKFetcher() SDKFetcher
}

// LoginOptions describes the immutable browser profile selected for one
// authorization attempt. The caller retains ownership of Reader and Now.
type LoginOptions struct {
	BaseURL  string
	DeviceID string
	Persona  browserprofile.Persona
	Identity browserprofile.EnvironmentIdentity
	Locale   *browserprofile.Locale
	Timezone browserprofile.Timezone
	Reader   io.Reader
	Now      func() time.Time
}

// LoginHeaders contains the authentication headers derived from one
// LoginSession challenge. SOToken is present only when the challenge requires a
// Session Observer.
type LoginHeaders struct {
	Token   string
	SOToken string
}

// LoginError describes a rejected challenge. The account client translates
// it into its own lifecycle and retry vocabulary.
type LoginError struct {
	Code        string
	StatusCode  int
	Retryable   bool
	Interaction bool
	Message     string
	Cause       error
}

func (e *LoginError) Error() string { return e.Message }
func (e *LoginError) Unwrap() error { return e.Cause }

// SDKFetcher downloads one trusted SDK URL through the current
// credential's transport. Implementations must not return secret headers.
type SDKFetcher func(context.Context, string, int64) ([]byte, string, string, error)
