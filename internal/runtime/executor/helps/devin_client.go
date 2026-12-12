package helps

import (
	"context"
	"net/http"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// The Connect request body contains the session token. Never replay the
// envelope across a redirect, even if the Authorization header is removed.
func NewDevinClient(ctx context.Context, cfg *config.Config, auth *coreauth.Auth) *http.Client {
	client := *NewProxyAwareHTTPClient(ctx, cfg, auth, 0)
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &client
}
