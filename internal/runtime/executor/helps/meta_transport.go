package helps

import (
	"context"
	"net/http"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Meta's Responses endpoint uses HTTP/1.1 on transports owned by the proxy.
func MetaClient(ctx context.Context, cfg *config.Config, a *coreauth.Auth) *http.Client {
	client := *NewProxyAwareHTTP1Client(ctx, cfg, a, 0)
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &client
}
