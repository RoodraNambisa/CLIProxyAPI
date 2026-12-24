package codex

import "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/callback"

type OAuthServer = callback.Server
type OAuthResult = callback.Result

// NewOAuthServer supplies the provider's redirect path and success page.
func NewOAuthServer(port int) *OAuthServer {
	return callback.New(port, callback.Pages{
		CallbackPath: "/auth/callback",
		PlatformURL:  "https://platform.openai.com",
		Success:      LoginSuccessHtml,
		SetupNotice:  SetupNoticeHtml,
	})
}
