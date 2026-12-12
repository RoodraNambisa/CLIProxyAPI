package cmd

import (
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
)

// newAuthManager creates a new authentication manager instance with all supported
// authenticators and a file-based token store. It initializes authenticators for
// Codex, Claude, Antigravity, Kimi, xAI, and Copilot providers.
//
// Returns:
//   - *sdkAuth.Manager: A configured authentication manager instance
func newAuthManager() *sdkAuth.Manager {
	store := sdkAuth.GetTokenStore()
	manager := sdkAuth.NewManager(store,
		sdkAuth.NewCodexAuthenticator(),
		sdkAuth.NewClaudeAuthenticator(),
		sdkAuth.NewAntigravityAuthenticator(),
		sdkAuth.NewGoogleUltraAuthenticator(),
		sdkAuth.NewKimiAuthenticator(),
		sdkAuth.NewMetaAuthenticator(),
		sdkAuth.NewDevinAuthenticator(),
		sdkAuth.NewXAIAuthenticator(),
		sdkAuth.CopilotAuthenticator{},
	)
	return manager
}
