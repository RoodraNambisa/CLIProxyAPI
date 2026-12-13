package helps

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// CodexRefreshGrant accepts the aliases used by management imports. An
// explicit empty field must not resurrect a stale login storage grant.
func CodexRefreshGrant(auth *cliproxyauth.Auth) string {
	return auth.CodexRefreshGrant()
}

// ApplyCodexRefresh applies the same identity checks as journal reconciliation.
func ApplyCodexRefresh(auth *cliproxyauth.Auth, data *codex.CodexTokenData) (*cliproxyauth.Auth, error) {
	return cliproxyauth.ApplyCodexRefresh(auth, data)
}
