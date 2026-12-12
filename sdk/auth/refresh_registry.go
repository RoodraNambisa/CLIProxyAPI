package auth

import (
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func init() {
	registerRefreshLead("codex", func() Authenticator { return NewCodexAuthenticator() })
	registerRefreshLead("claude", func() Authenticator { return NewClaudeAuthenticator() })
	registerRefreshLead("antigravity", func() Authenticator { return NewAntigravityAuthenticator() })
	registerRefreshLead("google-ultra", NewGoogleUltraAuthenticator)
	// Devin sessions are permanent. Refresh profile and quota observations only.
	cliproxyauth.RegisterRefreshLeadProvider("devin", func() *time.Duration { lead := time.Hour; return &lead })
	registerRefreshLead("kimi", func() Authenticator { return NewKimiAuthenticator() })
	registerRefreshLead("copilot", func() Authenticator { return CopilotAuthenticator{} })
	registerRefreshLead("xai", func() Authenticator { return NewXAIAuthenticator() })
	cliproxyauth.RegisterRefreshLeadProvider(chatgptwebauth.Provider, func() *time.Duration {
		lead := chatgptwebauth.DefaultRefreshLead
		return &lead
	})
}

func registerRefreshLead(provider string, factory func() Authenticator) {
	cliproxyauth.RegisterRefreshLeadProvider(provider, func() *time.Duration {
		if factory == nil {
			return nil
		}
		auth := factory()
		if auth == nil {
			return nil
		}
		return auth.RefreshLead()
	})
}
