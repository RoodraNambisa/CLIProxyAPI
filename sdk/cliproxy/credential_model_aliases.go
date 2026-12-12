package cliproxy

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Credential aliases shadow only the same public alias. Keep the remaining
// channel mappings and preserve the existing fork and display-name behavior.
func applyCredentialModelAliases(cfg *config.Config, a *coreauth.Auth, provider, kind string, models []*ModelInfo) []*ModelInfo {
	channel := coreauth.OAuthModelAliasChannel(provider, kind)
	if channel == "" || len(models) == 0 {
		return models
	}
	local := a.CredentialModelAliases()
	if len(local) == 0 {
		return applyOAuthModelAlias(cfg, provider, kind, models)
	}
	if cfg != nil {
		seen := make(map[string]bool, len(local))
		for _, entry := range local {
			seen[strings.ToLower(entry.Alias)] = true
		}
		for _, entry := range cfg.OAuthModelAlias[channel] {
			if !seen[strings.ToLower(strings.TrimSpace(entry.Alias))] {
				local = append(local, entry)
			}
		}
	}
	return applyOAuthAliasEntries(local, models)
}
