package cliproxy

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Credential aliases shadow only the same public alias. Keep the remaining
// channel mappings and preserve the existing fork and display-name behavior.
func effectiveAliases(cfg *config.Config, a *coreauth.Auth, channel string) []config.OAuthModelAlias {
	if channel == "" {
		return nil
	}
	local := a.CredentialModelAliases()
	if len(local) == 0 && cfg != nil {
		return cfg.OAuthModelAlias[channel]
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
	return local
}

// Resolve explicit pre-retirement aliases before ordinary exclusion and
// prefix handling. Never advertise a retired model to an unconfigured client.
func includeLegacyAliases(models []*ModelInfo, aliases []config.OAuthModelAlias, provider, plan string) []*ModelInfo {
	for _, entry := range aliases {
		if strings.TrimSpace(entry.Alias) == "" || strings.EqualFold(strings.TrimSpace(entry.Alias), strings.TrimSpace(entry.Name)) {
			continue
		}
		legacy := registry.LegacyModelAlias(provider, entry.Name, plan)
		if legacy == nil {
			continue
		}
		found := false
		for _, m := range models {
			if m != nil && strings.EqualFold(m.ID, legacy.ID) {
				found = true
				break
			}
		}
		if !found {
			models = append(models, legacy)
		}
	}
	return models
}
