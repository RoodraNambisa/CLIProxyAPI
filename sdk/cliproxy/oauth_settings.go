package cliproxy

import (
	"maps"
	"slices"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Apply after alias projection, before prefix expansion. Do not mutate the
// shared provider catalog or change executor input/output limits.
func applyOAuthSettings(cfg *config.Config, provider, kind string, models []*ModelInfo) []*ModelInfo {
	if cfg == nil || len(cfg.OAuthSettings) == 0 || len(models) == 0 || kind == "apikey" || kind == "api_key" {
		return models
	}
	channel := coreauth.OAuthModelAliasChannel(provider, kind)
	settings := cfg.OAuthSettings[channel]
	if channel == "" || len(settings) == 0 {
		return models
	}
	var out []*ModelInfo
	for i, model := range models {
		if model == nil {
			continue
		}
		entry := config.ResolveOAuthModelSetting(settings, model.ID, model.UpstreamID, model.Name)
		if entry == nil || entry.MaxContextLength <= 0 || entry.MaxContextLength > config.MaxModelContextLength {
			continue
		}
		if out == nil {
			out = slices.Clone(models)
		}
		clone := *model
		clone.ContextLength = entry.MaxContextLength
		clone.MaxContextLength = entry.MaxContextLength
		out[i] = &clone
	}
	if out == nil {
		return models
	}
	return out
}

func changedOAuthSettingChannels(before, after *config.Config) []string {
	var previous, next map[string][]config.OAuthModelSetting
	if before != nil {
		previous = before.OAuthSettings
	}
	if after != nil {
		next = after.OAuthSettings
	}
	if len(previous)+len(next) == 0 {
		return nil
	}
	all := make(map[string][]config.OAuthModelSetting, len(previous)+len(next))
	maps.Copy(all, previous)
	maps.Copy(all, next)
	var providers []string
	for channel := range all {
		if !slices.Equal(previous[channel], next[channel]) {
			providers = append(providers, strings.ToLower(strings.TrimSpace(channel)))
		}
	}
	return providers
}
