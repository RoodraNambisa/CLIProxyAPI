package config

import (
	"maps"
	"slices"
	"strings"
)

// OAuthModelSetting changes only the advertised context window. Alias is the
// public model ID before credential prefixes are applied.
type OAuthModelSetting struct {
	Name             string `yaml:"name" json:"name"`
	Alias            string `yaml:"alias,omitempty" json:"alias,omitempty"`
	MaxContextLength int    `yaml:"max-context-length,omitempty" json:"max-context-length,omitempty"`
}

func (s OAuthModelSetting) GetMaxContextLength() int { return s.MaxContextLength }

// SanitizeOAuthSettings preserves the relative order of the last declaration
// of each name/alias pair, including channels written with different casing.
func (cfg *Config) SanitizeOAuthSettings() {
	if cfg == nil || len(cfg.OAuthSettings) == 0 {
		return
	}
	out := make(map[string][]OAuthModelSetting)
	for _, raw := range slices.Sorted(maps.Keys(cfg.OAuthSettings)) {
		channel := strings.ToLower(strings.TrimSpace(raw))
		if channel == "" || channel == "gemini-cli" {
			continue
		}
		out[channel] = append(out[channel], cfg.OAuthSettings[raw]...)
	}
	for channel, settings := range out {
		seen := make(map[[2]string]bool, len(settings))
		clean := make([]OAuthModelSetting, 0, len(settings))
		for i := len(settings) - 1; i >= 0; i-- {
			entry := settings[i]
			entry.Name = strings.TrimSpace(entry.Name)
			entry.Alias = strings.TrimSpace(entry.Alias)
			key := [2]string{strings.ToLower(entry.Name), strings.ToLower(entry.Alias)}
			if entry.Name == "" || seen[key] {
				continue
			}
			seen[key] = true
			clean = append(clean, entry)
		}
		if len(clean) == 0 {
			delete(out, channel)
			continue
		}
		slices.Reverse(clean)
		out[channel] = clean
	}
	cfg.OAuthSettings = out
}

// ResolveOAuthModelSetting gives the last exact public alias precedence over
// general rules for the public name or any canonical source ID.
func ResolveOAuthModelSetting(settings []OAuthModelSetting, id string, sources ...string) *OAuthModelSetting {
	id = strings.TrimSpace(id)
	var general *OAuthModelSetting
	for i := len(settings) - 1; i >= 0; i-- {
		entry := &settings[i]
		name, alias := strings.TrimSpace(entry.Name), strings.TrimSpace(entry.Alias)
		if name == "" {
			continue
		}
		if alias != "" {
			if strings.EqualFold(alias, id) {
				return entry
			}
			continue
		}
		if general == nil && (strings.EqualFold(name, id) || slices.ContainsFunc(sources, func(source string) bool { return strings.EqualFold(name, strings.TrimSpace(source)) })) {
			general = entry
		}
	}
	return general
}
