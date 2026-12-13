package config

import (
	"fmt"
	"strings"
)

// NormalizeAPIKeyGroups validates provider restrictions against configured API keys.
func NormalizeAPIKeyGroups(groups []APIKeyGroup, apiKeys []string) ([]APIKeyGroup, error) {
	return normalizeAPIKeyGroups(groups, apiKeys, false)
}

// PruneAPIKeyGroups normalizes restrictions while removing mappings for deleted API keys.
func PruneAPIKeyGroups(groups []APIKeyGroup, apiKeys []string) ([]APIKeyGroup, error) {
	return normalizeAPIKeyGroups(groups, apiKeys, true)
}

func normalizeAPIKeyGroups(groups []APIKeyGroup, apiKeys []string, pruneUnknown bool) ([]APIKeyGroup, error) {
	if len(groups) == 0 {
		return nil, nil
	}
	configuredKeys := make(map[string]struct{}, len(apiKeys))
	for _, rawKey := range apiKeys {
		if key := strings.TrimSpace(rawKey); key != "" {
			configuredKeys[key] = struct{}{}
		}
	}
	seenKeys := make(map[string]struct{}, len(groups))
	normalized := make([]APIKeyGroup, 0, len(groups))
	for index, group := range groups {
		key := strings.TrimSpace(group.APIKey)
		if key == "" {
			return nil, fmt.Errorf("api-key-groups contains an empty api-key")
		}
		if _, exists := configuredKeys[key]; !exists {
			if pruneUnknown {
				continue
			}
			return nil, fmt.Errorf("api-key-groups[%d] references unknown api-key", index)
		}
		if _, exists := seenKeys[key]; exists {
			return nil, fmt.Errorf("api-key-groups[%d] contains duplicate api-key", index)
		}
		seenKeys[key] = struct{}{}
		if errAdmission := (&Config{SDKConfig: SDKConfig{APIKeyGroups: []APIKeyGroup{group}}}).ValidateAdmission(); errAdmission != nil {
			return nil, errAdmission
		}

		name, errName := NormalizeAPIKeyName(group.Name)
		if errName != nil {
			return nil, errName
		}
		providers := make([]string, 0, len(group.Providers))
		seenProviders := make(map[string]struct{}, len(group.Providers))
		unrestricted := false
		for _, rawProvider := range group.Providers {
			provider := strings.ToLower(strings.TrimSpace(rawProvider))
			if provider == "" {
				continue
			}
			if provider == "all" || provider == "*" {
				unrestricted = true
				break
			}
			if _, exists := seenProviders[provider]; exists {
				continue
			}
			seenProviders[provider] = struct{}{}
			providers = append(providers, provider)
		}
		if unrestricted {
			providers = nil
		}
		allowed, errAllowed := normalizeAPIKeyPriorities(group.AllowedPriorities)
		if errAllowed != nil {
			return nil, errAllowed
		}
		excluded, errExcluded := normalizeAPIKeyPriorities(group.ExcludedPriorities)
		if errExcluded != nil {
			return nil, errExcluded
		}
		if group.ConcurrencyLimit == 0 && group.RPMLimit == 0 && group.Queue == (AdmissionQueue{}) && name == "" && len(providers) == 0 && len(allowed) == 0 && len(excluded) == 0 && !group.AllowCredentialTargeting && !group.CredentialTargetRespectStatePolicy && !group.CredentialTargetRespectRequestLimit && !group.CredentialTargetResponseModelRewrite && !group.CredentialTargetResponseGuard {
			continue
		}
		group.APIKey, group.Name, group.Providers = key, name, providers
		group.AllowedPriorities, group.ExcludedPriorities = allowed, excluded
		normalized = append(normalized, group)
	}
	if len(normalized) == 0 {
		return nil, nil
	}
	return normalized, nil
}

// NormalizeOAuthExcludedModels cleans provider -> excluded models mappings by normalizing provider keys
// and applying model exclusion normalization to each entry.
func NormalizeOAuthExcludedModels(entries map[string][]string) map[string][]string {
	if len(entries) == 0 {
		return nil
	}
	out := make(map[string][]string, len(entries))
	for provider, models := range entries {
		key := strings.ToLower(strings.TrimSpace(provider))
		if key == "" || key == "gemini-cli" {
			continue
		}
		normalized := NormalizeExcludedModels(models)
		if len(normalized) == 0 {
			continue
		}
		out[key] = normalized
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
