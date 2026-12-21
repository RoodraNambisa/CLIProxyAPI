package configaccess

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

// ConfiguredProvider builds a private immutable snapshot for one manager. Only
// counters for keys still present in its preceding snapshot can be carried over.
func ConfiguredProvider(cfg *sdkconfig.SDKConfig, previous []sdkaccess.Provider) sdkaccess.Provider {
	if cfg == nil {
		return nil
	}
	keys := normalizeKeys(cfg.APIKeys)
	if len(keys) == 0 {
		return nil
	}
	return newProvider(configured(previous), keys, cfg.APIKeyGroups)
}

func configured(chain []sdkaccess.Provider) *provider {
	for _, candidate := range chain {
		if p, ok := candidate.(*provider); ok {
			return p
		}
	}
	return nil
}

type provider struct {
	keys map[string]keyPolicy
}

type keyPolicy struct {
	providers            string
	used                 *atomic.Int64
	targeting            bool
	respectStatePolicy   bool
	respectRequestLimit  bool
	responseModelRewrite bool
	responseGuard        bool
}

func newProvider(previous *provider, keys []string, groups []sdkconfig.APIKeyGroup) *provider {
	policies := make(map[string]keyPolicy, len(keys))
	for _, key := range keys {
		var counter *atomic.Int64
		if previous != nil {
			counter = previous.keys[key].used
		}
		if counter == nil {
			counter = &atomic.Int64{}
		}
		policies[key] = keyPolicy{used: counter}
	}
	for _, group := range groups {
		key := strings.TrimSpace(group.APIKey)
		rule, ok := policies[key]
		if !ok {
			continue
		}
		rule.targeting = group.AllowCredentialTargeting
		rule.respectStatePolicy = group.CredentialTargetRespectStatePolicy
		rule.respectRequestLimit = group.CredentialTargetRespectRequestLimit
		rule.responseModelRewrite = group.CredentialTargetResponseModelRewrite
		rule.responseGuard = group.CredentialTargetResponseGuard
		if allowed := normalizeProviders(group.Providers); len(allowed) > 0 {
			rule.providers = strings.Join(allowed, ",")
		}
		policies[key] = rule
	}
	return &provider{keys: policies}
}

func (*provider) Identifier() string {
	return sdkaccess.DefaultAccessProviderName
}

func (p *provider) Authenticate(_ context.Context, r *http.Request) (*sdkaccess.Result, *sdkaccess.AuthError) {
	if p == nil || len(p.keys) == 0 || r == nil {
		return nil, sdkaccess.NewNotHandledError()
	}
	authHeader := r.Header.Get("Authorization")
	authHeaderGoogle := r.Header.Get("X-Goog-Api-Key")
	authHeaderAnthropic := r.Header.Get("X-Api-Key")
	queryKey := ""
	queryAuthToken := ""
	if r.URL != nil && r.URL.RawQuery != "" {
		query := r.URL.Query()
		queryKey = query.Get("key")
		queryAuthToken = query.Get("auth_token")
	}
	if authHeader == "" && authHeaderGoogle == "" && authHeaderAnthropic == "" && queryKey == "" && queryAuthToken == "" {
		return nil, sdkaccess.NewNoCredentialsError()
	}

	apiKey := extractBearerToken(authHeader)

	candidates := []struct {
		value  string
		source string
	}{
		{apiKey, "authorization"},
		{authHeaderGoogle, "x-goog-api-key"},
		{authHeaderAnthropic, "x-api-key"},
		{queryKey, "query-key"},
		{queryAuthToken, "query-auth-token"},
	}

	for _, candidate := range candidates {
		if candidate.value == "" {
			continue
		}

		key, target, policy, err := p.matchKey(candidate.value)
		if err != nil {
			return nil, err
		}
		if key == "" {
			continue
		}
		noteAPIKeyUse(policy.used, time.Now())
		return &sdkaccess.Result{Provider: p.Identifier(), Principal: key, Metadata: policy.metadata(candidate.source, target)}, nil
	}
	return nil, sdkaccess.NewInvalidCredentialError()
}

// Exact keys win. Otherwise choose the longest configured prefix since the
// separator can occur in both key material and credential aliases.
func (p *provider) matchKey(raw string) (string, string, keyPolicy, *sdkaccess.AuthError) {
	if policy, ok := p.keys[raw]; ok {
		return raw, "", policy, nil
	}
	const sep = sdkaccess.CredentialTargetSuffix
	for rest := raw; ; {
		end := strings.LastIndex(rest, sep)
		if end < 0 {
			return "", "", keyPolicy{}, nil
		}
		rest = raw[:end]
		policy, ok := p.keys[rest]
		if !ok {
			continue
		}
		if !policy.targeting {
			return "", "", keyPolicy{}, &sdkaccess.AuthError{Code: "credential_targeting_disabled", Message: "This API key does not allow credential targeting", StatusCode: http.StatusForbidden}
		}
		target, err := sdkaccess.NormalizeCredentialTarget(raw[end+len(sep):])
		if err != nil {
			return "", "", keyPolicy{}, &sdkaccess.AuthError{Code: "invalid_credential_target", Message: err.Error(), StatusCode: http.StatusBadRequest}
		}
		return rest, target, policy, nil
	}
}

func (rule keyPolicy) metadata(source, target string) map[string]string {
	metadata := map[string]string{"source": source}
	if rule.providers != "" {
		metadata[sdkaccess.MetadataAllowedProviders] = rule.providers
	}
	if target == "" {
		return metadata
	}
	metadata[sdkaccess.MetadataCredentialTarget] = target
	if rule.respectStatePolicy {
		metadata[sdkaccess.MetadataCredentialTargetRespectStatePolicy] = "true"
	}
	if rule.respectRequestLimit {
		metadata[sdkaccess.MetadataCredentialTargetRespectRequestLimit] = "true"
	}
	if rule.responseGuard {
		metadata[sdkaccess.MetadataCredentialTargetResponseGuard] = "true"
	}
	if rule.responseModelRewrite {
		metadata[sdkaccess.MetadataCredentialTargetResponseModelRewrite] = "true"
	}
	return metadata
}

func normalizeProviders(providers []string) []string {
	normalized := make([]string, 0, len(providers))
	seen := make(map[string]struct{}, len(providers))
	for _, rawProvider := range providers {
		provider := strings.ToLower(strings.TrimSpace(rawProvider))
		if provider == "all" || provider == "*" {
			return nil
		}
		if provider == "" {
			continue
		}
		if _, exists := seen[provider]; exists {
			continue
		}
		seen[provider] = struct{}{}
		normalized = append(normalized, provider)
	}
	return normalized
}

func extractBearerToken(header string) string {
	if header == "" {
		return ""
	}
	parts := strings.SplitN(header, " ", 2)
	if len(parts) != 2 {
		return header
	}
	if strings.ToLower(parts[0]) != "bearer" {
		return header
	}
	return strings.TrimSpace(parts[1])
}

func normalizeKeys(keys []string) []string {
	if len(keys) == 0 {
		return nil
	}
	normalized := make([]string, 0, len(keys))
	seen := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		trimmedKey := strings.TrimSpace(key)
		if trimmedKey == "" {
			continue
		}
		if _, exists := seen[trimmedKey]; exists {
			continue
		}
		seen[trimmedKey] = struct{}{}
		normalized = append(normalized, trimmedKey)
	}
	if len(normalized) == 0 {
		return nil
	}
	return normalized
}
