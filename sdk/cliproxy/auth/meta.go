package auth

import (
	"strings"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/tidwall/gjson"
)

// A waiter may observe the installation produced by its own device grant.
// Never reuse the result across file replacement, disablement or proxy edits.
func metaMintAlreadyInstalled(current, expected *Auth) bool {
	if current == nil || expected == nil || expected.Provider != "meta" || current.Provider != "meta" || current.ID != expected.ID || current.Disabled || current.Status == StatusDisabled || current.ProxyURL != expected.ProxyURL || expected.requestRefreshFamilyID == "" || current.requestRefreshFamilyID != expected.requestRefreshFamilyID {
		return false
	}
	grant := authMetadataString(expected, "dca_token")
	return grant != "" && grant == authMetadataString(current, "dca_token") && authMetadataString(expected, "api_key") == "" && authMetadataString(current, "api_key") != ""
}

func metaSubscriptionLimited(body string) bool {
	msg := strings.ToLower(gjson.Get(body, "error.message").String())
	code := strings.ToLower(gjson.Get(body, "error.code").String())
	return strings.Contains(msg, "subscription quota") || strings.Contains(msg, "quota exhausted") || ((code == "rate_limit_exceeded" || strings.Contains(code, "quota")) && gjson.Get(body, "error.resets_at").Exists())
}

func resolveMetaAPIKeyConfig(cfg *internalconfig.Config, auth *Auth) *internalconfig.MetaKey {
	if cfg == nil {
		return nil
	}
	if auth != nil {
		if ref, ok := cfg.APICredentialByID(auth.Attributes["config_id"]); ok {
			if value, ok := ref.Value.(*internalconfig.MetaKey); ok {
				return value
			}
		}
	}
	return resolveAPIKeyConfigExact(cfg.MetaKey, auth)
}

// Muse Code's auxiliary calls do not name a model. Preserve account-wide
// exclusions by requiring at least one registered model on the credential.
func supportsMuseCode(a *Auth) bool {
	if a == nil || a.Provider != "meta" {
		return false
	}
	count, _ := registry.GetGlobalRegistry().ClientModelCount(a.ID)
	return count > 0
}
