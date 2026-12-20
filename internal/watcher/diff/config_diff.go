package diff

import (
	"fmt"
	"net/url"
	"reflect"
	"slices"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// BuildConfigChangeDetails computes a redacted, human-readable list of config changes.
// Secrets are never printed; only structural or non-sensitive fields are surfaced.
func BuildConfigChangeDetails(oldCfg, newCfg *config.Config) []string {
	changes := make([]string, 0, 16)
	if oldCfg == nil || newCfg == nil {
		return changes
	}

	// Keep the established log order, including the provider keys that
	// follow their global settings and the final compatibility section.
	changes = appendServerChanges(changes, oldCfg, newCfg)
	changes = appendUsageChanges(changes, oldCfg, newCfg)
	changes = appendCooldownChanges(changes, oldCfg, newCfg)
	changes = appendRequestLogChanges(changes, oldCfg, newCfg)
	changes = appendRequestChanges(changes, oldCfg, newCfg)
	changes = appendAuthMaintenanceChanges(changes, &oldCfg.AuthMaintenance, &newCfg.AuthMaintenance)
	changes = appendRoutingChanges(changes, &oldCfg.Routing, &newCfg.Routing)

	changes = appendClientKeyChanges(changes, &oldCfg.SDKConfig, &newCfg.SDKConfig)
	changes = appendGeminiKeyChanges(changes, "gemini", oldCfg.GeminiKey, newCfg.GeminiKey)
	changes = appendGeminiKeyChanges(changes, "interactions", oldCfg.InteractionsKey, newCfg.InteractionsKey)
	changes = appendClaudeKeyChanges(changes, oldCfg.ClaudeKey, newCfg.ClaudeKey)
	changes = appendUpstreamChanges(changes, oldCfg, newCfg)
	changes = appendChatGPTWebChanges(changes, oldCfg, newCfg)
	changes = appendImageChanges(changes, &oldCfg.Images, &newCfg.Images)
	if !reflect.DeepEqual(oldCfg.MetaKey, newCfg.MetaKey) {
		changes = append(changes, "meta-api-key: updated")
	}
	if !reflect.DeepEqual(oldCfg.XAIKey, newCfg.XAIKey) {
		changes = append(changes, "xai-api-key: updated")
	}
	changes = appendCodexKeyChanges(changes, oldCfg.CodexKey, newCfg.CodexKey)
	changes = appendOAuthChanges(changes, oldCfg, newCfg)
	changes = appendRemoteManagementChanges(changes, &oldCfg.RemoteManagement, &newCfg.RemoteManagement)
	changes = appendCompatibilityChanges(changes, oldCfg.OpenAICompatibility, newCfg.OpenAICompatibility)
	return appendVertexKeyChanges(changes, oldCfg.VertexCompatAPIKey, newCfg.VertexCompatAPIKey)
}

// Only use this for public scalar values. Compare before formatting so
// unchanged fields require no formatting or boxing.
func appendScalar[T bool | int | int64 | float64 | ~string](dst []string, format string, old, next T) []string {
	if old != next {
		dst = append(dst, fmt.Sprintf(format, old, next))
	}
	return dst
}

func appendClientKeyChanges(dst []string, old, next *config.SDKConfig) []string {
	if len(old.APIKeys) != len(next.APIKeys) {
		dst = append(dst, fmt.Sprintf("api-keys count: %d -> %d", len(old.APIKeys), len(next.APIKeys)))
	} else if !slices.Equal(trimStrings(old.APIKeys), trimStrings(next.APIKeys)) {
		dst = append(dst, "api-keys: values updated (count unchanged, redacted)")
	}
	if !reflect.DeepEqual(old.APIKeyGroups, next.APIKeyGroups) {
		dst = append(dst, "api-key-groups: access restrictions updated (keys redacted)")
	}
	return dst
}

func appendOAuthChanges(dst []string, old, next *config.Config) []string {
	exclusions, _ := DiffOAuthExcludedModelChanges(old.OAuthExcludedModels, next.OAuthExcludedModels)
	dst = append(dst, exclusions...)
	if !reflect.DeepEqual(old.OAuthSettings, next.OAuthSettings) {
		dst = append(dst, "oauth-settings: updated")
	}
	aliases, _ := DiffOAuthModelAliasChanges(old.OAuthModelAlias, next.OAuthModelAlias)
	return append(dst, aliases...)
}

func appendRemoteManagementChanges(dst []string, old, next *config.RemoteManagement) []string {
	dst = appendScalar(dst, "remote-management.allow-remote: %t -> %t", old.AllowRemote, next.AllowRemote)
	dst = appendScalar(dst, "remote-management.disable-control-panel: %t -> %t", old.DisableControlPanel, next.DisableControlPanel)
	dst = appendScalar(dst, "remote-management.disable-auto-update-panel: %t -> %t", old.DisableAutoUpdatePanel, next.DisableAutoUpdatePanel)
	dst = appendRedactedChange(dst, "remote-management.access-path", strings.TrimSpace(old.AccessPath), strings.TrimSpace(next.AccessPath))
	oldRepo, newRepo := strings.TrimSpace(old.PanelGitHubRepository), strings.TrimSpace(next.PanelGitHubRepository)
	if oldRepo != newRepo {
		dst = append(dst, fmt.Sprintf("remote-management.panel-github-repository: %s -> %s", formatURL(oldRepo), formatURL(newRepo)))
	}
	return appendRedactedChange(dst, "remote-management.secret-key", old.SecretKey, next.SecretKey)
}

func appendRedactedChange(dst []string, field, old, next string) []string {
	switch {
	case old == next:
		return dst
	case old == "":
		return append(dst, field+": created")
	case next == "":
		return append(dst, field+": deleted")
	default:
		return append(dst, field+": updated")
	}
}

func appendCompatibilityChanges(dst []string, old, next []config.OpenAICompatibility) []string {
	details := DiffOpenAICompatibility(old, next)
	if len(details) == 0 {
		return dst
	}
	dst = append(dst, "openai-compatibility:")
	for _, detail := range details {
		dst = append(dst, "  "+detail)
	}
	return dst
}

func trimStrings(in []string) []string {
	out := make([]string, len(in))
	for i := range in {
		out[i] = strings.TrimSpace(in[i])
	}
	return out
}

func equalStringMap(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

func formatProxyURL(raw string) string {
	return formatURL(raw)
}

func formatURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "<none>"
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "<redacted>"
	}
	host := strings.TrimSpace(parsed.Host)
	scheme := strings.TrimSpace(parsed.Scheme)
	if host == "" {
		// Allow host:port style without scheme.
		parsed2, err2 := url.Parse("http://" + trimmed)
		if err2 == nil {
			host = strings.TrimSpace(parsed2.Host)
		}
		scheme = ""
	}
	if host == "" {
		return "<redacted>"
	}
	if scheme == "" {
		return host
	}
	return scheme + "://" + host
}
