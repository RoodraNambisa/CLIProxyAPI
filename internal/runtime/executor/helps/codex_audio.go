package helps

import (
	"net/url"
	"strings"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Codex OAuth uses the Codex wire contract. Compatible API-key gateways
// keep their own input schema unless they target the official endpoints.
func UsesResponsesAudio(auth *coreauth.Auth, baseURL string) bool {
	if auth != nil && !codexUsesAPIKeyAuth(auth) {
		return true
	}
	u, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.User != nil {
		return false
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if host == "chatgpt.com" {
		return strings.HasPrefix(u.Path+"/", "/backend-api/codex/")
	}
	if host == "api.openai.com" {
		return true
	}
	label, ok := strings.CutSuffix(host, ".api.openai.com")
	if !ok || len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
		return false
	}
	for _, c := range label {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}
