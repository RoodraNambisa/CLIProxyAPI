package executor

import (
	"net/http"
	"sort"
	"strings"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
	"golang.org/x/net/http/httpguts"
)

// Copy only the response selection directives. An explicitly configured
// credential header wins, and no slice aliases the incoming request.
func fillCodexSelectionHeaders(target, source http.Header) {
	if len(source) == 0 || target == nil {
		return
	}
	for _, name := range []string{"X-Codex-Exclude", "X-Codex-Exclude-Stream-Fields"} {
		var keys []string
		for k := range source {
			if strings.EqualFold(k, name) {
				keys = append(keys, k)
			}
		}
		if len(keys) == 0 || headerValueCaseInsensitive(target, name) != "" {
			continue
		}
		if len(keys) > 1 {
			sort.Strings(keys)
		}
		for _, k := range keys {
			for _, v := range source[k] {
				if v = strings.TrimSpace(v); v != "" && httpguts.ValidHeaderFieldValue(v) {
					target.Add(name, v)
				}
			}
		}
	}
}

// Capture aliases before policy projection. After this point the original
// client headers must never be copied back onto the upstream request.
func fillCodexProtocolHeaders(target, source http.Header) {
	if len(source) == 0 || target == nil {
		return
	}
	fillCodexSelectionHeaders(target, source)
	for _, key := range []string{"X-Codex-Window-Id", "Thread-Id", "X-Codex-Parent-Thread-Id", "X-Codex-Installation-Id", "X-Client-Request-Id", "X-Codex-Turn-Metadata"} {
		if value := firstCodexHeaderValue(key, source); value != "" && httpguts.ValidHeaderFieldValue(value) && headerValueCaseInsensitive(target, key) == "" {
			target.Set(key, value)
		}
	}
}

// Build the subscription routing hint from the actual outgoing model and tier.
func applyCodexRouteHint(headers http.Header, auth *coreauth.Auth, body []byte) {
	if headers == nil || codexAuthUsesAPIKey(auth) {
		return
	}
	const key = "X-Codex-Routing-Hint"
	if codexCustomHeaderValue(auth, key) != "" {
		return
	}
	deleteHeaderCaseInsensitive(headers, key)
	model := gjson.GetBytes(body, "model")
	if model.Type != gjson.String || !validCodexHintToken(model.Str) {
		return
	}
	hint := "model=" + model.Str
	if tier := gjson.GetBytes(body, "service_tier"); tier.Type == gjson.String && validCodexHintToken(tier.Str) {
		hint += ";tier=" + tier.Str
	}
	headers.Set(key, hint)
}

func validCodexHintToken(value string) bool {
	return value != "" && len(value) <= 512 && !strings.ContainsAny(value, ";=, \t") && httpguts.ValidHeaderFieldValue(value)
}
