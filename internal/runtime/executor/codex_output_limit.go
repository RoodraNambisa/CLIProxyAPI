package executor

import (
	"strconv"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// The native subscription endpoint accepts positive budgets starting at 16.
// Read the translated value before applying any operator payload overrides.
func normalizeCodexOutputLimit(body []byte, auth *coreauth.Auth) []byte {
	if !util.JSONMayContainAnyField(body, "max_output_tokens", "max_completion_tokens", "max_tokens") {
		return body
	}
	// Native streaming WebSocket frames can arrive without traversing the Chat
	// or Responses request translator. Resolve aliases with the same precedence.
	if util.JSONMayContainAnyField(body, "max_tokens", "max_completion_tokens") {
		limit := gjson.GetBytes(body, "max_output_tokens")
		for _, key := range []string{"max_completion_tokens", "max_tokens"} {
			alias := gjson.GetBytes(body, key)
			if !alias.Exists() {
				continue
			}
			if limit.Type == gjson.Null && alias.Type == gjson.Number {
				limit = alias
				if next, err := sjson.SetRawBytes(body, "max_output_tokens", []byte(alias.Raw)); err == nil {
					body = next
				}
			}
			if next, err := sjson.DeleteBytes(body, key); err == nil {
				body = next
			}
		}
	}
	if codexAuthUsesAPIKey(auth) {
		return body
	}
	value := gjson.GetBytes(body, "max_output_tokens")
	if value.Type == gjson.Number {
		if n, err := strconv.ParseFloat(value.Raw, 64); err == nil && n >= 1 && n < 16 && float64(int(n)) == n {
			if out, errSet := sjson.SetBytes(body, "max_output_tokens", 16); errSet == nil {
				return out
			}
		}
	}
	return body
}
