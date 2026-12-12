package helps

import (
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

// Control reasons are valid only on the socket that accepted the matching
// submission. Never hide an explicit upstream error behind a control reason.
func CodexControlTerminal(kind string, payload []byte, progress core.WebsocketProgress) bool {
	if !progress.Interrupted && !progress.Continue {
		return false
	}
	if !gjson.ValidBytes(payload) || CodexTerminalErrorNode(payload).Exists() || CodexTerminalHTTPStatus(payload) != 0 {
		return false
	}
	switch kind {
	case "response.cancelled", "response.canceled":
		return progress.Interrupted
	case "response.incomplete", "response.done", "response.completed":
		reason := gjson.GetBytes(payload, "response.incomplete_details.reason").Str
		status := gjson.GetBytes(payload, "response.status").Str
		return progress.Continue && reason == "steered" || progress.Interrupted && (reason == "interrupted" || status == "cancelled" || status == "canceled")
	}
	return false
}
