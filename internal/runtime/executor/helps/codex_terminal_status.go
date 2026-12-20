package helps

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps/codexterminal"
	"github.com/tidwall/gjson"
)

// CodexTerminalErrorNode accepts the response envelope and its top-level alias.
func CodexTerminalErrorNode(payload []byte) gjson.Result {
	return codexterminal.ErrorNode(payload)
}

// CodexTerminalHTTPStatus reads explicit error statuses without inferring from
// message text. Outer transport status takes precedence over nested details.
func CodexTerminalHTTPStatus(payload []byte) int {
	return codexterminal.Inspect(payload).HTTPStatus
}

// CodexResponseEventType recognizes an untyped error without reclassifying
// a typed data event containing arbitrary tool or assistant output.
func CodexResponseEventType(payload []byte) string {
	if kind := strings.TrimSpace(gjson.GetBytes(payload, "type").String()); kind != "" {
		return kind
	}
	if !gjson.ValidBytes(payload) {
		return ""
	}
	if failure := CodexTerminalErrorNode(payload); failure.IsObject() || strings.TrimSpace(failure.Str) != "" {
		return "error"
	}
	if strings.TrimSpace(gjson.GetBytes(payload, "code").String()) != "" && strings.TrimSpace(gjson.GetBytes(payload, "message").Str) != "" {
		return "error"
	}
	return ""
}
