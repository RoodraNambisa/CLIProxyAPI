package executor

import (
	"net/http"
	"strings"
	"unsafe"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	openairesponses "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/openai/openai/responses"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

// The ChatGPT HTTP backend consumes replayed history. A public Responses
// endpoint addressed with an API key can instead reference a stored parent.
// Preserve only an explicit storage opt-in, before administrative overrides.
// Never infer storage consent from the use of a clock or a response ID.
func prepareCodexHTTPContinuation(auth *coreauth.Auth, baseURL string, from translator.Format, source, translated []byte) ([]byte, bool, error) {
	if from != translator.FormatOpenAIResponse {
		return translated, false, nil
	}
	api := codexAuthUsesAPIKey(auth) && baseURL != "" && !strings.Contains(strings.ToLower(baseURL), "/backend-api/codex")
	if !util.ContainsRequestToken(source, `"previous_response_id"`) &&
		(!api || !util.ContainsRequestToken(source, `"store"`)) && !util.ContainsRequestToken(source, `\u00`) {
		return translated, false, nil
	}
	raw := unsafe.String(unsafe.SliceData(source), len(source))
	keep := api && strings.TrimSpace(gjson.Get(raw, "previous_response_id").Str) != ""
	if api {
		if gjson.Get(raw, "store").Type == gjson.True && (keep || openairesponses.HasPersistentDeadline(source)) {
			next, err := helps.SetBoolIfDifferent(translated, "store", true)
			return next, keep, err
		}
		return translated, keep, nil
	}
	if gjson.Get(raw, "previous_response_id").Str != "" && openairesponses.HasPersistentDeadline(source) && !hasCodexReplayInput(gjson.Get(raw, "input")) {
		return nil, false, statusErr{
			code: http.StatusBadRequest, skipAuthResult: true,
			msg: `{"error":{"type":"invalid_request_error","code":"previous_response_not_found","param":"previous_response_id","message":"This Codex HTTP route needs the full conversation history. Resend the preceding output and the new input without previous_response_id."}}`,
		}
	}
	return translated, false, nil
}

// A tool result or configuration update alone cannot replace the stored turn.
func hasCodexReplayInput(input gjson.Result) bool {
	if !input.IsArray() {
		return false
	}
	history := false
	input.ForEach(func(_, item gjson.Result) bool {
		switch item.Get("type").Str {
		case "reasoning", "function_call", "custom_tool_call", "web_search_call", "computer_call", "compaction":
			history = true
		case "message", "":
			history = item.Get("role").Str == "assistant"
		}
		return !history
	})
	return history
}
