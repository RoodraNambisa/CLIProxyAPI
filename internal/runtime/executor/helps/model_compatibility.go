package helps

import (
	// Keep built-in compatibility transforms available to standalone executors.
	_ "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/claude/openai/chat-completions"
	_ "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/claude/openai/responses"
	_ "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/codex/claude"
	_ "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/gemini/claude"
	_ "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/interactions/claude"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

// TranslationOptions keeps the selected attempt's model and history policy
// together. A registry fallback cannot enable compatibility by itself.
func TranslationOptions(req core.Request) translator.RequestOptions {
	if info, ok := auth.ResolvedAPIKeyModelInfo(req); ok {
		return translator.RequestOptions{ModelInfo: info, PreserveThinking: info.IsCompat}
	}
	return translator.RequestOptions{ModelInfo: auth.ScopedModelInfo(req)}
}

// TranslateRequestWithAPIKeyModelCompatibility adapts callers that only
// supply the history policy. Converters own the protocol-specific behavior.
func TranslateRequestWithAPIKeyModelCompatibility(from, to translator.Format, model string, payload []byte, stream, isCompat bool) []byte {
	return translator.Default().TranslateRequestWithOptions(from, to, model, payload, stream, translator.RequestOptions{PreserveThinking: isCompat})
}
