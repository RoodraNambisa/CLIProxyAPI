package claude

import (
	. "github.com/router-for-me/CLIProxyAPI/v6/internal/constant"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/translator"
)

func init() {
	translator.RegisterWithOptions(
		Claude,
		Interactions,
		func(model string, body []byte, stream bool, options translator.RequestOptions) []byte {
			return convertClaudeRequestToInteractions(model, body, stream, options.PreserveThinking)
		},
		interfaces.TranslateResponse{
			Stream:     ConvertInteractionsResponseToClaude,
			NonStream:  ConvertInteractionsResponseToClaudeNonStream,
			TokenCount: ClaudeTokenCount,
		},
	)
}
