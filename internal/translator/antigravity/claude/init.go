package claude

import (
	"context"

	. "github.com/router-for-me/CLIProxyAPI/v6/internal/constant"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/translator"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func init() {
	translator.RegisterWithContext(
		Claude,
		Antigravity,
		func(ctx context.Context, model string, body []byte, _ bool, _ sdktranslator.RequestOptions) []byte {
			return PolicyFromContext(ctx).translateRequest(model, body)
		},
		interfaces.TranslateResponse{
			Stream:     ConvertAntigravityResponseToClaude,
			NonStream:  ConvertAntigravityResponseToClaudeNonStream,
			TokenCount: ClaudeTokenCount,
		},
	)
}
