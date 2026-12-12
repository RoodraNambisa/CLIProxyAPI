package helps

import (
	"net/http"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// Standalone images are routed internally through Responses as well as the native endpoints.
// Only the handler's private metadata can identify the compatibility path.
func IsCodexStandaloneImage(opts core.Options) bool {
	maxResults, _ := opts.Metadata[core.ImageGenerationMaxResultsMetadataKey].(int)
	return maxResults > 0 || opts.SourceFormat.String() == "openai-image"
}

// The model catalog is authoritative for a native Lite route. Unknown slugs
// require an explicit protocol hint, even when their names resemble Lite models.
func ForcesHostedImageOnLite(body []byte, model string, headers http.Header, alt string) bool {
	if !coreauth.PayloadForcesHostedImageGeneration(body) || core.IsResponsesCompaction(body, alt) {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(headers.Get(CodexResponsesLiteHeader)), "true") || SnapshotCodexResponsesLite(body, nil, false).Enabled {
		return true
	}
	slug := thinking.ParseSuffix(model).ModelName
	return registry.CodexClientModelUsesResponsesLite(slug[strings.LastIndex(slug, "/")+1:])
}
