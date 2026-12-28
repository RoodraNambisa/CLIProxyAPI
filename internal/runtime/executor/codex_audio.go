package executor

import (
	"context"
	"net/http"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexaudio"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Apply to the payload left by request policy, not the original history.
// Local attachment errors must not penalize a working credential.
func prepareCodexAudio(ctx context.Context, body []byte, auth *coreauth.Auth, baseURL string) ([]byte, error) {
	if !codexaudio.MayContainAudio(body) {
		return body, nil
	}
	normalize := codexaudio.Normalize
	if helps.UsesResponsesAudio(auth, baseURL) {
		normalize = codexaudio.NormalizeResponses
	}
	out, err := normalize(ctx, body)
	if err == nil {
		return out, nil
	}
	if cause := context.Cause(ctx); cause != nil {
		return nil, cause
	}
	invalid := codexStreamStatusErr(http.StatusBadRequest, err.Error(), "invalid_audio_data", "invalid_request_error", nil)
	invalid.skipAuthResult = true
	return nil, invalid
}
