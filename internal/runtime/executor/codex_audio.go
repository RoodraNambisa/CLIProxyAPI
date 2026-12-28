package executor

import (
	"context"
	"net/http"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexaudio"
)

// Apply to the payload left by request policy, not the original history.
// Local attachment errors must not penalize a working credential.
func prepareCodexAudio(ctx context.Context, body []byte) ([]byte, error) {
	out, err := codexaudio.Normalize(ctx, body)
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
