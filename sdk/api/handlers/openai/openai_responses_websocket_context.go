package openai

import (
	"bytes"
	"errors"
	"net/http"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func normalizeResponsesWebsocketRequestWithContext(raw, previous, output []byte, lastResponseID string, incremental bool) ([]byte, []byte, *interfaces.ErrorMessage) {
	previousID := strings.TrimSpace(gjson.GetBytes(raw, "previous_response_id").String())
	previousWasIncremental := strings.TrimSpace(gjson.GetBytes(previous, "previous_response_id").String()) != ""
	requestType := strings.TrimSpace(gjson.GetBytes(raw, "type").String())
	replayRequired := func() ([]byte, []byte, *interfaces.ErrorMessage) {
		return nil, previous, &interfaces.ErrorMessage{StatusCode: http.StatusBadRequest, Error: executor.NewUpstreamWebsocketReplayRequiredError()}
	}
	if strings.HasPrefix(previousID, executor.LocalCompactionResponsePrefix) {
		return replayRequired()
	}
	if previousID != "" && (!incremental || len(previous) == 0) {
		// Local HTTP history may replace a previous_response_id only when that
		// history is complete and belongs to exactly the referenced response.
		if previousWasIncremental || lastResponseID == "" || previousID != lastResponseID {
			return replayRequired()
		}
	}
	if previousWasIncremental && previousID == "" {
		if requestType == wsRequestTypeCreate {
			input := gjson.Get(websocketTranscriptView(raw), "input")
			if !input.IsArray() {
				return normalizeResponsesWebsocketRequestWithMode(raw, previous, output, incremental)
			}
			// A new full create is self-contained. Never append the last partial
			// request as though it were the entire conversation.
			normalized := normalizeWebsocketEnvelope(raw, previous, input, true)
			return normalized, bytes.Clone(normalized), nil
		}
		if requestType == wsRequestTypeAppend {
			if !incremental || lastResponseID == "" {
				return replayRequired()
			}
			var err error
			raw, err = sjson.SetBytes(raw, "previous_response_id", lastResponseID)
			if err != nil {
				return replayRequired()
			}
		}
	}
	return normalizeResponsesWebsocketRequestWithMode(raw, previous, output, incremental)
}

// A warmup is a local parent, not an ordinary create. Even compaction and
// historical tool items in the new delta must retain its tool declarations.
func normalizePrewarmFollowup(payload []byte, parent *responsesWebsocketConversation) ([]byte, []byte, *interfaces.ErrorMessage) {
	input := gjson.Get(websocketTranscriptView(payload), "input")
	if !input.IsArray() {
		return nil, nil, &interfaces.ErrorMessage{StatusCode: http.StatusBadRequest, Error: errors.New("websocket warmup continuation requires an input array")}
	}
	merged, err := mergeResponsesWebsocketInput(payload, parent.lastRequest, nil, input)
	if err != nil {
		return nil, nil, &interfaces.ErrorMessage{StatusCode: http.StatusBadRequest, Error: err}
	}
	return merged, bytes.Clone(merged), nil
}

// We never retain earlier instructions. A fork may use the last request's
// defaults only while they are still the same as its parent's defaults.
func sharedBranchDefaults(previous, current []byte) bool {
	a, b := websocketTranscriptView(previous), websocketTranscriptView(current)
	for _, key := range []string{"instructions", "prompt_cache_key", "client_metadata.cpa_session_instructions"} {
		if gjson.Get(a, key).Raw != gjson.Get(b, key).Raw {
			return false
		}
	}
	return true
}
