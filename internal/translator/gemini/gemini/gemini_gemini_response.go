package gemini

import (
	"bytes"
	"context"

	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	geministream "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/gemini/stream"
	"github.com/tidwall/sjson"
)

// PassthroughGeminiResponseStream restores filtered counters once on clean SSE
// completion when no unfiltered usage arrived with or after the finish reason.
func PassthroughGeminiResponseStream(ctx context.Context, _ string, _, _, rawJSON []byte, param *any) [][]byte {
	if bytes.HasPrefix(rawJSON, []byte("data:")) {
		rawJSON = bytes.TrimSpace(rawJSON[5:])
	}
	var state *geministream.Usage
	if param != nil {
		if *param == nil {
			*param = &geministream.Usage{}
		}
		state, _ = (*param).(*geministream.Usage)
	}
	if bytes.Equal(rawJSON, []byte("[DONE]")) {
		if state == nil || state.FinishReason == "" || state.Authoritative || !state.Metadata.Exists() {
			return nil
		}
		if ctx != nil {
			if alt, _ := ctx.Value("alt").(string); alt != "" && alt != "sse" {
				return nil
			}
		}
		out, _ := sjson.SetRawBytes([]byte(`{}`), "usageMetadata", []byte(state.Metadata.Raw))
		if state.ModelVersion != "" {
			out, _ = sjson.SetBytes(out, "modelVersion", state.ModelVersion)
		}
		if state.ResponseID != "" {
			out, _ = sjson.SetBytes(out, "responseId", state.ResponseID)
		}
		state.Authoritative = true
		return [][]byte{out}
	}
	if state != nil {
		state.Observe(rawJSON)
		state.ObserveIdentity(rawJSON)
	}
	return [][]byte{rawJSON}
}

// PassthroughGeminiResponseNonStream forwards Gemini responses unchanged.
func PassthroughGeminiResponseNonStream(_ context.Context, _ string, originalRequestRawJSON, requestRawJSON, rawJSON []byte, _ *any) []byte {
	return rawJSON
}

func GeminiTokenCount(ctx context.Context, count int64) []byte {
	return translatorcommon.GeminiTokenCountJSON(count)
}
