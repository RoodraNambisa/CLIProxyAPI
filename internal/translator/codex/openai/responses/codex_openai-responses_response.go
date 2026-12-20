package responses

import (
	"bytes"
	"context"

	"github.com/tidwall/gjson"
)

// ConvertCodexResponseToOpenAIResponses restores SSE separators stripped by
// the Codex line scanner. Model rewriting and bootstrap buffering can join
// consecutive chunks before the HTTP or WebSocket handler sees them.
func ConvertCodexResponseToOpenAIResponses(_ context.Context, _ string, _, _, rawJSON []byte, _ *any) [][]byte {
	if bytes.HasSuffix(rawJSON, []byte("\n\n")) || bytes.HasSuffix(rawJSON, []byte("\r\n\r\n")) {
		return [][]byte{rawJSON}
	}
	if data, ok := bytes.CutPrefix(rawJSON, []byte("data:")); ok {
		data = bytes.TrimSpace(data)
		out := make([]byte, 0, len(data)+len("data: \n\n"))
		out = append(out, "data: "...)
		out = append(out, data...)
		return [][]byte{append(out, '\n', '\n')}
	}
	if (bytes.HasPrefix(rawJSON, []byte("event:")) || bytes.HasPrefix(rawJSON, []byte("id:")) ||
		bytes.HasPrefix(rawJSON, []byte("retry:")) || bytes.HasPrefix(rawJSON, []byte(":"))) &&
		bytes.IndexAny(rawJSON, "\r\n") < 0 {
		out := make([]byte, len(rawJSON)+1)
		copy(out, rawJSON)
		out[len(rawJSON)] = '\n'
		return [][]byte{out}
	}
	return [][]byte{rawJSON}
}

// ConvertCodexResponseToOpenAIResponsesNonStream builds a single Responses JSON
// from a non-streaming OpenAI Chat Completions response.
func ConvertCodexResponseToOpenAIResponsesNonStream(_ context.Context, _ string, _, _, rawJSON []byte, _ *any) []byte {
	rootResult := gjson.ParseBytes(rawJSON)
	// Preserve both complete and partial terminal responses.
	responseType := rootResult.Get("type").String()
	if responseType != "response.completed" && responseType != "response.incomplete" {
		return []byte{}
	}
	responseResult := rootResult.Get("response")
	return []byte(responseResult.Raw)
}
