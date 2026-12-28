package live

import (
	"encoding/json"
	"net/http"
	"strings"
)

const quicksilverIntent = "quicksilver"

// Voice can span several turns. A continuous session has no single turn
// transcript or tool context to forward. Keep only the bounded thread source.
func copyVoiceMetadata(dst, src http.Header) {
	const metadata = "X-Codex-Turn-Metadata"
	if ids := src.Values("Voice-Session-Id"); len(ids) == 1 && len(ids[0]) <= 256 && ids[0] != "" && strings.IndexFunc(ids[0], func(r rune) bool { return r < '!' || r > '~' || r == ',' }) < 0 {
		dst.Set("Voice-Session-Id", ids[0])
	}
	values := src.Values(metadata)
	if len(values) != 1 || len(values[0]) > 16<<10 {
		return
	}
	var source struct {
		ThreadSource string `json:"thread_source"`
	}
	if json.Unmarshal([]byte(values[0]), &source) != nil || len(source.ThreadSource) == 0 || len(source.ThreadSource) > 256 {
		return
	}
	encoded, err := json.Marshal(source)
	if err == nil {
		dst.Set(metadata, string(encoded))
	}
}
