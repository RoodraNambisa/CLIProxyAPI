package openai

import (
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

func TestLocalCompactionWebsocketContinuation(t *testing.T) {
	prev := []byte(`{"model":"m","input":[{"type":"additional_tools","tools":[]},{"role":"user","content":"discard"},{"type":"compaction_trigger"}]}`)
	output := []byte(`[{"type":"compaction","id":"cmp_ag_compact_a","encrypted_content":"cpa-compact-v1:fixture"}]`)
	raw := []byte(`{"type":"response.append","input":[{"role":"user","content":"next"}]}`)
	req, _, err := normalizeResponsesWebsocketRequestWithContext(raw, prev, output, "resp_ag_compact_a", true)
	if err != nil || strings.Contains(string(req), "discard") || gjson.GetBytes(req, "input.1.type").Str != "compaction" || gjson.GetBytes(req, "input.2.content").Str != "next" {
		t.Fatalf("%v %s", err, req)
	}
	_, _, err = normalizeResponsesWebsocketRequestWithContext([]byte(`{"type":"response.create","previous_response_id":"resp_ag_compact_a","input":[]}`), prev, output, "resp_ag_compact_a", true)
	if err == nil {
		t.Fatal("synthetic ID forwarded")
	}
}
