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

func TestLocalCompactionReleasesHistoryBeforeEviction(t *testing.T) {
	peer := &responsesWebsocketConversation{lastRequest: make([]byte, 512), lastResponseID: "peer"}
	current := &responsesWebsocketConversation{}
	states := responsesWebsocketConversations{
		states: map[string]*responsesWebsocketConversation{"other": peer, "current": current},
		order:  []string{"other", "current"},
	}
	request := []byte(`{"model":"m","instructions":"keep","input":[{"type":"additional_tools","tools":[]},{"role":"user","content":"` + strings.Repeat("x", 8192) + `"},{"type":"compaction_trigger"}]}`)
	output := []byte(`[{"type":"compaction","id":"cmp_ag_compact_a","encrypted_content":"cpa-compact-v1:fixture"}]`)
	current.commitResponse(request, output, "resp_ag_compact_a")
	states.trimHistory(current, 1024)
	if len(peer.lastRequest) != 512 || peer.lastResponseID != "peer" || cap(current.lastRequest) > 512 {
		t.Fatalf("peer bytes=%d, retained capacity=%d", len(peer.lastRequest), cap(current.lastRequest))
	}
	clear(request)
	next, _, err := normalizeResponsesWebsocketRequestWithContext([]byte(`{"type":"response.append","input":[{"role":"user","content":"next"}]}`), current.lastRequest, current.lastResponseOutput, current.lastResponseID, true)
	root := gjson.ParseBytes(next)
	if err != nil || root.Get("model").Str != "m" || root.Get("instructions").Str != "keep" || root.Get("input.#").Int() != 3 || root.Get("input.0.type").Str != "additional_tools" || root.Get("input.1.type").Str != "compaction" || root.Get("input.2.content").Str != "next" {
		t.Fatalf("continuation: %v %s", err, next)
	}
	native := []byte(`{"model":"m","input":[{"role":"user","content":"untouched"}]}`)
	current.commitResponse(native, []byte(`[{"type":"compaction","id":"provider"}]`), "native")
	if &current.lastRequest[0] != &native[0] {
		t.Fatal("native response changed the original history")
	}
}
