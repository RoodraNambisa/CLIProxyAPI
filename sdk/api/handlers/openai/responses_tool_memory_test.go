package openai

import (
	"bytes"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestWebsocketToolPairsBoundedCopies(t *testing.T) {
	s := newWebsocketToolPairState()
	s.limit = 256
	s.recordCall("one", []byte(strings.Repeat("a", 100)))
	s.recordOutput("one", []byte(strings.Repeat("b", 100)))
	s.recordOutput("two", []byte(strings.Repeat("c", 100)))
	if _, ok := s.getOutput("one"); ok || s.retainedBytes() > s.limit {
		t.Fatal("pair copies exceeded the retention limit")
	}
	if _, ok := s.getCall("one"); !ok {
		t.Fatal("old call was discarded before a superseded output")
	}
	for i := 0; i < 1000; i++ {
		s.recordCall("duplicate", []byte(strings.Repeat("a", 1+i%20)))
		s.recordOutput(fmt.Sprint(i), []byte("a"))
		if s.retainedBytes() > s.limit {
			t.Fatal("duplicate accounting exceeded the limit")
		}
	}
}

func TestWebsocketToolPairsOversizedInputStillForwarded(t *testing.T) {
	state := newWebsocketToolPairState()
	state.limit = 256
	state.recordOutput("a", []byte(`{"output":"previous"}`))
	body := []byte(`{"input":[{"type":"function_call","name":"test","call_id":"a","arguments":"{}"},{"type":"function_call_output","call_id":"a","output":"` + strings.Repeat("z", 5000) + `"}]}`)
	turn := newResponsesWebsocketToolCacheTurn(state)
	sent := turn.repairRequest(t.Context(), body)
	if !bytes.Equal(sent, body) || turn.pending.retainedBytes() > 256 {
		t.Fatal("cache size affected the request or retained the oversized result")
	}
	turn.commit()
	if _, ok := state.getOutput("a"); !ok {
		t.Fatal("uncommitted output replaced the old result")
	}
	turn.succeeded = true
	turn.commit()
	if _, ok := state.getOutput("a"); ok {
		t.Fatal("an oversized result let stale content resurface")
	}
	if _, ok := state.getCall("a"); !ok {
		t.Fatal("the small matching call must still be available")
	}
}

func TestWebsocketToolPairsTrimInactiveScopeWithoutAffectingSibling(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Set("apiKey", "fixture")
	var pairs websocketToolPairRegistry
	left := responsesWebsocketConversations{pairs: &pairs}
	right := responsesWebsocketConversations{pairs: &pairs}
	defer left.close()
	defer right.close()
	old := []byte(`{"client_metadata":{"thread_id":"old"}}`)
	a, _ := left.selectRequest(c, old)
	b, _ := right.selectRequest(c, old)
	a.tools.recordCall("x", []byte(strings.Repeat("x", 50)))
	current, _ := left.selectRequest(c, []byte(`{"client_metadata":{"thread_id":"current"}}`))
	current.tools.recordCall("y", []byte(strings.Repeat("y", 50)))
	left.trimToolPairs(current, 80)
	if a.tools != nil || current.tools == nil {
		t.Fatal("wrong scope retained")
	}
	if _, ok := b.tools.getCall("x"); !ok {
		t.Fatal("sibling lease was cleared")
	}
	again, _ := left.selectRequest(c, old)
	if again.tools != b.tools {
		t.Fatal("returning scope did not rejoin the live sibling")
	}
}
