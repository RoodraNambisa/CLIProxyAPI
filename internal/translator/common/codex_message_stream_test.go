package common

import (
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

func TestCodexMessagePhaseBudgetAndImmediateDelivery(t *testing.T) {
	var stream CodexMessageStream
	var got []CodexMessageText
	emit := func(p CodexMessageText) { got = append(got, p) }
	stream.Observe("response.output_item.added", gjson.Parse(`{"item":{"type":"message","id":"a"}}`), emit)
	text := strings.Repeat("x", maxPendingPhaseBytes)
	stream.Observe("response.output_text.delta", gjson.Parse(`{"item_id":"a","delta":"`+text+`"}`), emit)
	if len(got) != 0 || stream.pendingPhaseBytes != len(text) {
		t.Fatal("unresolved message emitted before its phase")
	}
	stream.Observe("response.output_text.delta", gjson.Parse(`{"item_id":"a","delta":"。"}`), emit)
	if len(got) != 1 || got[0].Text != text+"。" || got[0].Commentary || stream.pendingPhaseBytes != 0 {
		t.Fatal("unphased stream did not resume intact at the byte limit")
	}
	stream.Observe("response.output_item.done", gjson.Parse(`{"item":{"type":"message","id":"a"}}`), emit)
	stream.Observe("response.output_item.added", gjson.Parse(`{"item":{"type":"message","id":"b","phase":"final_answer"}}`), emit)
	stream.Observe("response.output_text.delta", gjson.Parse(`{"item_id":"b","delta":"answer"}`), emit)
	if len(got) != 2 || got[1].Text != "answer" || got[1].Commentary {
		t.Fatal("explicit final text did not stream immediately")
	}
}

func TestCodexMessageLatePhaseWithoutItemID(t *testing.T) {
	var stream CodexMessageStream
	var got []CodexMessageText
	emit := func(p CodexMessageText) { got = append(got, p) }
	stream.Observe("response.output_item.added", gjson.Parse(`{"item":{"type":"message"}}`), emit)
	stream.Observe("response.output_text.delta", gjson.Parse(`{"delta":"work"}`), emit)
	if len(got) != 0 {
		t.Fatal("unclassified text escaped")
	}
	stream.Observe("response.output_item.done", gjson.Parse(`{"item":{"type":"message","phase":"commentary","content":"working"}}`), emit)
	if len(got) != 1 || got[0].Text != "working" || !got[0].Commentary || stream.pendingPhaseBytes != 0 {
		t.Fatalf("incorrect commentary: %+v", got)
	}
}
