package executor

import (
	"bytes"
	"strings"
	"unsafe"

	"github.com/tidwall/gjson"
)

// IsResponsesCompaction recognizes the dedicated endpoint or a final v2 trigger.
// Quoted text, nested tool output, and earlier history items are not triggers.
func IsResponsesCompaction(payload []byte, alt string) bool {
	if strings.EqualFold(strings.Trim(strings.TrimSpace(alt), "/"), "responses/compact") {
		return true
	}
	if !bytes.Contains(payload, []byte(`"compaction_trigger"`)) && !bytes.Contains(payload, []byte(`\u`)) {
		return false
	}
	// A read-only view keeps historical content out of a second buffer.
	input := gjson.Get(unsafe.String(unsafe.SliceData(payload), len(payload)), "input")
	if !input.IsArray() || !gjson.ValidBytes(payload) {
		return false
	}
	var last gjson.Result
	input.ForEach(func(_, item gjson.Result) bool { last = item; return true })
	return last.Get("type").String() == "compaction_trigger"
}
