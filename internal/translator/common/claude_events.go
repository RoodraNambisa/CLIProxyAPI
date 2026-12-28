package common

import (
	"bytes"
	"iter"
	"strings"
)

// ClaudeEventData visits one JSON payload per Claude Messages data line.
// It borrows the complete response buffer for the duration of iteration.
// The live stream reader is responsible for transport framing and limits.
func ClaudeEventData(raw []byte) iter.Seq[[]byte] {
	return func(yield func([]byte) bool) {
		for line := range bytes.Lines(raw) {
			data, found := bytes.CutPrefix(line, []byte("data:"))
			if !found {
				continue
			}
			data = bytes.TrimSpace(data)
			if len(data) != 0 && !yield(data) {
				return
			}
		}
	}
}

// ClaudeIncompleteReason shares the Messages terminal mapping between
// Responses translation and accounting. The reason alone is not a fault.
func ClaudeIncompleteReason(reason string) string {
	reason = strings.TrimSpace(reason)
	switch {
	case strings.EqualFold(reason, "refusal"):
		return "content_filter"
	case strings.EqualFold(reason, "max_tokens"):
		return "max_output_tokens"
	}
	return ""
}
