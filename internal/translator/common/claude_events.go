package common

import (
	"bytes"
	"iter"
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
