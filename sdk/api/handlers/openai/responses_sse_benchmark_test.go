package openai

import (
	"io"
	"strings"
	"testing"
)

func BenchmarkResponsesSSEWrite(b *testing.B) {
	for _, size := range []struct {
		name string
		n    int
	}{{"delta", 96}, {"tool", 1 << 20}} {
		b.Run(size.name, func(b *testing.B) {
			wire := []byte("event: response.function_call_arguments.delta\ndata: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"" + strings.Repeat("a", size.n) + "\"}\n\n")
			var f responsesSSEFramer
			b.ReportAllocs()
			b.SetBytes(int64(len(wire)))
			for b.Loop() {
				f.WriteChunk(io.Discard, wire)
			}
			if f.Err() != nil || !f.sawNonTerminalData {
				b.Fatal("frame was not consumed")
			}
		})
	}
}
