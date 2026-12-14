package helps

import (
	"strings"
	"testing"
)

// Keep the exact frame size and output text shape identical between paths.
// Vary both the position of the response fields and the deadline in output.
func codexUsageBenchmarkFrame(size int, position string) []byte {
	const metadata = `"model":"served","service_tier":"priority",`
	const evidence = `"status":"completed","reasoning":{"effort":"high","experimental":{"persistent":{"deadline":"24h"}}},`
	const deadline = `{"type":"reasoning_deadline","reason":"updated","deadline":"2026-12-15T01:00:00Z"}`
	const open = `{"type":"response.completed","response":{`
	const closeFrame = `"usage":{"input_tokens":14,"output_tokens":7}}}`
	const message = `{"type":"message","content":[{"type":"output_text","text":"`
	const end = `"}]}`
	var prefix, suffix string
	switch position {
	case "head":
		prefix, suffix = open+metadata+evidence+`"output":[`+deadline+","+message, end+`],`+closeFrame
	case "tail":
		prefix, suffix = open+`"output":[`+message, end+","+deadline+`],`+metadata+evidence+closeFrame
	case "escaped":
		prefix = open + `"output":[{"type":"function_call","arguments":"[`
		suffix = `{}]"},` + deadline + `],` + metadata + evidence + closeFrame
		const argument = `{\"key\":\"fixture\"},`
		padding := size - len(prefix) - len(suffix)
		return []byte(prefix + strings.Repeat(argument, padding/len(argument)) + strings.Repeat(" ", padding%len(argument)) + suffix)
	case "missing":
		prefix, suffix = open+metadata+`"output":[`+message, end+`],`+closeFrame
	case "no_metadata":
		prefix, suffix = open+`"output":[`+message, end+`],`+closeFrame
	}
	return []byte(prefix + strings.Repeat("a", size-len(prefix)-len(suffix)) + suffix)
}

// Compare the previous reporter call to the replacement in isolation and in
// a stream with the executor's existing final usage parse on both sides.
func BenchmarkObserveCodexResponse(b *testing.B) {
	const deltaType = "response.output_text.delta"
	delta := []byte(`{"type":"response.output_text.delta","item_id":"msg_fixture","output_index":0,"content_index":0,"delta":"token","sequence_number":31}`)
	opening := []byte(`{"type":"response.created","response":{"model":"served","service_tier":"auto","status":"in_progress","reasoning":{"effort":"medium"}}}`)
	compare := func(b *testing.B, terminal []byte, deltas int) {
		for _, path := range []string{"metadata", "known", "inferred"} {
			b.Run(path, func(b *testing.B) {
				r := &UsageReporter{provider: "codex"}
				total := len(terminal) + deltas*len(delta)
				full := terminal != nil && deltas != 0
				if full {
					total += len(opening)
				}
				observe := func(frame []byte, event string) {
					switch path {
					case "metadata":
						r.ObserveResponseMetadata(frame)
					case "known":
						r.ObserveCodexResponse(frame, event)
					case "inferred":
						r.ObserveCodexResponse(frame, "")
					}
				}
				b.SetBytes(int64(total))
				b.ReportAllocs()
				for b.Loop() {
					if full {
						observe(opening, "response.created")
					}
					for range deltas {
						observe(delta, deltaType)
					}
					if terminal != nil {
						observe(terminal, "response.completed")
					}
					if full {
						if detail, ok := ParseCodexUsage(terminal); ok {
							r.Observe(detail)
						}
					}
				}
			})
		}
	}
	b.Run("1000_delta", func(b *testing.B) { compare(b, nil, 1000) })
	for _, size := range []struct {
		name string
		n    int
	}{{"4KiB", 4 << 10}, {"1MiB", 1 << 20}} {
		for _, position := range []string{"head", "tail", "missing", "no_metadata", "escaped"} {
			terminal := codexUsageBenchmarkFrame(size.n, position)
			b.Run(size.name+"/"+position, func(b *testing.B) { compare(b, terminal, 0) })
			b.Run("stream/"+size.name+"/"+position, func(b *testing.B) { compare(b, terminal, 1000) })
		}
	}
}
