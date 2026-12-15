package helps

import (
	"bytes"
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

func TestOpenAICompatResponsesFrameBoundaries(t *testing.T) {
	const terminal = `{"type":"response.completed","response":{"id":"resp_1","status":"completed"}}`
	for _, end := range []string{"\n", "\r", "\r\n"} {
		frame := []byte("event: response.completed" + end + "data:" + end + "data: " + terminal + end + end)
		events := ParseOpenAIStreamFrame(frame)
		if len(events) != 1 || events[0].Err != nil {
			t.Fatal("expected one validated SSE event")
		}
		got, err := OpenAICompatResponsesFrame(frame, events[0].Data, true)
		if err != nil || !bytes.Equal(got, frame) {
			t.Errorf("canonical multiline terminal was altered: %q, %v", got, err)
		}
	}
	const alias = `{"sequence_number":9,"type":"response.\u0064one","response":{"id":"resp_1","status":"completed","output":[{"text":"response.done"}]}}`
	joined := []byte("data: " + `{"type":"response.created"}` + "\ndata: " + alias + "\n")
	events := ParseOpenAIStreamFrame(joined)
	if len(events) != 2 {
		t.Fatal("adjacent records were lost")
	}
	got, err := OpenAICompatResponsesFrame(nil, events[1].Data, true)
	clear(joined)
	clear(events[1].Data)
	parsed := ParseOpenAIStreamFrame(got)
	if err != nil || len(parsed) != 1 || parsed[0].Err != nil || !bytes.HasSuffix(got, []byte("\n\n")) ||
		gjson.GetBytes(parsed[0].Data, "type").Str != "response.completed" ||
		gjson.GetBytes(parsed[0].Data, "response.output.0.text").Str != "response.done" {
		t.Fatalf("alias rewrite damaged a nested string or retained borrowed storage: %q", got)
	}
}

func TestOpenAICompatUsageEnvelopePrecedence(t *testing.T) {
	for _, tc := range []struct {
		data string
		want int64
	}{
		{`{"usage":{"total_tokens":7},"response":{"usage":{"total_tokens":42}}}`, 7},
		{`{"response":{"usage":{"total_tokens":42}},"usage":{"total_tokens":7}}`, 7},
		{`{"usage":null,"resp\u006fnse":{"\u0075sage":{"total_tokens":42}}}`, 42},
		{`{"response":{"output":[{"arguments":{"usage":{"total_tokens":42}}}]},"usage":null}`, 5},
		{`{"usage":{"total_tokens":0},"response":{"usage":{"total_tokens":42}}}`, 0},
	} {
		var buf StreamUsageBuffer
		buf.ObserveResponsesUsage([]byte(`{"usage":{"total_tokens":5}}`))
		event := []byte(tc.data)
		buf.ObserveResponsesUsage(event)
		clear(event)
		if detail, ok := buf.Detail(); !ok || detail.TotalTokens != tc.want {
			t.Errorf("got %d want %d for %s", detail.TotalTokens, tc.want, tc.data)
		}
	}
}

func BenchmarkOpenAICompatResponsesUsage(b *testing.B) {
	for _, tc := range []struct {
		name, event string
		total       int64
	}{
		{"text-delta", `{"type":"response.output_text.delta","delta":"hello"}`, 0},
		{"usage-delta", `{"type":"response.output_text.delta","usage":{"total_tokens":7}}`, 7},
		{"large-terminal", `{"type":"response.completed","response":{"id":"resp_1","output":[{"text":"` + strings.Repeat("a", 1<<20) + `"}],"usage":{"input_tokens":4,"output_tokens":1,"total_tokens":5}}}`, 5},
	} {
		b.Run(tc.name, func(b *testing.B) {
			event := []byte(tc.event)
			var buf StreamUsageBuffer
			b.ReportAllocs()
			b.SetBytes(int64(len(event)))
			for b.Loop() {
				buf.ObserveResponsesUsage(event)
			}
			if d, _ := buf.Detail(); d.TotalTokens != tc.total {
				b.Fatal("incorrect token count")
			}
		})
	}
}
