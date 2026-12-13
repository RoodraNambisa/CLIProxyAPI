package chat_completions

import (
	"bytes"
	"strings"
	"testing"
)

func BenchmarkCodexChatRequestHistory(b *testing.B) {
	const size = 1 << 20
	plain := strings.Repeat("A", size)
	const escaped = `content\"\n\\\u003c\u003e`
	const replay = `{"role":"assistant","tool_calls":[{"id":"id","type":"function","function":{"name":"test","arguments":"{\"n\":9007199254740993}"}}]},{"role":"tool","tool_call_id":"id","content":`
	for _, fixture := range []struct{ name, messages string }{
		{"small", `{"role":"user","content":"hello"}`},
		{"text-4KiB", `{"role":"user","content":"` + plain[:4096] + `"}`},
		{"text-1MiB", `{"role":"user","content":"` + plain + `"}`},
		{"assistant", `{"role":"assistant","content":"` + plain + `"}`},
		{"escaped", `{"role":"user","content":"` + strings.Repeat(escaped, size/len(escaped)) + `"}`},
		{"unicode", `{"role":"user","content":"` + strings.Repeat("☀☁", size/6) + `"}`},
		{"history", strings.TrimSuffix(strings.Repeat(`{"role":"user","content":"`+plain[:1024]+`"},`, 1024), ",")},
		{"parts", `{"role":"user","content":[` + strings.TrimSuffix(strings.Repeat(`{"type":"text","text":"`+plain[:32<<10]+`"},`, 32), ",") + `]}`},
		{"image", `{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,` + plain + `","detail":"high"}},{"type":"text","text":"describe"}]}`},
		{"replay", replay + `"` + plain + `"}`},
		{"tool-image", replay + `[{"type":"input_image","image_url":"data:image/png;base64,` + plain + `","detail":"high"}]}`},
		{"filtered", `{"role":"user","content":"` + plain[:2048] + `"},{"role":"tool","tool_call_id":"orphan","content":"` + plain + `"}`},
	} {
		b.Run(fixture.name, func(b *testing.B) {
			body := []byte(`{"model":"fixture","messages":[` + fixture.messages + `],"stream":true}`)
			want := ConvertOpenAIRequestToCodex("fixture", body, true)
			b.SetBytes(int64(len(body)))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				var got []byte
				for pb.Next() {
					got = ConvertOpenAIRequestToCodex("fixture", body, true)
				}
				if got != nil && !bytes.Equal(got, want) {
					b.Error("inconsistent conversion")
				}
			})
		})
	}
}
