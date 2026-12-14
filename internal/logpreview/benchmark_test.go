package logpreview

import (
	"strings"
	"testing"
)

func BenchmarkBody(b *testing.B) {
	for _, tc := range []struct{ name, kind, data string }{
		{"chat", "application/json", `{"model":"chat","messages":[{"role":"user","content":"Please write a short poem about spring."}],"stream":true,"service_tier":"priority","api_key":"fake"}`},
		{"plain", "text/plain", strings.Repeat("ordinary request content ", 4096)},
		{"base64", "application/json", `{"data":"data:image/png;base64,` + strings.Repeat("A", 4<<20) + `","service_tier":"default"}`},
		{"escapedBase64", "application/json", `{"blob":"` + strings.Repeat(`\/`, 128<<10) + `","service_tier":"priority"}`},
		{"wrappedBase64", "text/event-stream", strings.Repeat("data: "+strings.Repeat("A", 8192)+"\n", 256) + "\n"},
		{"redactedSSE", "text/event-stream", strings.Repeat("data: {\"service_tier\":\"priority\",\"prompt_cache_key\":\"fake\"}\n\n", 512)},
		{"SSE", "text/event-stream", strings.Repeat("data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n", 512)},
		{"embedded", "application/json", `{"arguments":"{\"password\":\"fake\",\"ok\":true}"}`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			src := []byte(tc.data)
			b.SetBytes(int64(len(src)))
			b.ReportAllocs()
			for b.Loop() {
				if out, reason := Body(src, tc.kind, false); reason != "" || len(out) == 0 {
					b.Fatal(reason)
				}
			}
		})
	}
}
