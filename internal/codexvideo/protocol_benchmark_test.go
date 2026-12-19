package codexvideo

import (
	"strings"
	"testing"
)

func BenchmarkVideoInspect(b *testing.B) {
	for _, tc := range []struct {
		name, stringPart string
		n                int
	}{
		{"chat", "Describe the view", 1},
		{"example_1MiB", `{\"type\":\"input_text\",\"text\":\"image\"}`, (1 << 20) / 36},
		{"text_1MiB", "a", 1 << 20},
		{"text_10MiB", "a", 10 << 20},
		{"mentions_1MiB", "a video tutorial ", (1 << 20) / 17},
		{"tool_1MiB", `video_read \"input_video\" `, (1 << 20) / 26},
	} {
		b.Run(tc.name, func(b *testing.B) {
			src := []byte(`{"model":"m","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"` + strings.Repeat(tc.stringPart, tc.n) + `"}]}]}`)
			b.SetBytes(int64(len(src)))
			b.ReportAllocs()
			for b.Loop() {
				if Inspect(src) != None {
					b.Fatal("text changed mode")
				}
			}
		})
	}
}
