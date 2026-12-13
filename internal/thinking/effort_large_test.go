package thinking

import (
	"strings"
	"testing"
)

func TestLargeThinkingConfigAtTail(t *testing.T) {
	head := `{"input":"` + strings.Repeat("history ", 4096) + `",`
	for _, format := range []string{"openai", "kimi", "codex", "xai"} {
		tail := `"reason\u0069ng":{"effort":"high"}}`
		if format == "openai" || format == "kimi" {
			tail = `"r\u0065asoning_effort":"high"}`
		}
		body := []byte(head + tail)
		if got := extractThinkingConfig(body, format); got.Mode != ModeLevel || got.Level != "high" {
			t.Errorf("%s effort: %+v", format, got)
		}
		for _, bad := range [][]byte{append(body, ']'), []byte(head + `"content":{"reasoning":{"effort":"medium"}}}`)} {
			if got := extractThinkingConfig(bad, format); hasThinkingConfig(got) {
				t.Errorf("%s invalid input: %+v", format, got)
			}
		}
	}
}
