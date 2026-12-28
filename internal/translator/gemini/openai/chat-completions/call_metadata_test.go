package chat_completions

import (
	"bytes"
	"testing"

	"github.com/tidwall/gjson"
)

func TestGeminiChatCallMetadataAndToolIdentity(t *testing.T) {
	request := []byte(`{"tools":[{"type":"function","function":{"name":"name with spaces"}}]}`)
	event := []byte(`{"candidates":[{"index":0,"content":{"parts":[
		{"toolResponse":{"name":"internal"},"thoughtSignature":"hidden"},
		{"functionCall":{"name":"name_with_spaces","args":{"k":"v"}},"thoughtSignature":"wire-value"},
		{"function_call":{"name":"second","args":{}}}
	]}}]}`)
	var state any
	stream := ConvertGeminiResponseToOpenAI(t.Context(), "gemini", request, nil, event, &state)
	if len(stream) != 1 {
		t.Fatal("missing Chat stream")
	}
	buffered := ConvertGeminiResponseToOpenAINonStream(t.Context(), "gemini", request, nil, event, nil)
	for path, body := range map[string][]byte{"delta": stream[0], "message": buffered} {
		calls := gjson.GetBytes(body, "choices.0."+path+".tool_calls")
		if calls.Get("#").Int() != 2 || calls.Get("0.function.name").Str != "name with spaces" || calls.Get("0.extra_content.google.thought_signature").Str != "wire-value" || calls.Get("1.extra_content").Exists() || bytes.Contains(body, []byte("hidden")) {
			t.Fatalf("invalid %s: %s", path, body)
		}
	}
}

// Keep per-event work independent of the original conversation size, even
// when the first lookup finds no tool names in need of restoration.
func BenchmarkGeminiChatAfterFirstFrame(b *testing.B) {
	for _, size := range []int{1024, 10 << 20} {
		name := "1KiB"
		if size > 1024 {
			name = "10MiB"
		}
		b.Run(name, func(b *testing.B) {
			request := append([]byte(`{"messages":[{"role":"user","content":"`), bytes.Repeat([]byte{'x'}, size)...)
			request = append(request, `"}]}`...)
			event := []byte(`{"candidates":[{"index":0,"content":{"parts":[{"text":"hi"}]}}]}`)
			var st any
			ConvertGeminiResponseToOpenAI(b.Context(), "gemini", request, nil, event, &st)
			b.ReportAllocs()
			for b.Loop() {
				ConvertGeminiResponseToOpenAI(b.Context(), "gemini", request, nil, event, &st)
			}
		})
	}
}
