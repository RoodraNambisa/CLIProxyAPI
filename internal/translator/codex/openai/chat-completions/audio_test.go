package chat_completions

import (
	"github.com/tidwall/gjson"
	"testing"
)

func TestCodexChatAudioKeepsOrder(t *testing.T) {
	const clip = `{"type":"input_audio","input_audio":{"data":"AQID","format":"wav"}}`
	const url = `{"type":"input_audio","audio_url":"data:audio/mpeg;base64,BAUG","prompt_cache_breakpoint":true}`
	body := []byte(`{"messages":[{"role":"user","content":[` + clip + `,{"type":"text","text":"listen"},` + url + `]},{"role":"user","content":[` + clip + `]}]}`)
	got := gjson.ParseBytes(ConvertOpenAIRequestToCodex("fixture", body, true)).Get("input")
	if got.Get("0.content.0").Raw != clip || got.Get("0.content.1.text").Str != "listen" || got.Get("0.content.2").Raw != url || got.Get("1.content.0").Raw != clip {
		t.Fatalf("dropped or reordered recording: %s", got.Raw)
	}
}
