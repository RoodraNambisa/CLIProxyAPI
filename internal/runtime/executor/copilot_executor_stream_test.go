package executor

import (
	"bytes"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestCopilotFramesOutliveScannerAndKeepEventBoundaries(t *testing.T) {
	const event = `{"type":"response.completed","response":{"status":"completed"}}`
	for _, tc := range []struct {
		name   string
		native bool
		want   string
	}{
		{"native", true, "event: response.completed\ndata: " + event + "\n\n"},
		{"chat", false, "data: " + event},
	} {
		t.Run(tc.name, func(t *testing.T) {
			format := translator.FormatOpenAI
			if tc.native {
				format = translator.FormatOpenAIResponse
			}
			codec := copilotStreamCodec{from: format, to: format, nativeSSE: tc.native}
			line := []byte("data: " + event)
			data := line[len("data: "):]
			frame := codec.frame(line, data, data, false, false)
			clear(line)
			if !bytes.Equal(frame, []byte(tc.want)) {
				t.Fatalf("invalid frame %q", frame)
			}
			if got := codec.frame([]byte("data: [DONE]"), []byte("[DONE]"), []byte("[DONE]"), true, false); len(got) > 0 {
				t.Fatalf("extraneous terminal frame %q", got)
			}
		})
	}
}
