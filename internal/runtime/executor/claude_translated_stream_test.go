package executor

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	_ "github.com/router-for-me/CLIProxyAPI/v6/internal/translator"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestClaudeTranslatedStreamAgreement(t *testing.T) {
	const prelude = `event: message_start
data: {"type":"message_start","message":{"id":"m","usage":{"input_tokens":3}}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"answer"}}

data: {"type":"message_delta","delta":{"stop_reason":"max_tokens"},"usage":{"output_tokens":7}}

`
	for _, tc := range []struct{ name, tail, wantError string }{
		{"limit", `data: {"type":"message_stop"}

data: {"type":"error","error":{"message":"late"}}
`, ""},
		{"flat", `{"type":"message","id":"flat","role":"assistant","content":[{"type":"text","text":"answer"}],"usage":{"input_tokens":3,"output_tokens":7},"stop_reason":"max_tokens"}`, ""},
		{"flat unfinished", `{"type":"message","content":[],"stop_reason":null}`, "terminal event"},
		{"no close", "", "terminal event"},
		{"error", `data: {"type":"error","error":{"message":"broken"}}`, "broken"},
		{"invalid", `data: {"type":"message_stop"`, "protocol error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasPrefix(tc.name, "flat") {
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, tc.tail)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, strings.ReplaceAll(prelude+tc.tail, "\n", "\r\n"))
			}))
			t.Cleanup(server.Close)
			exec := NewClaudeExecutor(&config.Config{})
			auth := &cliproxyauth.Auth{ProxyURL: "direct", Attributes: map[string]string{"api_key": "fixture", "base_url": server.URL}}
			req := core.Request{Model: "claude-sonnet", Payload: []byte(`{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}`)}
			opts := streamTerminalOptions(translator.FormatGemini, true)
			stream, err := exec.ExecuteStream(t.Context(), auth, req, opts)
			if err != nil {
				t.Fatal(err)
			}
			payloads, markers, errs := collectStreamTerminalChunks(t, stream)
			opts.Stream = false
			response, err := exec.Execute(t.Context(), auth, req, opts)
			if tc.wantError != "" {
				if markers != 0 || len(errs) != 1 || err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("stream markers=%d errors=%v aggregate err=%v", markers, errs, err)
				}
				requireStreamErrorContains(t, errs, tc.wantError)
				return
			}
			if err != nil || len(errs) > 0 || markers != 1 || len(payloads) != 2 {
				t.Fatalf("aggregate error=%v stream errors=%v markers=%d body=%s", err, errs, markers, bytes.Join(payloads, nil))
			}
			for _, body := range [][]byte{payloads[0], response.Payload} {
				if gjson.GetBytes(body, "candidates.0.content.parts.0.text").Str != "answer" {
					t.Fatalf("missing text: %s", body)
				}
			}
			for _, body := range [][]byte{payloads[1], response.Payload} {
				if gjson.GetBytes(body, "candidates.0.finishReason").Str != "MAX_TOKENS" || gjson.GetBytes(body, "usageMetadata.totalTokenCount").Int() != 10 {
					t.Fatalf("terminal payload=%s", body)
				}
			}
		})
	}
}
