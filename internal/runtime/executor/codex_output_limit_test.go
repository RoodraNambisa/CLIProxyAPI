package executor

import (
	"bytes"
	"strings"
	"testing"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestRequestedCodexOutputLimitsAtTransport(t *testing.T) {
	for _, tt := range []struct {
		from       translator.Format
		body, want string
		oauth      bool
	}{
		{translator.FormatOpenAIResponse, `{"input":"hello","max_output_tokens":512,"max_tokens":9}`, "512", false},
		{translator.FormatOpenAIResponse, `{"input":"hello","max_completion_tokens":128,"max_tokens":9}`, "128", false},
		{translator.FormatOpenAI, `{"messages":[{"role":"user","content":"hi"}],"max_completion_tokens":128,"max_tokens":61}`, "128", false},
		{translator.FormatOpenAIResponse, `{"input":"hi","max_output_tokens":5}`, "5", false},
		{translator.FormatOpenAIResponse, `{"input":"hi","max_output_tokens":5}`, "16", true},
	} {
		for _, transport := range []string{"http", "stream", "websocket", "websocket-stream"} {
			t.Run(transport+"/"+tt.want, func(t *testing.T) {
				b := testCodexRequestControlsWire(t, tt.from, transport, []byte(tt.body), false, nil, func(a *coreauth.Auth, _ *core.Request, _ *core.Options) {
					if tt.oauth {
						delete(a.Attributes, "api_key")
						a.Metadata = map[string]any{"access_token": "mock"}
					}
				})
				if gjson.GetBytes(b, "max_output_tokens").Raw != tt.want || gjson.GetBytes(b, "max_tokens").Exists() || gjson.GetBytes(b, "max_completion_tokens").Exists() {
					t.Fatalf("limit %s was not resolved for %s: %s", tt.want, tt.from, b)
				}
			})
		}
	}
}

func TestLargeOutputControlsAtTail(t *testing.T) {
	prefix := `{"input":"` + strings.Repeat("max_tokens ", 4096) + `",`
	for _, key := range []string{`max_output_tokens`, `\u006dax_output_tokens`, `max_c\u006fmpletion_tokens`, `m\u0061x_tokens`} {
		body := []byte(prefix + `"` + key + `":9}`)
		saved := bytes.Clone(body)
		updated := normalizeCodexOutputLimit(body, nil)
		if gjson.GetBytes(updated, "max_output_tokens").Int() != 16 || gjson.GetBytes(updated, "max_tokens").Exists() || gjson.GetBytes(updated, "max_completion_tokens").Exists() || !bytes.Equal(body, saved) {
			t.Errorf("unexpected tail after %s: %s", key, updated[len(updated)-75:])
		}
	}
}
