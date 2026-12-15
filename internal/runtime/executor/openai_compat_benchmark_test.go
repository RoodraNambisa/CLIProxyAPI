package executor

import (
	"fmt"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func BenchmarkOpenAICompatHistory(b *testing.B) {
	e := NewOpenAICompatExecutor("fixture", &config.Config{})
	const renewal = `{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}`
	const last = `{"role":"user","content":"end"}`
	for _, n := range []int{1, 128, 512} {
		item := `{"role":"user","content":"` + strings.Repeat("x", 512) + `"},`
		history := strings.Repeat(item, n)
		for _, tc := range []struct {
			name           string
			format         translator.Format
			fields, target string
		}{
			{"chat", translator.FormatOpenAI, `"messages":[` + history + last + "]", "/chat/completions"},
			{"ordinary", translator.FormatOpenAIResponse, `"input":[` + history + last + "]", "/chat/completions"},
			{"late-renewal", translator.FormatOpenAIResponse, `"input":[` + history + renewal + "]", "/responses"},
			{"deadline", translator.FormatOpenAIResponse, `"input":[` + history + last + "]," + compatPersistentSettings, "/responses"},
			{"previous", translator.FormatOpenAIResponse, `"input":[` + history + last + `],"previous_response_id":"resp_parent"`, "/responses"},
		} {
			b.Run(fmt.Sprintf("%s/%d", tc.name, n), func(b *testing.B) {
				p := []byte(`{"model":"fixture",` + tc.fields + "}")
				req := core.Request{Model: "fixture", Payload: p}
				opts := core.Options{SourceFormat: tc.format, OriginalRequest: p}
				b.ReportAllocs()
				b.SetBytes(int64(len(p)))
				for b.Loop() {
					target, _, body, err := e.preparePayload(b.Context(), nil, req, opts, req.Model, p, false)
					if err != nil || target.endpoint != tc.target || len(body) == 0 {
						b.Fatalf("path=%s err=%v", target.endpoint, err)
					}
				}
			})
		}
	}
}
