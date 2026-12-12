package executor

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestUsageCodexResponseMetadata(t *testing.T) {
	for _, mode := range []string{"non-stream", "stream", "trusted", "compact"} {
		t.Run(mode, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				if got := gjson.GetBytes(body, "service_tier").String(); got != "flex" {
					t.Errorf("wire tier = %q", got)
				}
				if mode == "compact" {
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"model":"actual","service_tier":"standard","usage":{"total_tokens":7}}`)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, `data: {"type":"response.created","response":{"model":"actual","service_tier":"standard"}}

data: {"type":"response.completed","response":{"id":"fixture","status":"completed","output":[],"usage":{"total_tokens":7}}}

`)
			}))
			defer server.Close()
			exec := NewCodexExecutor(&config.Config{Payload: config.PayloadConfig{Override: []config.PayloadRule{{Models: []config.PayloadModelRule{{Name: "gpt-5.4"}}, Params: map[string]any{"service_tier": "flex"}}}}})
			credential := &auth.Auth{ID: t.Name(), Provider: "codex", Attributes: map[string]string{"base_url": server.URL, "api_key": "fixture"}}
			records := make(chan usage.Record, 4)
			usage.RegisterPlugin(&streamTerminalUsagePlugin{authID: t.Name(), records: records})
			ctx := usage.WithServiceTier(t.Context(), "priority")
			req := core.Request{Model: "gpt-5.4", Payload: []byte(`{"model":"gpt-5.4","service_tier":"priority","input":"hi"}`)}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse}
			if mode == "stream" || mode == "trusted" {
				opts.Stream = true
				opts.Metadata = map[string]any{core.TrustUpstreamSSEMetadataKey: mode == "trusted"}
				result, err := exec.ExecuteStream(ctx, credential, req, opts)
				if err != nil {
					t.Fatal(err)
				}
				for chunk := range result.Chunks {
					if chunk.Err != nil {
						t.Fatal(chunk.Err)
					}
				}
			} else {
				if mode == "compact" {
					opts.Alt = "responses/compact"
				}
				if _, err := exec.Execute(ctx, credential, req, opts); err != nil {
					t.Fatal(err)
				}
			}
			if err := usage.DefaultManager().Barrier(ctx); err != nil {
				t.Fatal(err)
			}
			if len(records) != 1 {
				t.Fatalf("usage count %d", len(records))
			}
			got := <-records
			if got.Model != "gpt-5.4" || got.ResponseModel != "actual" || got.RequestServiceTier != "priority" || got.EffectiveServiceTier != "flex" || got.ResponseServiceTier != "standard" || got.Detail.TotalTokens != 7 {
				t.Fatalf("wrong metadata: %+v", got)
			}
		})
	}
}
