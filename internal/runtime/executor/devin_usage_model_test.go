package executor

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestDevinUsageReportedModel(t *testing.T) {
	const served = "gpt-5-6-luna-low"
	for _, tc := range []struct {
		name            string
		stream, failure bool
		model, want     string
	}{
		{"http", false, false, served, served},
		{"stream", true, false, served, served},
		{"http-error", false, true, served, served},
		{"stream-error", true, true, served, served},
		{"unreported", false, false, "", ""},
		{"invalid", true, false, "bad\nmodel", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			collector := &alphaUsageCollector{authID: t.Name()}
			usage.RegisterPlugin(collector)
			t.Cleanup(func() { collector.mu.Lock(); collector.closed = true; collector.records = nil; collector.mu.Unlock() })
			var frames bytes.Buffer
			counts := appendVarintField(nil, 2, 10)
			counts = appendVarintField(counts, 3, 5)
			counts = appendVarintField(counts, 4, 3)
			counts = appendVarintField(counts, 5, 2)
			frame := appendDevinFieldBytes(nil, 3, []byte("hello"))
			frame = appendDevinFieldBytes(frame, 7, counts)
			frames.Write(helps.WrapConnectEnvelope(frame))
			if tc.model != "" {
				model := appendDevinFieldBytes(nil, 9, []byte(tc.model))
				frames.Write(helps.WrapConnectEnvelope(appendDevinFieldBytes(nil, 7, model)))
			}
			trailer := `{}`
			if tc.failure {
				trailer = `{"error":{"code":"internal","message":"fixture"}}`
			}
			frames.Write(helps.WrapConnectEnvelopeWithFlag(helps.ConnectFlagEndStream, []byte(trailer)))
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/connect+proto")
				_, _ = w.Write(frames.Bytes())
			}))
			t.Cleanup(server.Close)
			cred := &auth.Auth{ID: t.Name(), Provider: "devin", ProxyURL: "direct", Attributes: map[string]string{"api_key": "fixture", "base_url": server.URL}}
			exec := NewDevinExecutor(&config.Config{})
			req := core.Request{Model: "swe-2", Payload: []byte(`{"model":"swe-2","input":"hello"}`)}
			opts := core.Options{SourceFormat: translator.FormatInteractions, Stream: tc.stream}
			var err error
			var payload bytes.Buffer
			if tc.stream {
				var result *core.StreamResult
				result, err = exec.ExecuteStream(t.Context(), cred, req, opts)
				if err == nil {
					for chunk := range result.Chunks {
						if chunk.Err != nil {
							err = chunk.Err
						}
						payload.Write(chunk.Payload)
					}
				}
			} else {
				var result core.Response
				result, err = exec.Execute(t.Context(), cred, req, opts)
				payload.Write(result.Payload)
			}
			if (err != nil) != tc.failure {
				t.Fatalf("unexpected outcome: %v", err)
			}
			if !tc.failure && (bytes.Contains(payload.Bytes(), []byte(served)) || !bytes.Contains(payload.Bytes(), []byte(req.Model)) || !tc.stream && gjson.GetBytes(payload.Bytes(), "model").Str != req.Model) {
				t.Fatalf("client-visible model changed: %s", payload.Bytes())
			}
			if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
				t.Fatal(err)
			}
			collector.mu.Lock()
			defer collector.mu.Unlock()
			if len(collector.records) != 1 {
				t.Fatalf("got %d records", len(collector.records))
			}
			got := collector.records[0]
			if got.Failed != tc.failure || got.Model != req.Model || got.ResponseModel != tc.want || got.Detail.InputTokens != 15 || got.Detail.TotalTokens != 20 || got.Detail.CachedTokens != 2 || got.Detail.CacheCreationTokens != 3 {
				t.Errorf("model=%q response_model=%q input=%d total=%d failure=%t", got.Model, got.ResponseModel, got.Detail.InputTokens, got.Detail.TotalTokens, got.Failed)
			}
		})
	}
}
