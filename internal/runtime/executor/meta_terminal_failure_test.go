package executor

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestMetaTerminalFailureAndQuota(t *testing.T) {
	quota := fmt.Sprintf(`{"code":"rate_limit_exceeded","message":"Subscription quota exhausted","resets_at":%d}`, time.Now().Add(time.Hour).Unix())
	failed := `{"id":"fixture","object":"response","status":"failed","output":[],"error":` + quota + `,"usage":{"input_tokens":8,"output_tokens":3,"total_tokens":11}}`
	for _, tc := range []struct {
		name, body         string
		httpStatus, status int
		tokens             int64
	}{
		{"done", `data: {"type":"response.done","response":` + failed + "}", 200, 429, 11},
		{"failed", `data: {"type":"response.failed","response":` + failed + "}", 200, 429, 11},
		{"flat", failed, 200, 429, 11},
		{"cancelled", `data: {"type":"response.done","response":{"status":"cancelled","output":[]}}`, 200, 502, 0},
		{"explicit", `data: {"type":"response.failed","response":{"status":"failed","error":{"status_code":403,"message":"denied"}}}`, 200, 403, 0},
		{"header", `{"error":` + quota + "}", 429, 429, 0},
	} {
		for _, stream := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stream=%t", tc.name, stream), func(t *testing.T) {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if tc.httpStatus == 429 {
						w.Header().Set("Retry-After", "87")
					}
					w.WriteHeader(tc.httpStatus)
					_, _ = io.WriteString(w, tc.body+"\n\n")
				}))
				defer server.Close()
				collector := &alphaUsageCollector{authID: t.Name()}
				usage.RegisterPlugin(collector)
				t.Cleanup(func() { collector.mu.Lock(); collector.closed = true; collector.records = nil; collector.mu.Unlock() })
				e := NewMetaExecutor(&config.Config{})
				a := &auth.Auth{ID: t.Name(), Provider: "meta", ProxyURL: "direct", Attributes: map[string]string{"api_key": "fixture", "base_url": server.URL}}
				req := core.Request{Model: "muse-spark-1.3", Payload: []byte(`{"model":"muse-spark-1.3","input":"fixture"}`)}
				opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: stream}
				var err error
				if stream {
					var result *core.StreamResult
					result, err = e.ExecuteStream(t.Context(), a, req, opts)
					if err == nil {
						for c := range result.Chunks {
							if c.Err != nil {
								err = c.Err
							}
							if len(c.Payload) != 0 {
								t.Errorf("failed terminal forwarded as success: %s", c.Payload)
							}
						}
					}
				} else {
					_, err = e.Execute(t.Context(), a, req, opts)
				}
				var status statusErr
				if !errors.As(err, &status) || status.StatusCode() != tc.status {
					t.Fatalf("expected HTTP %d, got %v", tc.status, err)
				}
				if tc.status == 429 {
					var quotaErr metaRateLimitError
					if !errors.As(err, &quotaErr) || !quotaErr.IsCredentialScoped() || !strings.Contains(err.Error(), "Subscription quota") {
						t.Fatal("lost subscription quota state")
					}
					delay := status.RetryAfter()
					if delay == nil || (tc.httpStatus == 429 && *delay != 87*time.Second) || (tc.httpStatus == 200 && (*delay < 59*time.Minute || *delay > time.Hour)) {
						t.Fatalf("incorrect quota deadline: %v", delay)
					}
				}
				if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
					t.Fatal(err)
				}
				collector.mu.Lock()
				defer collector.mu.Unlock()
				if len(collector.records) != 1 || !collector.records[0].Failed || collector.records[0].Detail.TotalTokens != tc.tokens {
					t.Fatalf("expected one failure with %d tokens, got %+v", tc.tokens, collector.records)
				}
			})
		}
	}
}
