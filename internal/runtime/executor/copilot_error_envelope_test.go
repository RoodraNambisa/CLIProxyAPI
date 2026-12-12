package executor

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	tr "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestCopilotEmbeddedFailure(t *testing.T) {
	const decisions = "gpt-6-luna-decisions"
	const fixture = `{"input":"route","questions":[{"name":"q","type":"predicate"}]}`
	const text = `{"input":"hello"}`
	const counts = `"usage":{"input_tokens":13,"output_tokens":4,"total_tokens":17}`
	for _, tc := range []struct {
		name, model, endpoint string
		format                tr.Format
		stream                bool
		request, body         string
		code                  int
		hint                  string
	}{
		{"decision-denied", decisions, copilot.Decisions, tr.FormatOpenAIDecisions, false, fixture, `{"error":{"status_code":403,"message":"fixture-private"},` + counts + `}`, 403, ""},
		{"decision-rate", decisions, copilot.Decisions, tr.FormatOpenAIDecisions, false, fixture, `{"error":{"code":"rate_limit_exceeded","message":"fixture-private"},` + counts + `}`, 429, "71"},
		{"responses-rate", "gpt-6-luna", copilot.Responses, tr.FormatOpenAIResponse, true, text, `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"rate_limit_exceeded","message":"fixture-private"},` + counts + `}}`, 429, "71"},
		{"responses-denied", "gpt-6-luna", copilot.Responses, tr.FormatOpenAIResponse, true, text, `data: {"type":"response.in_progress","response":{` + counts + `}}` + "\n\n" + `data: {"type":"error","status":403,"error":{"message":"fixture-private"}}`, 403, ""},
		{"chat-rate", "claude-opus-5", copilot.Chat, tr.FormatOpenAI, true, `{"messages":[{"role":"user","content":"hello"}]}`, `data: {"choices":[],` + counts + `}` + "\n\n" + `data: {"error":{"type":"rate_limit_error","message":"fixture-private"}}`, 429, "71"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			collector := &alphaUsageCollector{authID: t.Name()}
			usage.RegisterPlugin(collector)
			t.Cleanup(func() { collector.mu.Lock(); collector.closed = true; collector.records = nil; collector.mu.Unlock() })
			a := copilotTestAuth(t, t.Name(), tc.model, tc.endpoint)
			ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", copilotRoundTripFunc(func(r *http.Request) (*http.Response, error) {
				raw, err := io.ReadAll(r.Body)
				if err != nil {
					return nil, err
				}
				if r.URL.Path != tc.endpoint || gjson.GetBytes(raw, "model").String() != tc.model {
					t.Fatalf("wrong route %s model %s", r.URL.Path, gjson.GetBytes(raw, "model").String())
				}
				header := make(http.Header)
				if tc.hint != "" {
					header.Set("Retry-After", tc.hint)
				}
				return &http.Response{StatusCode: 200, Header: header, Request: r, Body: io.NopCloser(strings.NewReader(tc.body + "\n\n"))}, nil
			}))
			e := NewCopilotExecutor(&config.Config{})
			req := core.Request{Model: copilot.ModelPrefix + tc.model, Payload: []byte(tc.request)}
			opts := core.Options{SourceFormat: tc.format, Stream: tc.stream}
			var err error
			if tc.stream {
				var res *core.StreamResult
				res, err = e.ExecuteStream(ctx, a, req, opts)
				if err == nil {
					for c := range res.Chunks {
						if c.Err != nil {
							err = c.Err
						}
						if strings.Contains(string(c.Payload), "fixture-private") {
							t.Fatal("raw upstream error forwarded")
						}
					}
				}
			} else {
				_, err = e.Execute(ctx, a, req, opts)
			}
			var se statusErr
			if !errors.As(err, &se) || se.StatusCode() != tc.code || strings.Contains(err.Error(), "fixture-private") {
				t.Errorf("wanted a sanitized HTTP %d, got %v", tc.code, err)
			}
			if tc.hint != "" && (se.RetryAfter() == nil || *se.RetryAfter() != 71*time.Second || se.Headers().Get("Retry-After") != "71") {
				t.Errorf("missing rate limit delay: %v", se.RetryAfter())
			}
			if err := usage.DefaultManager().Barrier(ctx); err != nil {
				t.Fatal(err)
			}
			collector.mu.Lock()
			defer collector.mu.Unlock()
			if len(collector.records) != 1 {
				t.Fatalf("want one usage record, got %d", len(collector.records))
			}
			got := collector.records[0]
			if !got.Failed || got.Detail.TotalTokens != 17 || got.Stream != tc.stream || got.Model != req.Model {
				t.Errorf("incorrect failure usage: failed=%t total=%d stream=%v model=%s", got.Failed, got.Detail.TotalTokens, got.Stream, got.Model)
			}
		})
	}
}
