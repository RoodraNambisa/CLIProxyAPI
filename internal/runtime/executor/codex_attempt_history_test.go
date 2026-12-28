package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	stats "github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestUsageAttemptDetailsWithLocalCodex(t *testing.T) {
	for _, tc := range []struct {
		mode     string
		requests int
		distinct bool
		failure  bool
	}{
		{"single", 1, false, false},
		{"http", 2, true, false},
		{"sse", 2, true, false},
		{"failed", 2, true, true},
		{"bootstrap", 3, false, false},
		{"bootstrap-failure", 2, false, true},
		{"bootstrap-committed", 1, false, true},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			var posts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := int(posts.Add(1))
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "text/event-stream")
				if n < tc.requests || tc.failure {
					if strings.HasPrefix(tc.mode, "bootstrap") {
						control := "event: pending\nid: 1\n\n"
						if tc.mode == "bootstrap-committed" {
							control = "data: " + `{"type":"response.created","response":{"id":"test","status":"in_progress"}}` + "\n\n"
						}
						_, _ = io.WriteString(w, control+"data: "+`{"type":"response.failed","response":{"id":"test","status":"failed","error":{"code":"server_error","message":"synthetic private text"}}}`+"\n\n")
					} else {
						w.WriteHeader(503)
						_, _ = io.WriteString(w, `{"error":{"code":"server_error","message":"synthetic private text"}}`)
					}
					return
				}
				_, _ = io.WriteString(w, "data: "+`{"type":"response.completed","response":{"id":"complete","status":"completed","usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5},"output":[]}}`+"\n\n")
			}))
			defer server.Close()
			cfg := &config.Config{NoCooldownStatusCodes: []int{500, 502, 503, 504}}
			m := auth.NewManager(nil, &auth.FillFirstSelector{}, nil)
			m.SetConfig(cfg)
			m.SetRetryConfig(0, 0, 0)
			m.RegisterExecutor(NewCodexExecutor(cfg))
			model := "usage-attempt-" + tc.mode
			var collectors []*alphaUsageCollector
			indexes := map[string]bool{}
			credentials := 1
			if tc.distinct {
				credentials = 2
			}
			for i := range credentials {
				a := &auth.Auth{ID: fmt.Sprintf("%s-%d", t.Name(), i), Provider: "codex", Status: auth.StatusActive, ProxyURL: "direct", Attributes: map[string]string{"base_url": server.URL, "api_key": fmt.Sprintf("synthetic-secret-%d", i)}}
				registered, err := m.Register(auth.WithSkipPersist(t.Context()), a)
				if err != nil {
					t.Fatal(err)
				}
				indexes[registered.EnsureIndex()] = true
				registry.GetGlobalRegistry().RegisterClient(a.ID, "codex", []*registry.ModelInfo{{ID: model}})
				c := &alphaUsageCollector{authID: a.ID}
				collectors = append(collectors, c)
				usage.RegisterPlugin(c)
				t.Cleanup(func() {
					registry.GetGlobalRegistry().UnregisterClient(a.ID)
					c.mu.Lock()
					c.closed = true
					c.records = nil
					c.mu.Unlock()
				})
			}
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			var failed bool
			if tc.mode == "sse" || strings.HasPrefix(tc.mode, "bootstrap") {
				retries := 0
				if !tc.distinct {
					retries = max(1, tc.requests-1)
				}
				h := handlers.NewBaseAPIHandlers(&config.SDKConfig{Streaming: config.StreamingConfig{BootstrapRetries: retries, TrustUpstreamSSE: true}}, m)
				data, _, errs := h.ExecuteStreamWithAuthManager(ctx, "openai-response", model, []byte(`{"input":[],"stream":true}`), "")
				for data != nil || errs != nil {
					select {
					case _, ok := <-data:
						if !ok {
							data = nil
						}
					case msg, ok := <-errs:
						if !ok {
							errs = nil
						} else if msg != nil {
							failed = true
						}
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
				}
			} else {
				_, err := m.Execute(ctx, []string{"codex"}, core.Request{Model: model, Payload: []byte(`{"input":[]}`)}, core.Options{SourceFormat: translator.FormatOpenAIResponse})
				failed = err != nil
			}
			if int(posts.Load()) != tc.requests || failed != tc.failure {
				t.Fatalf("requests=%d failed=%v", posts.Load(), failed)
			}
			if err := usage.DefaultManager().Barrier(ctx); err != nil {
				t.Fatal(err)
			}
			var rows []usage.Record
			for _, c := range collectors {
				c.mu.Lock()
				rows = append(rows, c.records...)
				c.mu.Unlock()
			}
			if len(rows) != 1 {
				t.Fatalf("got %d logical records", len(rows))
			}
			row := rows[0]
			if row.UpstreamTransport != usage.TransportSSE {
				t.Errorf("missing SSE evidence: %s", row.UpstreamTransport)
			}
			if row.UpstreamTarget != server.URL+"/responses" {
				t.Errorf("target = %q", row.UpstreamTarget)
			}
			h := row.AttemptDetails
			if int(row.Execution.Attempts) != tc.requests || row.Execution.CredentialSwitches != uint16(credentials-1) || row.Failed != tc.failure {
				t.Fatalf("wrong attempts or outcome: %+v", row.Execution)
			}
			if tc.requests == 1 {
				if h != nil {
					t.Fatal("history allocated without a retry")
				}
				return
			}
			data, err := json.Marshal(h)
			if err != nil || strings.Contains(string(data), "synthetic") || strings.Contains(string(data), t.Name()) {
				t.Fatal("unsafe history")
			}
			if h.Len() != tc.requests {
				t.Fatalf("incomplete history: %s", data)
			}
			for n := range h.Len() {
				step := h.At(n)
				if step.UpstreamTransport != "sse" {
					t.Errorf("unexpected retry transport: %s", step.UpstreamTransport)
				}
				if step.UpstreamTarget != server.URL+"/responses" {
					t.Errorf("attempt %d target = %q", n, step.UpstreamTarget)
				}
				want := "failed"
				if !failed && n+1 == tc.requests {
					want = "success"
				}
				if step.Outcome != want || step.Number != uint16(n+1) || step.DurationMS == nil || *step.DurationMS < 0 || !indexes[step.AuthIndex] {
					t.Fatalf("step %d disagrees with transport: %s", n+1, data)
				}
				if tc.distinct && want == "failed" && step.StatusCode != 503 {
					t.Fatalf("missing failure status: %s", data)
				}
				if n > 0 && (step.AuthIndex != h.At(n-1).AuthIndex) != tc.distinct {
					t.Fatalf("incorrect credential attribution: %s", data)
				}
			}
			store := stats.NewRequestStatistics()
			store.Record(ctx, row)
			if store.Summary().TotalRequests != 1 || !failed && store.Summary().TotalTokens != 5 {
				t.Fatal("retry changed totals")
			}
			page := store.Details(stats.DetailQuery{ExecutionFilter: "retried"})
			if len(page.Items) != 1 || page.Items[0].AttemptDetails.Len() != tc.requests {
				t.Fatal("missing trace in details")
			}
			raw, err := json.Marshal(store.Snapshot())
			if err != nil {
				t.Fatal(err)
			}
			var snapshot stats.StatisticsSnapshot
			if err = json.Unmarshal(raw, &snapshot); err != nil {
				t.Fatal(err)
			}
			restored := stats.NewRequestStatistics()
			if restored.MergeSnapshot(snapshot).Added != 1 || restored.MergeSnapshot(snapshot).Skipped != 1 {
				t.Fatal("trace affected identity")
			}
			detail := restored.Details(stats.DetailQuery{}).Items[0]
			after, err := json.Marshal(detail.AttemptDetails)
			if err != nil || string(after) != string(data) {
				t.Fatalf("history changed after restore: %s", after)
			}
		})
	}
}
