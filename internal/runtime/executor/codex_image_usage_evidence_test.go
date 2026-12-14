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
)

func TestCodexNativeImageUsageEvents(t *testing.T) {
	for _, tc := range []struct {
		name, payload string
		status        usage.ResponseStatus
		effort        usage.Effort
		failed        bool
	}{
		{"single", "data: " + `{"type":"response.completed","response":{"status":"completed","reasoning":{"effort":"high"},"output":[]}}` + "\n\n", usage.StatusCompleted, usage.EffortHigh, false},
		{"multi", "data: " + `{"type":"response.completed",` + "\n" + "data: " + `"response":{"status":"completed","reasoning":{"effort":"high"},"output":[]}}` + "\n\n", usage.StatusCompleted, usage.EffortHigh, false},
		{"error", "data: " + `{"type":"error","error":{"code":"server_error","message":"synthetic"}}` + "\n\n", usage.StatusFailed, 0, true},
		{"escaped", "data: " + `{"type":"respons\u0065.completed","response":{"status":"completed","reasoning":{"effort":"high"},"output":[]}}` + "\n\n", usage.StatusCompleted, usage.EffortHigh, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			read := captureCodexRequestUsage(t)
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, tc.payload)
			}))
			defer s.Close()
			e := NewCodexExecutor(&config.Config{})
			a := &auth.Auth{ID: t.Name(), Provider: "codex", ProxyURL: "direct", Attributes: map[string]string{"base_url": s.URL, "api_key": "test-only-credential"}}
			req := core.Request{Model: "gpt-image-2", Payload: []byte(`{"prompt":"fixture"}`)}
			opts := core.Options{SourceFormat: translator.FromString(codexOpenAIImageSourceFormat), Alt: codexOpenAIImageGenerations}
			st, err := e.ExecuteStream(t.Context(), a, req, opts)
			if err == nil {
				for ch := range st.Chunks {
					if ch.Err != nil {
						err = ch.Err
					}
				}
			}
			row := read()

			if (err != nil) != tc.failed || row.Failed != tc.failed {
				t.Fatal("unexpected original stream result")
			}
			if row.Execution.Status != tc.status || row.Execution.ResponseEffort != tc.effort {
				t.Error("reporter disagrees with accepted lifecycle event")
			}
		})
	}
}
