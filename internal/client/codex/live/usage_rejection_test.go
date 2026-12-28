package live

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageRejectedVoiceBeforeAndAfterUpgrade(t *testing.T) {
	const rejected = `{"type":"error","error":{"code":"invalid_intent","message":"private-fixture"}}`
	t.Run("rejected offer", func(t *testing.T) {
		cfg := &config.Config{}
		cfg.Codex.LiveEnabled = true
		h, _, _, _ := newLiveCallsFixture(t, cfg, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(rejected))
		})
		sink := observeUsage(t, h)
		if w := callHandlerRequest(t, h, "/v1/live", "application/sdp", strings.NewReader("v=0")); w.Code != 400 {
			t.Fatal("status", w.Code)
		}
		r := sink.next()
		if !r.Failed || r.UpstreamStatusCode != 400 || r.StatusCode != 400 || !strings.HasSuffix(r.UpstreamTarget, "/backend-api/codex/realtime/calls") || r.Media.Status != "unknown" || r.Media.Kind != "live" {
			t.Fatal("missing signaling failure evidence")
		}
		sink.empty()
	})
	for _, tc := range []struct{ name, after, code string }{
		{"error only", "", "invalid_intent"},
		{"successful update", `{"type":"session.updated"}`, ""},
		{"successful response", realtimeDone, ""},
		{"response failed", `{"type":"response.done","response":{"id":"r","status":"failed","status_details":{"error":{"code":"private-fixture"}},"usage":{"input_tokens":2,"output_tokens":1}}}`, "realtime_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, sink := usageFixture(t)
			m.base.UpstreamTransport = usage.TransportWebSocket
			m.observe([]byte(rejected))
			m.observe([]byte(tc.after))
			m.finish()
			r := sink.next()
			if r.Failed != (tc.code != "") || r.ErrorCode != tc.code {
				t.Fatal("incorrect outcome", r.Failed, r.ErrorCode)
			}
			if encoded, _ := json.Marshal(r); strings.Contains(string(encoded), "private-fixture") {
				t.Fatal("unfiltered error content")
			}
			if r.Failed && r.Execution.Status != usage.StatusFailed {
				t.Fatal("missing failure status")
			}
			if tc.name == "response failed" && r.Detail.TotalTokens != 3 {
				t.Fatal("lost usage for failed response")
			}
			sink.empty()
		})
	}
}
