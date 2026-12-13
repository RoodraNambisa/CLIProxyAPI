package executor

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestUsageReasoningWebsocketContinuations(t *testing.T) {
	// Exercise an endpoint that accepts a timeline. Other routes collapse
	// adjustments into a single request-level effort before reaching the wire.
	info := registry.LookupModelInfo("gpt-6.3-astra", "codex")
	if info == nil || !info.SupportConfigurationUpdate {
		t.Fatal("Astra must accept configuration updates")
	}
	info.ID = "timeline-model"
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(t.Name(), "codex", []*registry.ModelInfo{info})
	t.Cleanup(func() { reg.UnregisterClient(t.Name()) })
	steps := []struct {
		parent                int
		updates, effort, mode string
	}{
		{0, `{"type":"configuration_update","reasoning":{"effort":"medium"}},{"type":"configuration_update","reasoning":{"effort":"disabled"}}`, "", "persistent"},
		{1, "", "", "persistent"},
		{2, `{"type":"configuration_update","reasoning":{"effort":"low"}}`, "low", ""},
		{3, "", "low", ""},
		{1, "", "", "persistent"},
		{0, "", "high", ""},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var upgrader websocket.Upgrader
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer func() { _ = conn.Close() }()
		for i := range steps {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
			if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.created","response":{"model":"served","service_tier":"priority"}}`)); err != nil {
				return
			}
			if err := conn.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf(`{"type":"response.completed","response":{"id":"r%d","status":"completed","output":[],"usage":{"total_tokens":1}}}`, i+1))); err != nil {
				return
			}
		}
	}))
	defer server.Close()
	exec := NewCodexWebsocketsExecutor(&config.Config{})
	exec.store = &codexWebsocketSessionStore{sessions: map[string]*codexWebsocketSession{}}
	defer exec.CloseExecutionSession(t.Name())
	credential := &auth.Auth{ID: t.Name(), Provider: "codex", Attributes: map[string]string{"base_url": server.URL, "api_key": "fixture"}}
	opts := core.Options{SourceFormat: translator.FromString("codex"), Metadata: map[string]any{core.ExecutionSessionMetadataKey: t.Name()}}
	records := make(chan usage.Record, 10)
	usage.RegisterPlugin(&streamTerminalUsagePlugin{authID: t.Name(), records: records})
	for i, step := range steps {
		parent := ""
		if step.parent != 0 {
			parent = fmt.Sprintf(`"previous_response_id":"r%d",`, step.parent)
		}
		body := fmt.Sprintf(`{"model":"timeline-model",%s"reasoning":{"effort":"high"},"input":[%s]}`, parent, step.updates)
		req := core.Request{Model: "timeline-model", Payload: []byte(body)}
		opts.Stream = i%2 == 1
		if opts.Stream {
			result, err := exec.ExecuteStream(t.Context(), credential, req, opts)
			if err != nil {
				t.Fatal(err)
			}
			for chunk := range result.Chunks {
				if chunk.Err != nil {
					t.Fatal(chunk.Err)
				}
			}
		} else if _, err := exec.Execute(t.Context(), credential, req, opts); err != nil {
			t.Fatal(err)
		}
		if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(records) != 1 {
			t.Fatalf("turn %d records %d", i, len(records))
		}
		r := <-records
		if r.ReasoningEffort != step.effort || r.WorkMode != step.mode || r.ResponseModel != "served" || r.ResponseServiceTier != "priority" {
			t.Fatalf("turn %d: %+v", i+1, r)
		}
	}
}
