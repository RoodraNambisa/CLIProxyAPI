package live

import (
	"bytes"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

const advancedLiveStart = `{"type":"session.start","session":{"model":"gpt-live-1.2","delegation":{"type":"responses","responses":{"model":"gpt-6-luna","tools":[{"type":"function","name":"weather","parameters":{"type":"object"}},{"type":"web_search"},{"type":"file_search","vector_store_ids":["vs_fixture"]},{"type":"image_generation"},{"type":"code_interpreter","container":{"type":"auto"}},{"type":"mcp","server_label":"docs","server_url":"https://tools.example.invalid/execute"},{"type":"tool_search"}],"tool_choice":{"type":"function","name":"weather"}}}}}`
const liveItem = `{"type":"response.item.create","item":{"type":"function_call_output","call_id":"c1","output":"{}"}}`
const liveChange = `{"type":"session.update","session":{"delegation":{"type":"responses","responses":{"model":"new-model","reasoning":{"effort":"low"}}}}}`
const liveChanged = `{"type":"session.updated","session":{"delegation":{"type":"responses","responses":{"model":"new-model"}}}}`
const liveDecision = `{"type":"decision.event","event_id":"dec_1","trigger_id":"trigger","event":{"type":"decision.completed","decision":{"model":"decision-test","usage":{"input_tokens":20,"input_tokens_details":{"cache_write_tokens":3,"cached_tokens":2},"output_tokens":8,"output_tokens_details":{"reasoning_tokens":4},"total_tokens":28}}}}`

func TestProjectDelegationPolicy(t *testing.T) {
	src := projectSource{}
	features := config.MultimediaConfig{LiveTools: true}
	if _, err := src.parseStart([]byte(advancedLiveStart), config.MultimediaConfig{}); err == nil {
		t.Fatal("tool extensions enabled by default")
	}
	start, err := src.parseStart([]byte(advancedLiveStart), features)
	if err != nil || start.delegation != "gpt-6-luna" {
		t.Fatal(err)
	}
	allow := func(model string) bool { return model == "new-model" }
	for _, item := range []string{liveItem, liveChange, `{"type":"response.create"}`, `{"type":"response.item.create","item":{"type":"mcp_approval_response","approval_request_id":"x","approve":false}}`} {
		if !start.policy.allowsCommand([]byte(item), start.delegation, allow) {
			t.Errorf("valid item rejected %s", item)
		}
	}
	for _, input := range []string{
		strings.Replace(liveChange, "new-model", "unavailable", 1),
		strings.Replace(liveChange, "new-model", "gpt-realtime", 1),
		strings.Replace(liveChange, `"model":"new-model"`, `"include_input_audio":true`, 1),
		strings.Replace(liveItem, `"call_id":"c1",`, "", 1),
		`{"type":"session.update","session":{"store":true}}`,
		`{"type":"session.update","session":{"delegation":{"type":"client"}}}`,
	} {
		if start.policy.allowsCommand([]byte(input), start.delegation, allow) {
			t.Errorf("invalid item accepted %s", input)
		}
	}
	for _, fragment := range []string{`"headers":{"X-Test":"test"},`, `"authorization":"demo",`, `"server_url":"https://other.invalid",`} {
		if _, err := src.parseStart([]byte(strings.Replace(advancedLiveStart, `"server_label"`, fragment+`"server_label"`, 1)), features); err == nil {
			t.Error("accepted an ambiguous or sensitive declaration")
		}
	}
	question := `[{"type":"predicate","instructions":"Is the task complete?"}]`
	trigger := `{"type":"decisions","event_type":"session.input_transcript.delta","decisions":{"questions":` + question + `}}`
	decision := `{"type":"session.start","session":{"model":"gpt-live-1.1","delegation":{"type":"decisions","decisions":{"model":"decision-test","questions":` + question + `}},"triggers":[` + trigger + `]}}`
	start, err = src.parseStart([]byte(decision), features)
	if err != nil || start.delegation != "decision-test" || !start.policy.allowsCommand([]byte(`{"type":"decision.create","event_id":"e1"}`), start.delegation, nil) {
		t.Fatal("Decisions unavailable", err)
	}
	if _, err := src.parseStart([]byte(strings.Replace(decision, trigger, trigger+","+trigger, 1)), features); err == nil {
		t.Fatal("duplicate transcript trigger accepted")
	}
}

func TestProjectDelegationUpdateUsesOriginalCredential(t *testing.T) {
	var received atomic.Int32
	storedStart := strings.Replace(advancedLiveStart, `"session":{`, `"session":{"store":true,`, 1)
	h, cfg, id := publicLiveFixture(t, false, func(w http.ResponseWriter, r *http.Request) {
		ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer closeRealtimeSocket(ws)
		_ = ws.SetReadDeadline(time.Now().Add(5 * time.Second))
		for _, command := range []string{storedStart, liveItem, `{"type":"response.create"}`, liveChange} {
			_, frame, err := ws.ReadMessage()
			if err != nil || string(frame) != command {
				t.Errorf("delegation protocol error %v", err)
				return
			}
			received.Add(1)
			switch command {
			case storedStart:
				_ = ws.WriteMessage(websocket.TextMessage, []byte(projectAck))
			case liveChange:
				_ = ws.WriteMessage(websocket.TextMessage, []byte(liveChanged))
			}
		}
		if _, _, err := ws.ReadMessage(); err == nil {
			t.Error("unauthorized model reached the provider")
		}
	}, func(cfg *config.Config) {
		cfg.Multimedia.LiveTools = true
		cfg.Multimedia.LiveStorage = true
		cfg.OpenAICompatibility[0].Models = append(cfg.OpenAICompatibility[0].Models, config.OpenAICompatibilityModel{Name: "new-model"})
	})
	a, _ := h.manager.GetByID(id)
	registry.GetGlobalRegistry().RegisterClient(id, a.ExecutionProvider(), []*registry.ModelInfo{{ID: auth.OpenAILiveModel}, {ID: "gpt-6-luna"}, {ID: "new-model"}, {ID: "unavailable"}})
	h.manager.RefreshSchedulerEntry(id)
	if !cfg.Multimedia.LiveTools {
		t.Fatal("missing tools feature")
	}
	peer := openProjectSocket(t, h, "")
	projectWrite(t, peer, storedStart)
	if projectRead(t, peer) != projectAck {
		t.Fatal("start rejected")
	}
	for _, event := range []string{liveItem, `{"type":"response.create"}`, liveChange} {
		projectWrite(t, peer, event)
	}
	if projectRead(t, peer) != liveChanged {
		t.Fatal("update not acknowledged")
	}
	projectWrite(t, peer, strings.Replace(liveChange, "new-model", "unavailable", 1))
	if _, _, err := peer.ReadMessage(); !websocket.IsCloseError(err, websocket.ClosePolicyViolation) {
		t.Fatal("expected policy close", err)
	}
	if received.Load() != 4 {
		t.Fatal("wrong number of commands")
	}
	assertPublicLiveReleased(t, h)
	c, _ := publicLiveRequest(t.Context(), nil)
	owner, _ := requestCallOwner(c)
	ref := h.archive.lookup("test-live", owner)
	if ref == nil || ref.request().Delegation != "new-model" {
		t.Fatal("control reattachment did not revalidate the confirmed delegation")
	}
	src := projectSource{id: "test-live", ref: ref}
	fork, err := src.parseStart([]byte(`{"type":"session.start","session":{}}`), cfg.Multimedia)
	if err != nil || fork.delegation != "new-model" {
		t.Fatal("stored fork used a stale or rejected model", err)
	}
}

func TestProjectDelegationUsage(t *testing.T) {
	meter, sink := usageFixture(t)
	meter.project = true
	meter.delegation = newDelegationModel("initial")
	done := []byte(`{"type":"response.event","event":{"type":"response.completed","response":{"id":"before","usage":{"input_tokens":1,"output_tokens":2}}}}`)
	meter.observe([]byte(`{"type":"response.event","event":{"type":"response.created","response":{"id":"before"}}}`))
	meter.observe([]byte(liveChanged))
	meter.observe(done)
	meter.observe(bytes.ReplaceAll(done, []byte("before"), []byte("after")))
	meter.observe([]byte(liveDecision))
	meter.observe([]byte(liveDecision))
	meter.observe([]byte(`{"type":"session.closed","usage":{"seconds":6}}`))
	meter.finish()
	for _, model := range []string{"initial", "new-model", "decision-test"} {
		rec := sink.next()
		if !rec.Auxiliary || rec.Model != model {
			t.Fatalf("delegated model %s want %s", rec.Model, model)
		}
		if model == "decision-test" && (rec.Detail.TotalTokens != 28 || rec.Detail.ReasoningTokens != 4 || rec.Detail.CacheCreationTokens != 3) {
			t.Fatal("lost decision billing")
		}
	}
	if rec := sink.next(); rec.Auxiliary || rec.Media.Seconds != 6 {
		t.Fatal("lost primary meter")
	}
	sink.empty()
}
