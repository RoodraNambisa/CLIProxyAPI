package openai

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

type turnAccess struct{ revoked atomic.Bool }

func (*turnAccess) Identifier() string { return "fixture" }
func (a *turnAccess) Authenticate(context.Context, *http.Request) (*access.Result, *access.AuthError) {
	if a.revoked.Load() {
		return nil, access.NewInvalidCredentialError()
	}
	return &access.Result{Principal: "test", Provider: "fixture"}, nil
}

type socketUsage struct {
	id     string
	events chan usage.Record
}

func (s *socketUsage) HandleUsage(_ context.Context, r usage.Record) {
	if r.AuthID == s.id {
		select {
		case s.events <- r:
		default:
		}
	}
}

type steeringFixture struct {
	sessions         executor.SessionRuntime
	t                *testing.T
	done             chan struct{}
	client, upstream *websocket.Conn
	peers            <-chan *websocket.Conn
	manager          *auth.Manager
	handler          *OpenAIResponsesAPIHandler
	index            string
	access           *turnAccess
	connections      atomic.Int32
	stats            *socketUsage
}

func newSteeringFixture(t *testing.T, enabled bool, limit int) *steeringFixture {
	return newSteeringFixtureForImagePolicy(t, enabled, limit, "")
}

func newSteeringFixtureForImagePolicy(t *testing.T, enabled bool, limit int, mode string) *steeringFixture {
	return newSteeringCombinedFixture(t, enabled, limit, mode, "", `{"type":"response.create","model":"gpt-5.4","input":[]}`)
}

func newSteeringUsageFixture(t *testing.T, enabled bool, limit int, mode, initial string) *steeringFixture {
	return newSteeringCombinedFixture(t, enabled, limit, "", mode, initial)
}

func steeringConfig(enabled bool, limit int) *config.Config {
	cfg := &config.Config{Codex: config.CodexConfig{ResponseSteering: enabled, StreamBootstrapBuffering: enabled}}
	cfg.Routing.PerAuthConcurrency = 1
	cfg.Routing.PerAuthRequestLimit = limit
	cfg.Routing.PerAuthRequestWindowMinutes = 60
	cfg.SDKConfig.CodexResponseSteering = enabled
	return cfg
}

func newSteeringCombinedFixture(t *testing.T, enabled bool, limit int, imagePolicy, mode, initial string, configure ...func(*auth.Auth)) *steeringFixture {
	f := &steeringFixture{t: t, access: &turnAccess{}, done: make(chan struct{})}
	peers := make(chan *websocket.Conn, 4)
	f.peers = peers
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		f.connections.Add(1)
		peers <- conn
	}))
	t.Cleanup(upstream.Close)
	t.Cleanup(f.sessions.Close)
	cfg := steeringConfig(enabled, limit)
	cfg.UsageStatisticsEnabled = mode != ""
	cfg.UsageCorrelationIDMode = mode
	f.manager = auth.NewManager(nil, &auth.FillFirstSelector{}, nil)
	f.manager.SetConfig(cfg)
	f.manager.RegisterExecutor(f.sessions.Codex(cfg))
	id := fmt.Sprintf("steering-%p", f)
	attrs := map[string]string{"api_key": "fixture", "base_url": upstream.URL, "websockets": "true"}
	if imagePolicy != "" {
		attrs[auth.CodexImageGenerationAttributeKey] = imagePolicy
	}
	credential := &auth.Auth{ID: id, Provider: "codex", Status: auth.StatusActive, ProxyURL: "direct", Attributes: attrs}
	for _, apply := range configure {
		apply(credential)
	}
	a, err := f.manager.Register(t.Context(), credential)
	if err != nil {
		t.Fatal(err)
	}
	f.index = a.EnsureIndex()
	registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: "gpt-5.4"}, {ID: "gpt-5.5"}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	f.stats = &socketUsage{id: id, events: make(chan usage.Record, 10)}
	usage.RegisterPlugin(f.stats)
	handler := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&cfg.SDKConfig, f.manager))
	f.handler = handler
	handler.WebsocketAccess = access.NewManager()
	handler.WebsocketAccess.SetProviders([]access.Provider{f.access})
	router := gin.New()
	router.GET("/v1/responses", func(c *gin.Context) {
		defer close(f.done)
		c.Set("accessProvider", "fixture")
		c.Set("apiKey", "test")
		handler.ResponsesWebsocket(c)
	})
	srv := httptest.NewServer(router)
	t.Cleanup(srv.Close)
	f.client, _, err = websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/v1/responses", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.client.Close() })
	f.send(f.client, initial)
	select {
	case f.upstream = <-peers:
	case <-time.After(4 * time.Second):
		t.Fatal("upstream not dialed")
	}
	t.Cleanup(func() { _ = f.upstream.Close() })
	f.read(f.upstream, "response.create")
	f.forward(`{"type":"response.created","response":{"id":"r1","output":[]}}`)
	return f
}
func (f *steeringFixture) send(c *websocket.Conn, payload string) {
	f.t.Helper()
	if err := c.WriteMessage(websocket.TextMessage, []byte(payload)); err != nil {
		f.t.Fatal(err)
	}
}
func (f *steeringFixture) read(c *websocket.Conn, kind string) string {
	f.t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(4 * time.Second))
	_, msg, err := c.ReadMessage()
	if err != nil || gjson.GetBytes(msg, "type").Str != kind {
		f.t.Fatalf("want %s, got %s err=%v", kind, msg, err)
	}
	return string(msg)
}
func (f *steeringFixture) forward(payload string) {
	f.t.Helper()
	f.send(f.upstream, payload)
	f.read(f.client, gjson.Get(payload, "type").Str)
}
func (f *steeringFixture) control(payload string) {
	f.t.Helper()
	f.send(f.client, payload)
	if upstream := f.read(f.upstream, gjson.Get(payload, "type").Str); upstream != payload {
		f.t.Fatalf("control was changed: %s", upstream)
	}
}

// Upstream traffic can reach zero before the terminal write returns and
// enqueues usage. Join the handler before the final usage barrier.
func (f *steeringFixture) closeAndWait() {
	f.t.Helper()
	_ = f.client.Close()
	select {
	case <-f.done:
	case <-time.After(3 * time.Second):
		f.t.Fatal("websocket handler did not finish")
	}
}

func (f *steeringFixture) checkTraffic(active, used int) {
	f.t.Helper()
	limit := time.Now().Add(2 * time.Second)
	for {
		got := f.manager.CredentialTraffic([]string{f.index}, time.Now())
		if len(got) == 1 && got[0].Active == active && got[0].WindowUsed == used {
			return
		}
		if time.Now().After(limit) {
			f.t.Fatalf("want active=%d window=%d; traffic=%+v", active, used, got)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestCodexSteeringEndToEnd(t *testing.T) {
	f := newSteeringFixture(t, true, 6)
	f.checkTraffic(1, 1)
	f.send(f.client, `{"type":"response.interrupt","response_id":"wrong","event_id":"bad"}`)
	if msg := f.read(f.client, "error"); gjson.Get(msg, "event_id").Str != "bad" {
		t.Fatal(msg)
	}
	f.send(f.client, `{"type":"response.create","model":"gpt-5.4","input":[{"role":"user","content":"queued"}],"previous_response_id":"r2"}`)
	f.control(`{"type":"response.steer","previous_response_id":"r1","input":"go","extension":42}`)
	f.checkTraffic(1, 2)
	f.forward(`{"type":"response.steer.accepted","steer":{"id":"s1","previous_response_id":"r1"}}`)
	f.forward(`{"type":"response.incomplete","response":{"id":"r1","status":"incomplete","incomplete_details":{"reason":"steered"},"usage":{"total_tokens":3}}}`)
	f.forward(`{"type":"response.created","response":{"id":"r2","output":[]}}`)
	f.control(`{"type":"response.steer","previous_response_id":"r2","input":"second"}`)
	f.forward(`{"type":"response.steer.failed","steer":{"id":"s2","previous_response_id":"r2"},"error":{"message":"rejected"}}`)
	f.forward(`{"type":"response.completed","response":{"id":"r2","status":"completed","usage":{"total_tokens":7},"output":[]}}`)
	if next := f.read(f.upstream, "response.create"); gjson.Get(next, "previous_response_id").Str != "r2" || gjson.Get(next, "input.0.content").Str != "queued" {
		t.Fatal(next)
	}
	f.forward(`{"type":"response.created","response":{"id":"r3"}}`)
	f.checkTraffic(1, 4)
	f.control(`{"type":"response.interrupt","response_id":"r3","mode":"soft"}`)
	f.forward(`{"type":"response.incomplete","response":{"id":"r3","status":"incomplete","incomplete_details":{"reason":"interrupted"},"usage":{"total_tokens":5}}}`)
	f.checkTraffic(0, 4)
	f.send(f.client, `{"type":"response.create","model":"gpt-5.5","input":[]}`)
	f.read(f.client, "error")
	if f.connections.Load() != 1 {
		t.Fatal("credential or socket changed")
	}
	for _, want := range []int64{3, 7, 5} {
		select {
		case got := <-f.stats.events:
			if got.Detail.TotalTokens != want {
				t.Fatalf("usage=%d want %d", got.Detail.TotalTokens, want)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("missing usage %d", want)
		}
	}
}

func TestCodexSteeringUsageIdentity(t *testing.T) {
	for _, scenario := range []string{"active", "idle", "off", "masked", "absent", "rejected"} {
		t.Run(scenario, func(t *testing.T) {
			f := newSteeringUsageFixture(t, true, 6, "raw", `{"type":"response.create","model":"gpt-5.4","input":[],"client_metadata":{"client_request_id":"first"}}`)
			if scenario == "idle" {
				f.forward(`{"type":"response.completed","response":{"id":"r1","status":"completed","output":[],"usage":{"total_tokens":3}}}`)
				f.checkTraffic(0, 1)
			}
			if scenario == "off" || scenario == "masked" {
				cfg := &config.Config{UsageStatisticsEnabled: true, UsageCorrelationIDMode: scenario, Codex: config.CodexConfig{ResponseSteering: true, StreamBootstrapBuffering: true}}
				cfg.SDKConfig.CodexResponseSteering = true
				cfg.Routing.PerAuthConcurrency = 1
				cfg.Routing.PerAuthRequestLimit = 6
				cfg.Routing.PerAuthRequestWindowMinutes = 60
				f.manager.SetConfig(cfg)
			}
			if scenario == "rejected" {
				f.control(`{"type":"response.steer","previous_response_id":"r1","input":"stop","client_metadata":{"client_request_id":"rejected"}}`)
			}
			frame := `{"type":"response.steer","previous_response_id":"r1","input":"go","client_metadata":{"client_request_id":"second"}}`
			if scenario == "active" || scenario == "off" || scenario == "masked" {
				frame = `{"type":"response.steer","previous_response_id":"r1","input":"go","client_metadata":{"client_request_id":"second","thread_id":"child","parent_thread_id":"root"}}`
			}
			if scenario == "absent" {
				frame = `{"type":"response.steer","previous_response_id":"r1","input":"go"}`
			}
			f.control(frame)
			if scenario == "rejected" {
				f.forward(`{"type":"response.steer.failed","steer":{"id":"rejected","previous_response_id":"r1"}}`)
			}
			f.forward(`{"type":"response.steer.accepted","steer":{"id":"s","previous_response_id":"r1"}}`)
			if scenario == "idle" {
				f.forward(`{"type":"rate_limits.updated","rate_limits":[]}`)
			}
			if scenario != "idle" {
				f.forward(`{"type":"response.incomplete","response":{"id":"r1","status":"incomplete","incomplete_details":{"reason":"steered"},"usage":{"total_tokens":3}}}`)
			}
			f.forward(`{"type":"response.created","response":{"id":"r2"}}`)
			f.forward(`{"type":"response.completed","response":{"id":"r2","status":"completed","output":[],"usage":{"total_tokens":7}}}`)
			used := 2
			if scenario == "rejected" {
				used++
			}
			f.checkTraffic(0, used)
			f.closeAndWait()
			if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(f.stats.events) != 2 {
				t.Fatalf("got %d usage records", len(f.stats.events))
			}
			first, next := <-f.stats.events, <-f.stats.events
			if first.ClientRequestID != "first" || first.Detail.TotalTokens != 3 || next.Detail.TotalTokens != 7 {
				t.Fatal("wrong turn accounting")
			}
			switch scenario {
			case "active":
				if next.CorrelationIDs != (usage.CorrelationIDs{SessionID: "child", ParentSessionID: "root", ClientRequestID: "second"}) {
					t.Fatal("wrong steer lineage")
				}
			case "masked":
				if !strings.HasPrefix(next.ClientRequestID, "sha256:") || !strings.HasPrefix(next.SessionID, "sha256:") || !strings.HasPrefix(next.ParentSessionID, "sha256:") {
					t.Fatal("steer ignored masking after reload")
				}
			case "off", "absent":
				if next.CorrelationIDs != (usage.CorrelationIDs{}) {
					t.Fatal("steer inherited a previous client identifier")
				}
			default:
				if next.ClientRequestID != "second" {
					t.Fatalf("wrong successor ID %q", next.ClientRequestID)
				}
			}
		})
	}
}

func TestCodexSteeringLimitAndRelease(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprint(enabled), func(t *testing.T) {
			f := newSteeringFixture(t, enabled, 1)
			f.send(f.client, `{"type":"response.steer","previous_response_id":"r1","input":"denied"}`)
			msg := f.read(f.client, "error")
			if enabled && gjson.Get(msg, "status").Int() != 429 {
				t.Fatal(msg)
			}
			f.checkTraffic(1, 1)
			f.control(`{"type":"response.interrupt","response_id":"r1"}`)
			_ = f.client.Close()
			f.checkTraffic(0, 1)
		})
	}
}

func TestCodexSteeringReauthAndPending(t *testing.T) {
	f := newSteeringFixture(t, true, 8)
	f.access.revoked.Store(true)
	f.send(f.client, `{"type":"response.steer","previous_response_id":"r1","input":"denied"}`)
	if msg := f.read(f.client, "error"); gjson.Get(msg, "status").Int() != 401 {
		t.Fatal(msg)
	}
	f.access.revoked.Store(false)
	f.control(`{"type":"response.steer","previous_response_id":"r1","input":"more"}`)
	f.forward(`{"type":"response.steer.accepted","steer":{"id":"s1","previous_response_id":"r1"}}`)
	f.forward(`{"type":"response.completed","response":{"id":"r1","status":"completed","output":[{"type":"function_call","call_id":"c1","name":"lookup","arguments":"{}"}]}}`)
	f.forward(`{"type":"response.steer.pending","steer":{"id":"s1","previous_response_id":"r1"},"reason":"waiting_for_required_input"}`)
	f.checkTraffic(0, 2)
	f.send(f.client, `{"type":"response.create","model":"gpt-5.4","input":[]}`)
	f.read(f.client, "error")
	f.send(f.client, `{"type":"response.create","previous_response_id":"r1","input":[{"type":"function_call_output","call_id":"c1","output":"ok"}]}`)
	if got := f.read(f.upstream, "response.create"); gjson.Get(got, "input.0.call_id").Str != "c1" {
		t.Fatal(got)
	}
	f.forward(`{"type":"response.created","response":{"id":"r2"}}`)
	f.forward(`{"type":"response.completed","response":{"id":"r2","status":"completed","output":[]}}`)
	f.checkTraffic(0, 3)
	f.control(`{"type":"response.steer","previous_response_id":"r2","input":"follow"}`)
	f.forward(`{"type":"response.steer.failed","steer":{"id":"s2","previous_response_id":"r2"},"error":{"message":"rejected"}}`)
	f.checkTraffic(0, 4)
}

func TestCodexSteeringTerminalThenPeerClose(t *testing.T) {
	f := newSteeringFixture(t, true, 3)
	f.send(f.upstream, `{"type":"response.completed","response":{"id":"r1","status":"completed","output":[]}}`)
	_ = f.upstream.Close()
	f.read(f.client, "response.completed")
	f.checkTraffic(0, 1)
}

func TestCodexSteeringLateInterruptAndIdleContinuation(t *testing.T) {
	f := newSteeringFixture(t, true, 4)
	f.forward(`{"type":"response.completed","response":{"id":"r1","status":"completed","output":[]}}`)
	f.control(`{"type":"response.steer","previous_response_id":"r1","input":"next"}`)
	f.forward(`{"type":"response.steer.accepted","steer":{"id":"s","previous_response_id":"r1"}}`)
	f.forward(`{"type":"response.created","response":{"id":"r2"}}`)
	// A duplicate stop for the settled parent must not interrupt its successor
	// or produce an error on that successor. An unknown ID still gets a 400.
	f.send(f.client, `{"type":"response.interrupt","response_id":"r1"}`)
	f.send(f.client, `{"type":"response.interrupt","response_id":"wrong","event_id":"foreign"}`)
	if msg := f.read(f.client, "error"); gjson.Get(msg, "event_id").Str != "foreign" {
		t.Fatal(msg)
	}
	f.control(`{"type":"response.interrupt","response_id":"r2"}`)
	f.forward(`{"type":"response.cancelled","response":{"id":"r2","status":"cancelled"}}`)
	f.checkTraffic(0, 2)
}

func TestCodexSteeringAppendAndStandaloneCreate(t *testing.T) {
	f := newSteeringFixture(t, true, 6)
	f.forward(`{"type":"response.completed","response":{"id":"r1","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"old"}]}]}}`)
	f.send(f.client, `{"type":"response.append","input":[{"role":"user","content":"follow"}]}`)
	got := f.read(f.upstream, "response.create")
	if gjson.Get(got, "previous_response_id").Str != "r1" || gjson.Get(got, "input.#").Int() != 1 {
		t.Fatal(got)
	}
	f.forward(`{"type":"response.created","response":{"id":"r2"}}`)
	f.forward(`{"type":"response.completed","response":{"id":"r2","status":"completed","output":[]}}`)
	f.send(f.client, `{"type":"response.create","model":"gpt-5.4","input":[{"role":"user","content":"fresh"}]}`)
	got = f.read(f.upstream, "response.create")
	if gjson.Get(got, "previous_response_id").Exists() || gjson.Get(got, "input.#").Int() != 1 || gjson.Get(got, "input.0.content").Str != "fresh" {
		t.Fatal(got)
	}
	f.forward(`{"type":"response.completed","response":{"id":"r3","status":"completed","output":[]}}`)
	f.checkTraffic(0, 3)
}

func TestCodexSteeringHTTPInterruptCancelsOnlyCurrentResponse(t *testing.T) {
	canceled := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "data: {\"type\":\"response.created\",\"response\":{\"id\":\"running\"}}\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
			close(canceled)
		case <-time.After(5 * time.Second):
		}
	}))
	defer upstream.Close()
	cfg := &config.Config{}
	manager := auth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor.NewCodexAutoExecutor(cfg))
	a, err := manager.Register(t.Context(), &auth.Auth{ID: "interrupt-http", Provider: "codex", Status: auth.StatusActive, ProxyURL: "direct", Attributes: map[string]string{"api_key": "test", "base_url": upstream.URL}})
	if err != nil {
		t.Fatal(err)
	}
	registry.GetGlobalRegistry().RegisterClient(a.ID, "codex", []*registry.ModelInfo{{ID: "gpt-5.4"}})
	defer registry.GetGlobalRegistry().UnregisterClient(a.ID)
	handler := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&cfg.SDKConfig, manager))
	router := gin.New()
	router.GET("/v1/responses", handler.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()
	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	f := &steeringFixture{t: t, client: client}
	f.send(client, `{"type":"response.create","input":[],"model":"gpt-5.4"}`)
	f.read(client, "response.created")
	f.send(client, `{"type":"response.interrupt","response_id":"wrong"}`)
	f.read(client, "error")
	f.send(client, `{"type":"response.interrupt","response_id":"running"}`)
	msg := f.read(client, "response.incomplete")
	if gjson.Get(msg, "response.id").Str != "running" || gjson.Get(msg, "response.incomplete_details.reason").Str != "interrupted" {
		t.Fatal(msg)
	}
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("upstream request still running")
	}
	f.send(client, `{"type":"response.interrupt","response_id":"running"}`)
	f.send(client, `{"type":"response.interrupt","response_id":"unknown","event_id":"unrelated"}`)
	if msg := f.read(client, "error"); gjson.Get(msg, "event_id").Str != "unrelated" || gjson.Get(msg, "status").Int() != 400 {
		t.Fatalf("wrong ID must be rejected, duplicate interrupt must be silent: %s", msg)
	}
}

func TestCodexSteeringRetiredCredentialCannotReceiveControl(t *testing.T) {
	f := newSteeringFixture(t, true, 4)
	a, ok := f.manager.GetByID(f.stats.id)
	if !ok {
		t.Fatal("missing fixture")
	}
	a.Disabled = true
	a.Status = auth.StatusDisabled
	if _, err := f.manager.Update(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	_ = f.client.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.steer","previous_response_id":"r1","input":"denied"}`))
	_ = f.client.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, payload, err := f.client.ReadMessage(); err == nil {
		if gjson.GetBytes(payload, "type").Str != "error" {
			t.Fatalf("disabled credential accepted a request: %s", payload)
		}
	} else if !websocket.IsCloseError(err, websocket.CloseAbnormalClosure, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
		t.Fatalf("unexpected close: %v", err)
	}
	_ = f.client.Close()
	f.checkTraffic(0, 1)
}

func TestCodexSteeringDisabledDuringActiveResponse(t *testing.T) {
	for _, stage := range []string{"handler", "manager", "both"} {
		t.Run(stage, func(t *testing.T) {
			f := newSteeringFixture(t, true, 4)
			cfg := steeringConfig(false, 4)
			if stage != "manager" {
				f.handler.UpdateClients(&cfg.SDKConfig)
			}
			if stage != "handler" {
				f.manager.SetConfig(cfg)
				f.manager.RegisterExecutor(f.sessions.Codex(cfg))
			}
			f.send(f.client, `{"type":"response.steer","event_id":"blocked","previous_response_id":"r1","input":"more"}`)
			// Interrupt is a barrier on the same socket and must still work.
			f.control(`{"type":"response.interrupt","response_id":"r1"}`)
			if msg := f.read(f.client, "error"); gjson.Get(msg, "event_id").Str != "blocked" || gjson.Get(msg, "status").Int() != 403 {
				t.Fatal(msg)
			}
			f.checkTraffic(1, 1)
			f.forward(`{"type":"response.cancelled","response":{"id":"r1","status":"cancelled"}}`)
			f.checkTraffic(0, 1)
			if f.connections.Load() != 1 {
				t.Fatal("rejected steer opened another upstream socket")
			}
		})
	}
}

func TestCodexSteeringCredentialImagePolicy(t *testing.T) {
	for _, idle := range []bool{false, true} {
		t.Run(fmt.Sprintf("idle=%t", idle), func(t *testing.T) {
			f := newSteeringFixtureForImagePolicy(t, true, 3, "chat")
			if idle {
				f.forward(`{"type":"response.completed","response":{"id":"r1","status":"completed","output":[]}}`)
			}
			f.send(f.client, `{"type":"response.steer","previous_response_id":"r1","input":[{"type":"additional_tools","tools":[{"type":"image_generation"},{"type":"function","name":"inspect"}]}],"tools":[{"type":"image_generation"}],"tool_choice":{"type":"image_generation"},"extension":42}`)
			got := f.read(f.upstream, "response.steer")
			if strings.Contains(got, "image_generation") || gjson.Get(got, "input.0.tools.0.name").Str != "inspect" || gjson.Get(got, "extension").Int() != 42 || gjson.Get(got, "previous_response_id").Str != "r1" {
				t.Fatal(got)
			}
			f.checkTraffic(1, 2)
			f.forward(`{"type":"response.steer.accepted","steer":{"id":"s","previous_response_id":"r1"}}`)
			if !idle {
				f.forward(`{"type":"response.incomplete","response":{"id":"r1","status":"incomplete","incomplete_details":{"reason":"steered"}}}`)
			}
			f.forward(`{"type":"response.created","response":{"id":"r2"}}`)
			f.forward(`{"type":"response.completed","response":{"id":"r2","status":"completed","output":[]}}`)
			f.checkTraffic(0, 2)
			if f.connections.Load() != 1 {
				t.Fatal("credential filtering changed upstream connection")
			}
		})
	}
}
