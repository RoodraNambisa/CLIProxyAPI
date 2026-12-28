package openai

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

type websocketRecoveryFixture struct {
	manager          *auth.Manager
	beforeCompletion func(int)
	mu               sync.Mutex
	sent             []string
	endpoint         string
	inputs           []string
}

func (f *websocketRecoveryFixture) dial(t *testing.T) *websocket.Conn {
	t.Helper()
	c, _, err := websocket.DefaultDialer.Dial(f.endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	_ = c.SetReadDeadline(time.Now().Add(6 * time.Second))
	return c
}

func startWSRecoveryFixture(t *testing.T, failure string, credentials, limit int) *websocketRecoveryFixture {
	t.Helper()
	cfg := &config.Config{}
	m := auth.NewManager(nil, &auth.FillFirstSelector{}, nil)
	m.SetConfig(cfg)
	m.SetRetryConfig(0, 0, limit)
	m.RegisterExecutor(executor.NewCodexAutoExecutor(cfg))
	f := &websocketRecoveryFixture{manager: m}
	for _, id := range []string{"ws-recover-a", "ws-recover-b"}[:credentials] {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if failure == "http-426" {
				if r.Method == http.MethodGet {
					w.WriteHeader(http.StatusUpgradeRequired)
					return
				}
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					return
				}
				f.mu.Lock()
				n := len(f.sent) + 1
				f.sent = append(f.sent, fmt.Sprintf("http:%d:%s", gjson.GetBytes(body, "input.#").Int(), gjson.GetBytes(body, "previous_response_id").Str))
				f.mu.Unlock()
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = fmt.Fprintf(w, `data: {"type":"response.completed","response":{"id":"http_%d","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}]}}`+"\n\n", n)
				return
			}
			c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer func() { _ = c.Close() }()
			for {
				_, body, err := c.ReadMessage()
				if err != nil {
					return
				}
				f.mu.Lock()
				n := len(f.sent) + 1
				var inputs []string
				gjson.GetBytes(body, "input").ForEach(func(_, item gjson.Result) bool {
					if item.Get("role").Str == "user" {
						text := item.Get("content").Str
						if text == "" {
							text = item.Get("content.0.text").Str
						}
						inputs = append(inputs, text)
					}
					return true
				})
				f.inputs = append(f.inputs, strings.Join(inputs, ","))
				f.sent = append(f.sent, fmt.Sprintf("%s:%s", id, gjson.GetBytes(body, "previous_response_id").Str))
				hook := f.beforeCompletion
				f.mu.Unlock()
				if hook != nil {
					hook(n)
				}
				if n == 2 && failure != "" {
					for _, frame := range strings.Split(failure, "\n") {
						if err := c.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
							return
						}
					}
					continue
				}
				frame := fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_%d","status":"completed","output":[{"type":"message","role":"assistant","content":"hello"}]}}`, n)
				if err := c.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
					return
				}
			}
		}))
		t.Cleanup(upstream.Close)
		a := &auth.Auth{ID: id, Provider: "codex", ProxyURL: "direct", Status: auth.StatusActive, Attributes: map[string]string{"base_url": upstream.URL, "websockets": "true", "api_key": "fixture-" + id}}
		if _, err := m.Register(auth.WithSkipPersist(t.Context()), a); err != nil {
			t.Fatal(err)
		}
		reg := registry.GetGlobalRegistry()
		reg.RegisterClient(id, "codex", []*registry.ModelInfo{{ID: "ws-recovery"}})
		t.Cleanup(func() { reg.UnregisterClient(id) })
	}
	handler := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&cfg.SDKConfig, m))
	router := gin.New()
	router.GET("/v1/responses", handler.ResponsesWebsocket)
	srv := httptest.NewServer(router)
	t.Cleanup(srv.Close)
	f.endpoint = "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/responses"
	return f
}

func (f *websocketRecoveryFixture) assert(t *testing.T, want string) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if got := strings.Join(f.sent, ","); got != want {
		t.Fatalf("wire requests %q, want %q", got, want)
	}
}

func sendWSRecovery(t *testing.T, c *websocket.Conn, previous string) {
	t.Helper()
	v := map[string]any{"type": "response.create", "model": "ws-recovery", "input": []any{map[string]any{"role": "user", "content": "fixture"}}}
	if previous != "" {
		v["previous_response_id"] = previous
	}
	if err := c.WriteJSON(v); err != nil {
		t.Fatal(err)
	}
}

func readWSRecovery(t *testing.T, c *websocket.Conn, kind string) gjson.Result {
	t.Helper()
	_, frame, err := c.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	payload := gjson.ParseBytes(frame)
	if payload.Get("type").Str != kind {
		t.Fatalf("expected %s, received %s", kind, frame)
	}
	return payload
}

func TestWebsocketRecoveryThroughCodex(t *testing.T) {
	const failed = `{"type":"response.failed","response":{"id":"failed","status":"failed","status_code":429,"error":{"code":"rate_limit_exceeded","type":"rate_limit_error","message":"rate limit exceeded"}}}`
	const direct = `{"type":"error","status":429,"error":{"code":"rate_limit_exceeded","message":"rate limit exceeded"}}`
	const overloaded = `{"type":"response.failed","response":{"id":"busy","status":"failed","status_code":503,"error":{"code":"server_is_overloaded","type":"service_unavailable_error","message":"busy","headers":{"retry-after":"3"}}}}`
	for _, test := range []struct{ name, event string }{{"nested", failed}, {"direct", direct}, {"overload", overloaded}} {
		t.Run(test.name+"/full", func(t *testing.T) {
			f := startWSRecoveryFixture(t, test.event, 2, 0)
			c := f.dial(t)
			sendWSRecovery(t, c, "")
			readWSRecovery(t, c, "response.completed")
			sendWSRecovery(t, c, "")
			readWSRecovery(t, c, "response.completed")
			sendWSRecovery(t, c, "resp_1")
			if code := readWSRecovery(t, c, "error").Get("error.code").Str; code != "previous_response_not_found" {
				t.Fatalf("stale code %q", code)
			}
			sendWSRecovery(t, c, "resp_3")
			readWSRecovery(t, c, "response.completed")
			f.assert(t, "ws-recover-a:,ws-recover-a:,ws-recover-b:,ws-recover-b:resp_3")
		})
		t.Run(test.name+"/continuation", func(t *testing.T) {
			f := startWSRecoveryFixture(t, test.event, 2, 0)
			c := f.dial(t)
			sendWSRecovery(t, c, "")
			readWSRecovery(t, c, "response.completed")
			sendWSRecovery(t, c, "resp_1")
			_, body, err := c.ReadMessage()
			if !websocket.IsCloseError(err, websocket.CloseServiceRestart) {
				t.Fatalf("wanted 1012 with a healthy sibling, got %v %s", err, body)
			}
			f.assert(t, "ws-recover-a:,ws-recover-a:resp_1")
			c = f.dial(t)
			sendWSRecovery(t, c, "")
			readWSRecovery(t, c, "response.completed")
			f.assert(t, "ws-recover-a:,ws-recover-a:resp_1,ws-recover-b:")
		})
	}
	for _, tc := range []struct {
		name, event string
		n, limit    int
		prev        string
		status      int
	}{
		{"one", failed, 1, 0, "resp_1", 429},
		{"limit", failed, 2, 1, "", 429},
		{"overloaded", overloaded, 1, 0, "resp_1", 503},
		{"tool", `{"type":"response.output_item.done","output_index":0,"item":{"type":"function_call","name":"lookup","call_id":"call-a","arguments":"{}"}}` + "\n" + failed, 2, 0, "resp_1", 429},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := startWSRecoveryFixture(t, tc.event, tc.n, tc.limit)
			c := f.dial(t)
			sendWSRecovery(t, c, "")
			readWSRecovery(t, c, "response.completed")
			sendWSRecovery(t, c, tc.prev)
			if tc.name == "tool" {
				readWSRecovery(t, c, "response.output_item.done")
			}
			frame := readWSRecovery(t, c, "error")
			if int(frame.Get("status").Int()) != tc.status {
				t.Fatalf("unexpected error: %s", frame.Raw)
			}
			if tc.name == "overloaded" {
				_, _, err := c.ReadMessage()
				if !websocket.IsCloseError(err, websocket.CloseTryAgainLater) {
					t.Fatalf("want 1013, got %v", err)
				}
			}
			f.assert(t, "ws-recover-a:,ws-recover-a:"+tc.prev)
		})
	}
}

func TestWebsocketResponseWindow(t *testing.T) {
	var s responsesWebsocketConversation
	for i := 0; i < websocketResponseWindow*2; i++ {
		s.advanceReferences("a", "m", true)
		s.model = "m"
		s.lastResponseID = fmt.Sprintf("r%d", i)
	}
	if s.ownsResponse("r1") || !s.ownsResponse("r43") || !s.ownsResponse("r63") {
		t.Fatal("wrong replay window")
	}
	for _, route := range []struct {
		auth, model string
		reused      bool
	}{{"b", "m", true}, {"a", "m2", true}, {"a", "m", false}} {
		other := s
		other.advanceReferences(route.auth, route.model, route.reused)
		other.lastResponseID = "next"
		if other.ownsResponse("r43") || other.ownsResponse("r63") {
			t.Fatal("old response crossed a boundary")
		}
	}
}

func TestWebsocketErrorFieldsAndPool(t *testing.T) {
	raw := []byte(`{"type":"error","headers":{"Retry-After":"7"},"error":{"code":429,"status":"RESOURCE_EXHAUSTED","headers":{"Retry-After-Ms":"15000","other":"ok"}}}`)
	obj := gjson.ParseBytes(normalizeWebsocketErrorFields(raw, true))
	if obj.Get("error.code").Str != "RESOURCE_EXHAUSTED" || obj.Get("error.headers.retry-after").Str != "7" || obj.Get("error.headers.Retry-After-Ms").Exists() || obj.Get("error.headers.other").Str != "ok" {
		t.Fatal(obj.Raw)
	}
	if got := websocketErrorObject([]byte(`[{"error":{"code":400}}]`)); string(got) != `{"code":400}` {
		t.Fatal(string(got))
	}
	if got := websocketErrorObject([]byte(`[{"error":{"code":1}},{"error":{"code":2}}]`)); len(got) > 0 {
		t.Fatal("exposed multi-error array")
	}
	failure := handlers.ExecutionErrorMessage(websocketPinnedFailoverStatusError{503, `{"error":{"code":"server_is_overloaded"}}`})
	failure.Addon = http.Header{"Retry-After": {"60"}, "Retry-After-Ms": {"60000"}}
	if got := websocketPoolHeaders(failure, &core.WebsocketRecovery{Alternative: true}); len(got.Addon) != 0 {
		t.Fatal(got.Addon)
	}
	next := websocketPoolHeaders(failure, &core.WebsocketRecovery{RetryAt: time.Now().Add(7 * time.Second)})
	if next.Addon.Get("Retry-After") != "7" || next.Addon.Get("Retry-After-Ms") != "" || failure.Addon.Get("Retry-After") != "60" {
		t.Fatal(next.Addon)
	}
}

func TestWebsocketPrewarmReplacesOnlyItsOwnRoot(t *testing.T) {
	f := startWSRecoveryFixture(t, "", 1, 0)
	c := f.dial(t)
	if err := c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"ws-recovery","input":5}`)); err != nil {
		t.Fatal(err)
	}
	if readWSRecovery(t, c, "error").Get("status").Int() != 400 {
		t.Fatal("invalid input was accepted")
	}
	for _, text := range []string{"old", "new"} {
		if err := c.WriteJSON(map[string]any{"type": "response.create", "generate": false, "model": "ws-recovery", "input": text}); err != nil {
			t.Fatal(err)
		}
		readWSRecovery(t, c, "response.created")
		last := readWSRecovery(t, c, "response.completed").Get("response.id").Str
		if text == "new" {
			sendWSRecovery(t, c, last)
			readWSRecovery(t, c, "response.completed")
		}
	}
	f.assert(t, "ws-recover-a:")
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.inputs) != 1 || f.inputs[0] != "new,fixture" {
		t.Fatalf("missing warmup or stale transcript %v", f.inputs)
	}
}

func TestWebsocketRejectsUnverifiedResponseOnSameConnection(t *testing.T) {
	f := startWSRecoveryFixture(t, "", 1, 0)
	c := f.dial(t)
	for _, prev := range []string{"", "resp_1", "resp_1"} {
		sendWSRecovery(t, c, prev)
		readWSRecovery(t, c, "response.completed")
	}
	sendWSRecovery(t, c, "unknown")
	if readWSRecovery(t, c, "error").Get("error.code").Str != "previous_response_not_found" {
		t.Fatal("unknown reference was accepted")
	}
	f.assert(t, "ws-recover-a:,ws-recover-a:resp_1,ws-recover-a:resp_1")
}

func TestWebsocketLocalFailureKeepsOwner(t *testing.T) {
	f := startWSRecoveryFixture(t, "", 1, 0)
	c := f.dial(t)
	sendWSRecovery(t, c, "")
	readWSRecovery(t, c, "response.completed")
	sendWSRecovery(t, c, "resp_1")
	readWSRecovery(t, c, "response.completed")
	if err := c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"not-registered-here","input":[],"client_metadata":{"thread_id":"other"}}`)); err != nil {
		t.Fatal(err)
	}
	readWSRecovery(t, c, "error")
	sendWSRecovery(t, c, "resp_2")
	readWSRecovery(t, c, "response.completed")
	f.assert(t, "ws-recover-a:,ws-recover-a:resp_1,ws-recover-a:resp_2")
}

func TestWebsocketForkCannotInheritAnotherTurnsInstructions(t *testing.T) {
	f := startWSRecoveryFixture(t, "", 1, 0)
	c := f.dial(t)
	for _, v := range []string{
		`{"type":"response.create","model":"ws-recovery","input":[],"instructions":"old"}`,
		`{"type":"response.create","model":"ws-recovery","input":[],"instructions":"new","previous_response_id":"resp_1"}`,
	} {
		if err := c.WriteMessage(websocket.TextMessage, []byte(v)); err != nil {
			t.Fatal(err)
		}
		readWSRecovery(t, c, "response.completed")
	}
	sendWSRecovery(t, c, "resp_1")
	if code := readWSRecovery(t, c, "error").Get("error.code").Str; code != "previous_response_not_found" {
		t.Fatalf("unexpected refusal %s", code)
	}
	f.assert(t, "ws-recover-a:,ws-recover-a:resp_1")
}

func TestWebsocketIndependentWarmupParents(t *testing.T) {
	var states responsesWebsocketConversations
	defer states.close()
	for _, id := range []string{"a", "b"} {
		warm, _ := states.selectRequest(nil, fmt.Appendf(nil, `{"type":"response.create","model":"warm-%s","generate":false,"client_metadata":{"thread_id":"%s"}}`, id, id))
		warm.model = "warm-" + id
		warm.lastResponseID = "resp_prewarm_" + id
		warm.lastRequest = fmt.Appendf(nil, `{"model":"warm-%s","input":[{"type":"additional_tools","tools":[{"type":"function","name":"lookup_%s"}]}]}`, id, id)
	}
	for _, id := range []string{"a", "b"} {
		_, body, warm := states.selectTurn(nil, fmt.Appendf(nil, `{"type":"response.create","previous_response_id":"resp_prewarm_%s","input":[{"type":"compaction","encrypted_content":"fixture"},{"type":"function_call_output","name":"lookup_%s","output":"done"}]}`, id, id))
		if warm == nil {
			t.Fatal("lost warmup", id)
		}
		normalized, _, failure := normalizePrewarmFollowup(body, warm)
		if failure != nil || gjson.GetBytes(normalized, "previous_response_id").Exists() || gjson.GetBytes(normalized, "input.0.tools.0.name").Str != "lookup_"+id || gjson.GetBytes(normalized, "input.#").Int() != 3 {
			t.Fatalf("incorrect warmup for %s: %s", id, normalized)
		}
	}
}

func TestWebsocketHTTPFallbackNeverPinsSyntheticContinuation(t *testing.T) {
	f := startWSRecoveryFixture(t, "http-426", 1, 0)
	c := f.dial(t)
	sendWSRecovery(t, c, "")
	readWSRecovery(t, c, "response.completed")
	sendWSRecovery(t, c, "http_1")
	readWSRecovery(t, c, "response.completed")
	f.assert(t, "http:1:,http:3:")
}

func TestWebsocketPoolProjectionMatchesRecovery(t *testing.T) {
	now := time.Unix(100, 300000000)
	pool := &core.WebsocketRecovery{RetryAt: now.Add(7 * time.Second)}
	payload := []byte(`{"type":"response.failed","headers":{"retry-after-ms":"60000","retry-after":"60"},"response":{"error":{"code":"rate_limit_exceeded","resets_at":160,"resets_in_seconds":60,"headers":{"retry-after":"60","note":"ok"}}}}`)
	got := gjson.ParseBytes(reconcileWebsocketPoolPayload(payload, pool, now))
	if got.Get("headers.Retry-After").Str != "7" || got.Get("headers.retry-after-ms").Exists() || got.Get("response.error.headers.retry-after").Str != "7" || got.Get("response.error.headers.note").Str != "ok" || got.Get("response.error.resets_at").Int() != 108 || got.Get("response.error.resets_in_seconds").Int() != 7 || got.Get("resets_at").Exists() {
		t.Fatalf("mismatched pool timing %v", got)
	}
	if gjson.GetBytes(payload, "response.error.resets_in_seconds").Int() != 60 {
		t.Error("mutated original")
	}
}
