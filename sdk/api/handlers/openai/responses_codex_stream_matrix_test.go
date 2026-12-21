package openai

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/klauspost/compress/zstd"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/api/middleware"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	_ "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/codex/openai/responses"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

const (
	matrixToolCall   = `{"type":"function_call","id":"fc_1","name":"lookup","call_id":"call_1","arguments":"{\"q\":\"x\"}","status":"completed"}`
	matrixToolResult = `{"type":"function_call_output","call_id":"call_1","output":"ready"}`
	matrixUser       = `{"role":"user","content":"start"}`
)

// Keep the entire first turn below the bootstrap limit. A large opening frame
// can force a flush and hide missing separators between translated messages.
func codexMatrixEvents() [][]string {
	const tokens = `"usage":{"input_tokens":3,"output_tokens":2,"total_tokens":5,"input_tokens_details":{"cached_tokens":0},"output_tokens_details":{"reasoning_tokens":0}}`
	large := strings.Repeat("x", 64<<10)
	text := "ab" + large
	message := `{"type":"message","id":"msg_2","role":"assistant","status":"completed","content":[{"type":"output_text","text":"` + text + `"}]}`
	return [][]string{{
		`{"type":"response.created","response":{"id":"resp_1","model":"matrix-upstream","status":"in_progress","output":[]}}`,
		`{"type":"response.in_progress","response":{"id":"resp_1","status":"in_progress"}}`,
		`{"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"fc_1","name":"lookup","call_id":"call_1","arguments":"","status":"in_progress"}}`,
		`{"type":"response.function_call_arguments.delta","item_id":"fc_1","output_index":0,"delta":"{"}`,
		`{"type":"response.function_call_arguments.delta","item_id":"fc_1","output_index":0,"delta":"\"q\":\"x\""}`,
		`{"type":"response.function_call_arguments.delta","item_id":"fc_1","output_index":0,"delta":"}"}`,
		`{"type":"response.function_call_arguments.done","item_id":"fc_1","output_index":0,"arguments":"{\"q\":\"x\"}"}`,
		`{"type":"response.output_item.done","output_index":0,"item":` + matrixToolCall + `}`,
		`{"type":"response.completed","response":{"id":"resp_1","model":"matrix-upstream","status":"completed","output":[` + matrixToolCall + `],` + tokens + `}}`,
	}, {
		`{"type":"response.created","response":{"id":"resp_2","model":"matrix-upstream","status":"in_progress","output":[]}}`,
		`{"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"msg_2","role":"assistant","status":"in_progress","content":[]}}`,
		`{"type":"response.output_text.delta","delta":"a"}`,
		`{"type":"response.output_text.delta","delta":"b"}`,
		`{"type":"response.output_text.delta","delta":"` + large + `"}`,
		`{"type":"response.output_text.done","text":"` + text + `"}`,
		`{"type":"response.output_item.done","output_index":0,"item":` + message + `}`,
		`{"type":"response.completed","response":{"id":"resp_2","model":"matrix-upstream","status":"completed","output":[` + message + `],` + tokens + `}}`,
	}}
}

type codexMatrixPeer struct {
	t                           *testing.T
	ws, compressed              bool
	events                      [][]string
	progress                    chan struct{}
	calls, rejections, upgrades atomic.Int32
	upstreamAddr                atomic.Value
}

func (p *codexMatrixPeer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if websocket.IsWebSocketUpgrade(r) != p.ws || (!p.ws && r.Method != http.MethodPost) {
		p.t.Errorf("unexpected upstream transport: %s %s", r.Method, r.URL.Path)
		http.Error(w, "wrong transport", http.StatusBadRequest)
		return
	}
	if !p.ws {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			p.t.Error(err)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		p.reply(r, body, func(event string, flush bool) error {
			_, errWrite := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", gjson.Get(event, "type").Str, event)
			if flush {
				w.(http.Flusher).Flush()
			}
			return errWrite
		})
		return
	}

	if offered := strings.Contains(r.Header.Get("Sec-WebSocket-Extensions"), "permessage-deflate"); offered != p.compressed {
		p.t.Errorf("upstream compression offer = %v, want %v", offered, p.compressed)
	}
	conn, err := (&websocket.Upgrader{EnableCompression: true}).Upgrade(w, r, nil)
	if err != nil {
		p.t.Error(err)
		return
	}
	defer func() { _ = conn.Close() }()
	p.upgrades.Add(1)
	for {
		kind, body, errRead := conn.ReadMessage()
		if errRead != nil {
			return
		}
		if kind != websocket.TextMessage || gjson.GetBytes(body, "type").Str != "response.create" {
			p.t.Errorf("unexpected upstream WS message %d: %.300s", kind, body)
			return
		}
		p.reply(r, body, func(event string, _ bool) error {
			if p.compressed && gjson.Get(event, "type").Str == "response.completed" {
				var pretty bytes.Buffer
				if err := json.Indent(&pretty, []byte(event), "", "  "); err != nil {
					return err
				}
				return conn.WriteMessage(websocket.TextMessage, pretty.Bytes())
			}
			return conn.WriteMessage(websocket.TextMessage, []byte(event))
		})
	}
}

func (p *codexMatrixPeer) reply(r *http.Request, body []byte, send func(string, bool) error) {
	req := gjson.ParseBytes(body)
	if !json.Valid(body) || req.Get("model").Str != "matrix-test" || req.Get("tools.0.name").Str != "lookup" || !req.Get("stream").Bool() {
		p.t.Errorf("bad upstream request: %.400s", body)
	}
	if p.calls.Load() == 0 && (req.Get("input.#").Int() != 1 || req.Get("input.0.content").Str != "start") {
		p.t.Errorf("initial input lost on upstream attempt: %.400s", body)
	}
	var frames []string
	if r.URL.Path == "/busy/responses" {
		p.rejections.Add(1)
		frames = []string{
			`{"type":"response.created","response":{"id":"discarded","status":"in_progress","output":[]}}`,
			`{"type":"response.failed","response":{"id":"discarded","status":"failed","status_code":503,"error":{"type":"service_unavailable_error","code":"server_is_overloaded","message":"busy"}}}`,
		}
	} else {
		if first := p.upstreamAddr.Swap(r.RemoteAddr); first != nil && first != r.RemoteAddr {
			p.t.Error("executor opened a new connection for the second turn")
		}
		turn := int(p.calls.Add(1)) - 1
		if turn >= len(p.events) {
			p.t.Errorf("unexpected replay on attempt %d", turn+1)
			return
		}
		frames = p.events[turn]
		if turn == 1 {
			if p.ws && (req.Get("previous_response_id").Str != "resp_1" || req.Get("input.#").Int() != 1) {
				p.t.Errorf("expected incremental continuation: %.400s", body)
			}
			if !p.ws && req.Get(`input.#(type=="function_call").call_id`).Str != "call_1" {
				p.t.Errorf("missing HTTP tool call history: %.400s", body)
			}
			if out := req.Get(`input.#(type=="function_call_output")`); out.Get("call_id").Str != "call_1" || out.Get("output").Str != "ready" {
				p.t.Errorf("lost tool result: %.400s", body)
			}
		}
	}
	for _, event := range frames {
		// Require delivery after the two small deltas and again after a
		// threshold-sized delta, with no more upstream bytes to trigger a flush.
		wait := matrixFlushPoint(event)
		if err := send(event, wait); err != nil {
			p.t.Error(err)
			return
		}
		if wait {
			select {
			case <-p.progress:
			case <-p.t.Context().Done():
				return
			case <-time.After(3 * time.Second):
				p.t.Errorf("delta stayed buffered until the next upstream write: %.90s", event)
			}
		}
	}
}

func matrixFlushPoint(event string) bool {
	delta := gjson.Get(event, "delta").Str
	return delta == "b" || len(delta) >= 64<<10
}

func TestCodexResponsesStreamMatrix(t *testing.T) {
	for _, transport := range []string{"http", "ws"} {
		for _, trust := range []bool{false, true} {
			for _, profile := range []string{"plain", "rewrite", "retry", "rewrite-retry"} {
				t.Run(fmt.Sprintf("%s/trust=%t/%s", transport, trust, profile), func(t *testing.T) {
					runCodexStreamMatrix(t, transport, trust, profile)
				})
			}
		}
	}
}

func runCodexStreamMatrix(t *testing.T, transport string, trust bool, profile string) {
	rewrite := strings.HasPrefix(profile, "rewrite")
	p := &codexMatrixPeer{
		t: t, ws: transport == "ws", compressed: profile != "plain",
		events: codexMatrixEvents(), progress: make(chan struct{}, 2),
	}
	upstream := httptest.NewServer(p)
	t.Cleanup(upstream.Close)
	cfg := &config.Config{
		SDKConfig: config.SDKConfig{
			ProxyURL:                  "direct",
			CodexWebsocketCompression: p.compressed,
			Streaming: config.StreamingConfig{
				TrustUpstreamSSE: trust, BootstrapRetries: 1,
				EnableStreamFlush: true, StreamFlushIntervalMS: 25, StreamFlushMinBytes: 64 << 10,
			},
			// Rewriting consumes the translated event and data chunks before
			// the HTTP handler can repair missing separators.
			ResponseModelRewrite: config.ResponseModelRewriteConfig{
				Enabled: rewrite,
				Rules:   []config.ResponseModelRewriteRule{{Providers: []string{"codex"}}},
			},
		},
		Codex: config.CodexConfig{StreamBootstrapBuffering: profile != "plain", WebsocketCompression: &p.compressed},
	}
	manager := auth.NewManager(nil, &auth.FillFirstSelector{}, nil)
	manager.SetConfig(cfg)
	manager.RegisterExecutor(executor.NewCodexAutoExecutor(cfg))
	register := func(name, priority string) string {
		a := &auth.Auth{
			ID: t.Name() + "/" + name, Provider: "codex", ProxyURL: "direct", Status: auth.StatusActive,
			Attributes: map[string]string{
				"base_url": upstream.URL + "/" + name, "api_key": "fixture-" + name,
				"websockets": "true", "priority": priority,
			},
		}
		if _, err := manager.Register(auth.WithSkipPersist(t.Context()), a); err != nil {
			t.Fatal(err)
		}
		reg := registry.GetGlobalRegistry()
		reg.RegisterClient(a.ID, "codex", []*registry.ModelInfo{{ID: "matrix-test"}})
		t.Cleanup(func() { reg.UnregisterClient(a.ID) })
		return a.ID
	}
	var retries int32
	if strings.HasSuffix(profile, "retry") {
		register("busy", "10")
		retries = 1
	}
	stats := &socketUsage{id: register("ok", "0"), events: make(chan usage.Record, 3)}
	dispatcher := usage.NewManager(8)
	dispatcher.Register(stats)
	manager.SetUsageManager(dispatcher)
	t.Cleanup(func() {
		if err := dispatcher.StopAndDrain(context.Background()); err != nil {
			t.Error(err)
		}
	})

	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&cfg.SDKConfig, manager))
	router := gin.New()
	var clientAddr atomic.Value
	router.Use(func(c *gin.Context) {
		if first := clientAddr.Swap(c.Request.RemoteAddr); first != nil && first != c.Request.RemoteAddr {
			t.Error("client opened a new connection for the second turn")
		}
		middleware.CompressResponse(c, config.ResponseCompressionConfig{Enabled: p.compressed})
	})
	router.POST("/v1/responses", h.Responses)
	wsDone := make(chan struct{})
	router.GET("/v1/responses", func(c *gin.Context) {
		defer close(wsDone)
		h.ResponsesWebsocket(c)
	})
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)
	p.runClient(server, rewrite)
	if p.ws {
		// The client's close reply can precede the server's final usage commit.
		select {
		case <-wsDone:
		case <-time.After(3 * time.Second):
			t.Fatal("WebSocket handler did not finish")
		}
	}

	if p.calls.Load() != 2 || p.rejections.Load() != retries || (p.ws && p.upgrades.Load() != 1+retries) {
		t.Fatalf("upstream calls=%d rejected=%d WS connections=%d", p.calls.Load(), p.rejections.Load(), p.upgrades.Load())
	}
	// A reporter may settle asynchronously after the transport closes.
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	wantTransport := usage.TransportSSE
	if p.ws {
		wantTransport = usage.TransportWebSocket
	}
	for turn, attempts := range []uint16{1 + uint16(retries), 1} {
		var r usage.Record
		select {
		case r = <-stats.events:
		case <-deadline.C:
			t.Fatalf("missing usage for turn %d", turn+1)
		}
		if r.Failed || !r.Stream || r.Detail.TotalTokens != 5 || r.UpstreamTransport != wantTransport || r.Execution.Attempts != attempts {
			t.Errorf("turn %d usage: failed=%v stream=%v tokens=%d transport=%v attempts=%d, want %d",
				turn+1, r.Failed, r.Stream, r.Detail.TotalTokens, r.UpstreamTransport, r.Execution.Attempts, attempts)
		}
	}
	if err := dispatcher.Barrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(stats.events) != 0 {
		t.Fatalf("got %d duplicate usage records", len(stats.events))
	}
}

func (p *codexMatrixPeer) runClient(server *httptest.Server, rewrite bool) {
	t := p.t
	url := server.URL + "/v1/responses"
	var conn *websocket.Conn
	if p.ws {
		var resp *http.Response
		var err error
		conn, resp, err = (&websocket.Dialer{EnableCompression: true}).DialContext(t.Context(), "ws"+strings.TrimPrefix(url, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		if negotiated := strings.Contains(resp.Header.Get("Sec-WebSocket-Extensions"), "permessage-deflate"); negotiated != p.compressed {
			t.Fatalf("downstream WS compression=%v, want %v", negotiated, p.compressed)
		}
	}
	for turn, events := range p.events {
		const common = `"model":"matrix-test","tools":[{"type":"function","name":"lookup","parameters":{"type":"object"}}],`
		input := `"input":[` + matrixUser + `]}`
		if turn == 1 {
			input = `"input":[` + matrixUser + `,` + matrixToolCall + `,` + matrixToolResult + `]}`
			if p.ws {
				input = `"previous_response_id":"resp_1","input":[` + matrixToolResult + `]}`
			}
		}
		var reader *bufio.Reader
		if p.ws {
			if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create",`+common+input)); err != nil {
				t.Fatal(err)
			}
		} else {
			reader = p.post(server, turn, []byte(`{"stream":true,`+common+input))
		}
		for i, event := range events {
			var got []byte
			if p.ws {
				kind, body, err := conn.ReadMessage()
				if err != nil || kind != websocket.TextMessage {
					t.Fatalf("turn %d frame %d WS type=%d err=%v", turn+1, i+1, kind, err)
				}
				got = body
			} else {
				got = readMatrixSSE(t, reader, gjson.Get(event, "type").Str)
			}
			want := event
			if rewrite {
				want = strings.ReplaceAll(want, `"model":"matrix-upstream"`, `"model":"matrix-test"`)
			}
			var actual, expected any
			if json.Unmarshal(got, &actual) != nil || json.Unmarshal([]byte(want), &expected) != nil || !reflect.DeepEqual(actual, expected) {
				t.Fatalf("turn %d frame %d: got %d bytes %.300s, want %d bytes %.300s", turn+1, i+1, len(got), got, len(want), want)
			}
			if matrixFlushPoint(event) {
				p.progress <- struct{}{}
			}
		}
		if reader != nil {
			if rest, err := io.ReadAll(reader); err != nil || len(bytes.TrimSpace(rest)) != 0 {
				t.Fatalf("after response.completed: %.300q err=%v", rest, err)
			}
		}
	}
	if conn != nil {
		if errClose := conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")); errClose != nil {
			t.Fatal(errClose)
		}
		if _, extra, errRead := conn.ReadMessage(); !websocket.IsCloseError(errRead, websocket.CloseNormalClosure) {
			t.Fatalf("after final WS response.completed: %.300s err=%v", extra, errRead)
		}
	}
}

func (p *codexMatrixPeer) post(server *httptest.Server, turn int, body []byte) *bufio.Reader {
	t := p.t
	encoding := ""
	if p.compressed {
		encoding = []string{"gzip", "zstd"}[turn]
		encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
		if err != nil {
			t.Fatal(err)
		}
		body = encoder.EncodeAll(body, nil)
		if errClose := encoder.Close(); errClose != nil {
			t.Fatal(errClose)
		}
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/v1/responses", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if p.compressed {
		req.Header.Set("Content-Encoding", "zstd")
		req.Header.Set("Accept-Encoding", encoding)
	} else {
		req.Header.Set("Accept-Encoding", "identity")
	}
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") || resp.Header.Get("Content-Encoding") != encoding {
		data, _ := io.ReadAll(resp.Body)
		t.Fatalf("turn %d HTTP %d, type %q, encoding %q: %.300s", turn+1, resp.StatusCode, resp.Header.Get("Content-Type"), resp.Header.Get("Content-Encoding"), data)
	}
	switch encoding {
	case "gzip":
		r, err := gzip.NewReader(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.Close() })
		return bufio.NewReader(r)
	case "zstd":
		r, err := zstd.NewReader(resp.Body, zstd.WithDecoderConcurrency(1))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(r.Close)
		return bufio.NewReader(r)
	}
	return bufio.NewReader(resp.Body)
}

// Read the wire independently of CPA's SSE parsers. A type inside a glued
// event line or an unterminated final data field must not count as a frame.
func readMatrixSSE(t *testing.T, r *bufio.Reader, event string) []byte {
	t.Helper()
	line := func() string {
		t.Helper()
		s, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("reading %s: %v, line %.200q", event, err, s)
		}
		return strings.TrimSuffix(strings.TrimSuffix(s, "\n"), "\r")
	}
	if got := line(); got != "event: "+event {
		t.Fatalf("want event: %s on its own line, got %.300q", event, got)
	}
	data, ok := strings.CutPrefix(line(), "data:")
	if !ok || line() != "" {
		t.Fatalf("missing data line or blank delimiter for %s", event)
	}
	return []byte(data)
}

func TestCodexMalformedWebsocketRetiresConnection(t *testing.T) {
	for _, steer := range []bool{false, true} {
		for i, invalid := range []string{`{"type":"response.completed","response":}`, "{\n\"type\":\"response.output_text.delta\",\n\"delta\":}"} {
			t.Run(fmt.Sprintf("steer=%t/frame=%d", steer, i), func(t *testing.T) {
				f := newSteeringFixture(t, steer, 4)
				f.send(f.upstream, invalid)
				if got := gjson.Get(f.read(f.client, "error"), "status").Int(); got != http.StatusBadGateway {
					t.Fatalf("unexpected status %d", got)
				}
				// A queued response.completed from the broken turn must not
				// share an upstream socket with a future request.
				_ = f.upstream.SetReadDeadline(time.Now().Add(3 * time.Second))
				if _, _, err := f.upstream.ReadMessage(); err == nil || strings.Contains(err.Error(), "timeout") {
					t.Fatalf("malformed stream did not retire its upstream connection: %v", err)
				}
			})
		}
	}
}
