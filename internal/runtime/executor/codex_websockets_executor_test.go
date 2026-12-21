package executor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestBuildCodexWebsocketRequestBodyPreservesPreviousResponseID(t *testing.T) {
	body := []byte(`{"model":"gpt-5-codex","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-1"}]}`)

	wsReqBody := buildCodexWebsocketRequestBody(body)

	if got := gjson.GetBytes(wsReqBody, "type").String(); got != "response.create" {
		t.Fatalf("type = %s, want response.create", got)
	}
	if got := gjson.GetBytes(wsReqBody, "previous_response_id").String(); got != "resp-1" {
		t.Fatalf("previous_response_id = %s, want resp-1", got)
	}
	if gjson.GetBytes(wsReqBody, "input.0.id").String() != "msg-1" {
		t.Fatalf("input item id mismatch")
	}
	if got := gjson.GetBytes(wsReqBody, "type").String(); got == "response.append" {
		t.Fatalf("unexpected websocket request type: %s", got)
	}
}

func TestCodexWebsocketPayloadDefaultsUseOriginalRequest(t *testing.T) {
	const timeline = `"input":[{"role":"user","content":"continue"},{"type":"configuration_update","reasoning":{"effort":"high"}}]`
	models := []config.PayloadModelRule{{Name: "gpt-5.4", Protocol: "codex"}}
	cfg := &config.Config{Payload: config.PayloadConfig{
		Default:    []config.PayloadRule{{Models: models, Params: map[string]any{"reasoning.effort": "medium", "metadata.extra": "default"}}},
		DefaultRaw: []config.PayloadRule{{Models: models, Params: map[string]any{"max_output_tokens": `222`}}},
	}}
	for _, transport := range []string{"stream", "websocket-stream", "websocket-http-fallback"} {
		t.Run(transport, func(t *testing.T) {
			body := testCodexRequestControlsWire(t, sdktranslator.FormatOpenAIResponse, transport, []byte(`{`+timeline+`}`), false, cfg,
				func(_ *cliproxyauth.Auth, req *cliproxyexecutor.Request, opts *cliproxyexecutor.Options) {
					req.Model = "gpt-5.4"
					opts.OriginalRequest = []byte(`{"max_tokens":123,"reasoning":{"effort":"low"},` + timeline + `}`)
				})
			got := gjson.ParseBytes(body)
			if got.Get("max_output_tokens").Exists() {
				t.Fatal("translated original limit must block the default without restoring the limit")
			}
			if got.Get("reasoning.effort").Str != "high" || got.Get("input.#").Int() != 1 || got.Get("metadata.extra").Str != "default" {
				t.Fatalf("expected folded high and independent default, got effort=%q items=%d extra=%q",
					got.Get("reasoning.effort").Str, got.Get("input.#").Int(), got.Get("metadata.extra").Str)
			}
		})
	}
}

func TestCodexWebsocketPayloadDefaultsRespectRenewal(t *testing.T) {
	const (
		history  = `{"type":"configuration_update","reasoning":{"effort":"disabled"}}`
		tool     = `{"type":"function_call_output","call_id":"call_1","output":"ok"}`
		renewal  = `{"type":"configuration_update","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}`
		later    = `,{"type":"configuration_update","reasoning":{"effort":"high"}}`
		retained = tool + "," + renewal
		timeline = history + "," + retained
	)
	cfg := &config.Config{Payload: config.PayloadConfig{DefaultRaw: []config.PayloadRule{{
		Models: []config.PayloadModelRule{{Name: "*", FromProtocol: "openai-response"}},
		Params: map[string]any{"reasoning.effort": `"medium"`, "metadata.extra": `"kept"`},
	}}}}
	for _, transport := range []string{"http", "stream", "websocket", "websocket-stream", "websocket-http-fallback", "compact"} {
		for _, tc := range []struct{ name, model, tail, root, wantInput string }{
			{"fold", "gpt-5.4", "", "", retained},
			{"later", "gpt-5.4", later, "high", retained},
			{"native", "gpt-6.3-astra", "", "", timeline},
			{"suffix", "gpt-5.4(low)", "", "low", retained},
		} {
			t.Run(transport+"/"+tc.name, func(t *testing.T) {
				input := []byte(`{"tools":[{"type":"clock"}],"input":[` + timeline + tc.tail + `]}`)
				wire := testCodexRequestControlsWire(t, sdktranslator.FormatOpenAIResponse, transport, input, false, cfg,
					func(_ *cliproxyauth.Auth, req *cliproxyexecutor.Request, _ *cliproxyexecutor.Options) {
						req.Model = tc.model
					})
				got := gjson.ParseBytes(wire)
				effort := got.Get("reasoning.effort")
				if effort.Exists() != (tc.root != "") || effort.Str != tc.root || got.Get("input").Raw != "["+tc.wantInput+"]" ||
					got.Get("tools.0.type").Str != "clock" || got.Get("metadata.extra").Str != "kept" {
					t.Fatalf("unexpected renewal: effort=%q update=%q items=%d", effort.Str, got.Get("input.0.reasoning.effort").Str, got.Get("input.#").Int())
				}
			})
		}
	}
}

func TestCodexWebsocketTurnStatePolicyStrip(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	headersCh := make(chan http.Header, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		headersCh <- r.Header.Clone()
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		if _, _, err = conn.ReadMessage(); err != nil {
			t.Errorf("read websocket request: %v", err)
			return
		}
		completed := []byte(`{"type":"response.completed","response":{"id":"resp_1","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}`)
		if err = conn.WriteMessage(websocket.TextMessage, completed); err != nil {
			t.Errorf("write websocket response: %v", err)
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{
		Codex:     config.CodexConfig{TurnStatePolicy: config.CodexTurnStatePolicyStrip},
		SDKConfig: sdkconfig.SDKConfig{ProxyURL: "direct"},
	})
	auth := &cliproxyauth.Auth{
		ID: "oauth-ws-auth", Provider: "codex",
		Metadata:   map[string]any{"access_token": "oauth-token"},
		Attributes: map[string]string{"base_url": server.URL},
	}
	req := cliproxyexecutor.Request{Model: "gpt-5.4", Payload: []byte(`{"model":"gpt-5.4","input":"hello"}`)}
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("codex"),
		Headers:      http.Header{codexTurnStateHeader: []string{"client-state"}},
	}
	if _, err := exec.Execute(t.Context(), auth, req, opts); err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	select {
	case headers := <-headersCh:
		if got := headers.Get(codexTurnStateHeader); got != "" {
			t.Fatalf("websocket turn state = %q, want stripped", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for websocket handshake headers")
	}
}

func TestCodexWebsocketSessionIdentityStaysStableAcrossTurns(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	headersCh := make(chan http.Header, 1)
	payloadCh := make(chan []byte, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		headersCh <- r.Header.Clone()
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		for index := 0; index < 2; index++ {
			_, payload, errRead := conn.ReadMessage()
			if errRead != nil {
				t.Errorf("read websocket request %d: %v", index, errRead)
				return
			}
			payloadCh <- bytes.Clone(payload)
			completed := []byte(fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_%d","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}`, index+1))
			if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
				t.Errorf("write websocket response %d: %v", index, errWrite)
				return
			}
		}
	}))
	defer server.Close()

	executionSessionID := uuid.NewString()
	exec := NewCodexWebsocketsExecutor(&config.Config{
		Codex:     config.CodexConfig{SpoofSessionIdentity: true},
		SDKConfig: sdkconfig.SDKConfig{ProxyURL: "direct"},
	})
	defer exec.CloseExecutionSession(executionSessionID)
	auth := &cliproxyauth.Auth{
		ID: "oauth-ws-auth", Provider: "codex",
		Metadata:   map[string]any{"access_token": "oauth-token"},
		Attributes: map[string]string{"base_url": server.URL},
	}
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("codex"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: executionSessionID,
		},
	}
	for index := 0; index < 2; index++ {
		req := cliproxyexecutor.Request{Model: "gpt-5.4", Payload: []byte(fmt.Sprintf(`{"model":"gpt-5.4","input":"hello","prompt_cache_key":"cache-%d"}`, index+1))}
		if _, err := exec.Execute(t.Context(), auth, req, opts); err != nil {
			t.Fatalf("Execute() turn %d error = %v", index+1, err)
		}
	}

	var headers http.Header
	select {
	case headers = <-headersCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for websocket handshake headers")
	}
	payloads := make([][]byte, 0, 2)
	for len(payloads) < 2 {
		select {
		case payload := <-payloadCh:
			payloads = append(payloads, payload)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for websocket request payloads")
		}
	}

	if got := headers.Get("Session-Id"); got != executionSessionID {
		t.Fatalf("Session-Id = %q, want %q", got, executionSessionID)
	}
	if got := headers.Get("Thread-Id"); got != executionSessionID {
		t.Fatalf("Thread-Id = %q, want %q", got, executionSessionID)
	}
	if got := headers.Get("X-Codex-Window-Id"); got != executionSessionID+":0" {
		t.Fatalf("X-Codex-Window-Id = %q, want %q", got, executionSessionID+":0")
	}
	if got := headerValueCaseInsensitive(headers, "session_id"); got != executionSessionID {
		t.Fatalf("websocket session_id = %q, want %q", got, executionSessionID)
	}
	if got := headers.Get("X-OpenAI-Internal-Codex-Responses-Lite"); got != "" {
		t.Fatalf("Responses Lite header = %q, want absent", got)
	}

	turnIDs := make([]string, 0, 2)
	for index, payload := range payloads {
		if got := gjson.GetBytes(payload, "type").String(); got != "response.create" {
			t.Fatalf("payload %d type = %q, want response.create", index+1, got)
		}
		if got := gjson.GetBytes(payload, "client_metadata.session_id").String(); got != executionSessionID {
			t.Fatalf("payload %d session_id = %q, want %q", index+1, got, executionSessionID)
		}
		if got := gjson.GetBytes(payload, "client_metadata.thread_id").String(); got != executionSessionID {
			t.Fatalf("payload %d thread_id = %q, want %q", index+1, got, executionSessionID)
		}
		turnMetadata := gjson.GetBytes(payload, "client_metadata.x-codex-turn-metadata").String()
		turnID := gjson.Get(turnMetadata, "turn_id").String()
		if turnID == "" {
			t.Fatalf("payload %d turn_id is empty", index+1)
		}
		turnIDs = append(turnIDs, turnID)
	}
	if turnIDs[0] == turnIDs[1] {
		t.Fatalf("two websocket turns reused turn ID %q", turnIDs[0])
	}
	if got := headers.Get("X-Codex-Turn-Metadata"); got != gjson.GetBytes(payloads[0], "client_metadata.x-codex-turn-metadata").String() {
		t.Fatalf("handshake/body turn metadata differ: header=%q body=%q", got, gjson.GetBytes(payloads[0], "client_metadata.x-codex-turn-metadata").String())
	}
}

func TestCodexWebsocketDirectFallbackReusesPreparedSessionIdentity(t *testing.T) {
	var websocketTurnID string
	var httpTurnID string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), "websocket") {
			websocketTurnID = gjson.Get(r.Header.Get("X-Codex-Turn-Metadata"), "turn_id").String()
			w.WriteHeader(http.StatusUpgradeRequired)
			_, _ = w.Write([]byte(`{"error":{"message":"use HTTP"}}`))
			return
		}
		body, _ := io.ReadAll(r.Body)
		httpTurnMetadata := gjson.GetBytes(body, "client_metadata.x-codex-turn-metadata").String()
		httpTurnID = gjson.Get(httpTurnMetadata, "turn_id").String()
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"object\":\"response\",\"status\":\"completed\",\"output\":[]}}\n\n"))
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{
		Codex:     config.CodexConfig{SpoofSessionIdentity: true},
		SDKConfig: sdkconfig.SDKConfig{ProxyURL: "direct"},
	})
	auth := &cliproxyauth.Auth{
		ID: "oauth-ws-auth", Provider: "codex",
		Metadata:   map[string]any{"access_token": "oauth-token"},
		Attributes: map[string]string{"base_url": server.URL},
	}
	req := cliproxyexecutor.Request{Model: "gpt-5.4", Payload: []byte(`{"model":"gpt-5.4","input":"hello"}`)}
	if _, err := exec.Execute(t.Context(), auth, req, cliproxyexecutor.Options{SourceFormat: sdktranslator.FromString("codex")}); err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if websocketTurnID == "" || httpTurnID == "" {
		t.Fatalf("turn IDs are empty: websocket=%q HTTP=%q", websocketTurnID, httpTurnID)
	}
	if websocketTurnID != httpTurnID {
		t.Fatalf("fallback changed turn ID: websocket=%q HTTP=%q", websocketTurnID, httpTurnID)
	}
}

func TestCodexWebsocketRetryReplacesClosedReadChannel(t *testing.T) {
	sess := &codexWebsocketSession{}
	old := make(chan codexWebsocketRead, 1)
	sess.setActive(old)
	close(old)

	next := sess.replaceActiveForConn(old, nil, nil)
	if next == nil || next == old {
		t.Fatal("retry reused the previous websocket read channel")
	}
	next <- codexWebsocketRead{msgType: websocket.TextMessage, payload: []byte("ok")}
	active, _ := sess.activeForConn(nil)
	if active != next {
		t.Fatal("retry read channel was not installed as active")
	}
	sess.clearActive(next)
}

func TestCodexWebsocketsExecutePreservesPreviousResponseIDUpstream(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	capturedPayload := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/responses" {
			t.Fatalf("request path = %s, want /responses", r.URL.Path)
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatalf("upgrade websocket: %v", err)
		}
		defer func() { _ = conn.Close() }()

		if _, _, errInitial := conn.ReadMessage(); errInitial != nil {
			t.Error(errInitial)
			return
		}
		if errInitial := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"resp-1","output":[]}}`)); errInitial != nil {
			t.Error(errInitial)
			return
		}
		msgType, payload, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("read upstream websocket message: %v", err)
		}
		if msgType != websocket.TextMessage {
			t.Fatalf("message type = %d, want text", msgType)
		}
		capturedPayload <- bytes.Clone(payload)

		completed := []byte(`{"type":"response.completed","response":{"id":"resp-2","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
			t.Fatalf("write completed websocket message: %v", errWrite)
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{})
	exec.store = &codexWebsocketSessionStore{sessions: make(map[string]*codexWebsocketSession)}
	t.Cleanup(func() { exec.CloseExecutionSession("previous-response-test") })
	auth := &cliproxyauth.Auth{Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","previous_response_id":"resp-1","input":[{"type":"reasoning","encrypted_content":"gAAAA-invalid"},{"type":"message","id":"msg-1"}],"tools":[],"tool_choice":"auto","parallel_tool_calls":true}`),
	}
	opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FromString("codex"), Metadata: map[string]any{cliproxyexecutor.ExecutionSessionMetadataKey: "previous-response-test"}}
	initial := cliproxyexecutor.Request{Model: req.Model, Payload: []byte(`{"model":"gpt-5-codex","input":[{"role":"user","content":"initial"}]}`)}
	if _, err := exec.Execute(context.Background(), auth, initial, opts); err != nil {
		t.Fatal(err)
	}

	if _, err := exec.Execute(context.Background(), auth, req, opts); err != nil {
		t.Fatalf("Execute() error = %v", err)
	}

	select {
	case payload := <-capturedPayload:
		if got := gjson.GetBytes(payload, "type").String(); got != "response.create" {
			t.Fatalf("upstream type = %s, want response.create; payload=%s", got, payload)
		}
		if got := gjson.GetBytes(payload, "previous_response_id").String(); got != "resp-1" {
			t.Fatalf("upstream previous_response_id = %s, want resp-1; payload=%s", got, payload)
		}
		if gjson.GetBytes(payload, "input.0.encrypted_content").Exists() {
			t.Fatalf("invalid encrypted_content reached upstream; payload=%s", payload)
		}
		if gjson.GetBytes(payload, "tool_choice").Exists() || gjson.GetBytes(payload, "parallel_tool_calls").Exists() {
			t.Fatalf("tool controls remained with empty tools; payload=%s", payload)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for upstream websocket payload")
	}
}

func TestCodexWebsocketsExecuteStreamReleasesRequestBodyAfterFirstEvent(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()

		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			t.Errorf("read upstream websocket message: %v", errRead)
			return
		}
		created := []byte(`{"type":"response.created","response":{"id":"resp-1"}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, created); errWrite != nil {
			t.Errorf("write created websocket message: %v", errWrite)
			return
		}
		completed := []byte(`{"type":"response.completed","response":{"id":"resp-1","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
			t.Errorf("write completed websocket message: %v", errWrite)
		}
	}))
	defer server.Close()

	ctrl := cliproxyexecutor.NewRequestBodyReleaseController(1024, []byte("<released>"))
	exec := NewCodexWebsocketsExecutor(&config.Config{})
	auth := &cliproxyauth.Auth{ID: "auth-1", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","input":[{"role":"user","content":"hi"}],"stream":true}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("codex"),
		Stream:       true,
		Metadata: map[string]any{
			cliproxyexecutor.BodyReleaseControllerMetadataKey: ctrl,
		},
	}

	result, err := exec.ExecuteStream(context.Background(), auth, req, opts)
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v", err)
	}
	deadline := time.After(5 * time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !ctrl.Released() {
		select {
		case chunk, ok := <-result.Chunks:
			if !ok {
				t.Fatal("stream closed before request body release")
			}
			if chunk.Err != nil {
				t.Fatalf("unexpected stream error: %v", chunk.Err)
			}
		case <-ticker.C:
		case <-deadline:
			t.Fatal("timed out waiting for request body release")
		}
	}
	if ctrl.Replayable() {
		t.Fatal("request body controller Replayable() = true after websocket stream release")
	}
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatalf("unexpected stream error after release: %v", chunk.Err)
		}
	}
}

func TestCodexWebsocketsExecuteReleasesRequestBodyAfterFirstEvent(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	eventSent := make(chan struct{})
	continueResponse := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()

		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			t.Errorf("read upstream websocket message: %v", errRead)
			return
		}
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.created","response":{"id":"resp-release"}}`)); errWrite != nil {
			t.Errorf("write created websocket message: %v", errWrite)
			return
		}
		close(eventSent)
		select {
		case <-continueResponse:
		case <-r.Context().Done():
			return
		}
		completed := []byte(`{"type":"response.completed","response":{"id":"resp-release","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
			t.Errorf("write completed websocket message: %v", errWrite)
		}
	}))
	defer server.Close()
	defer func() {
		select {
		case continueResponse <- struct{}{}:
		default:
		}
	}()

	ctrl := cliproxyexecutor.NewRequestBodyReleaseController(1024, []byte("<released>"))
	exec := NewCodexWebsocketsExecutor(&config.Config{})
	auth := &cliproxyauth.Auth{ID: "auth-1", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","input":"hi"}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FormatCodex,
		Metadata: map[string]any{
			cliproxyexecutor.BodyReleaseControllerMetadataKey: ctrl,
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resultCh := make(chan codexBodyReleaseExecuteResult, 1)
	go func() {
		response, errExecute := exec.Execute(ctx, auth, req, opts)
		resultCh <- codexBodyReleaseExecuteResult{response: response, err: errExecute}
	}()

	select {
	case <-eventSent:
	case <-ctx.Done():
		t.Fatalf("upstream event was not sent: %v", ctx.Err())
	}
	waitForCodexRequestBodyRelease(t, ctrl)
	if ctrl.Replayable() {
		t.Fatal("request remained replayable after first upstream websocket event")
	}
	select {
	case result := <-resultCh:
		t.Fatalf("Execute() completed before the upstream websocket response finished: %v", result.err)
	default:
	}

	continueResponse <- struct{}{}
	select {
	case result := <-resultCh:
		if result.err != nil {
			t.Fatalf("Execute() error = %v", result.err)
		}
		if !bytes.Contains(result.response.Payload, []byte("resp-release")) {
			t.Fatalf("Execute() response = %s, want completed websocket response", result.response.Payload)
		}
	case <-ctx.Done():
		t.Fatalf("Execute() did not finish after websocket completion: %v", ctx.Err())
	}
}

func TestCodexWebsocketsExecuteDoesNotReleaseRequestBodyForErrorEvent(t *testing.T) {
	tests := []struct {
		name    string
		payload string
	}{
		{name: "error", payload: `{"type":"error","status":429,"error":{"code":"server_error","message":"retry"}}`},
		{name: "terminal failure", payload: `{"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":"retry"}}}`},
		{name: "malformed event", payload: `not-json`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					t.Errorf("upgrade websocket: %v", err)
					return
				}
				defer func() { _ = conn.Close() }()
				if _, _, errRead := conn.ReadMessage(); errRead != nil {
					t.Errorf("read upstream websocket message: %v", errRead)
					return
				}
				if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(tt.payload)); errWrite != nil {
					t.Errorf("write websocket error: %v", errWrite)
				}
			}))
			defer server.Close()

			ctrl := cliproxyexecutor.NewRequestBodyReleaseController(1024, []byte("<released>"))
			exec := NewCodexWebsocketsExecutor(&config.Config{})
			auth := &cliproxyauth.Auth{ID: "auth-error", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
			_, err := exec.Execute(context.Background(), auth, cliproxyexecutor.Request{
				Model:   "gpt-5-codex",
				Payload: []byte(`{"model":"gpt-5-codex","input":"hi"}`),
			}, cliproxyexecutor.Options{
				SourceFormat: sdktranslator.FormatCodex,
				Metadata: map[string]any{
					cliproxyexecutor.BodyReleaseControllerMetadataKey: ctrl,
				},
			})
			if err == nil {
				t.Fatal("Execute() error = nil, want websocket error")
			}
			if ctrl.Released() || !ctrl.Replayable() {
				t.Fatal("websocket error event released the replayable request body")
			}
		})
	}
}

func TestCodexWebsocketsExecuteStreamMarksCompletionTerminal(t *testing.T) {
	for _, completionType := range []string{"response.completed", "response.done"} {
		t.Run(completionType, func(t *testing.T) {
			upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, errUpgrade := upgrader.Upgrade(w, r, nil)
				if errUpgrade != nil {
					t.Errorf("upgrade websocket: %v", errUpgrade)
					return
				}
				defer func() { _ = conn.Close() }()
				if _, _, errRead := conn.ReadMessage(); errRead != nil {
					t.Errorf("read websocket request: %v", errRead)
					return
				}
				completion := []byte(`{"type":"` + completionType + `","response":{"id":"resp_ws","output":[],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}`)
				if errWrite := conn.WriteMessage(websocket.TextMessage, completion); errWrite != nil {
					t.Errorf("write completion: %v", errWrite)
					return
				}
				_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.created","response":{"id":"late"}}`))
			}))
			defer server.Close()

			exec := NewCodexWebsocketsExecutor(&config.Config{})
			auth := &cliproxyauth.Auth{ID: "auth-terminal", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			result, err := exec.ExecuteStream(ctx, auth, cliproxyexecutor.Request{
				Model:   "gpt-5-codex",
				Payload: []byte(`{"model":"gpt-5-codex","input":"hi","stream":true}`),
			}, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatCodex, Stream: true, Metadata: map[string]any{
				cliproxyexecutor.StreamTerminalMarkerMetadataKey: true,
			}})
			if err != nil {
				t.Fatalf("ExecuteStream() error = %v", err)
			}

			terminalCount := 0
			completionCount := 0
			for chunk := range result.Chunks {
				if chunk.Err != nil {
					t.Fatalf("stream chunk error: %v", chunk.Err)
				}
				if bytes.Contains(chunk.Payload, []byte(`"id":"late"`)) {
					t.Fatalf("received event after completion: %s", chunk.Payload)
				}
				if cliproxyexecutor.IsSuccessfulStreamTerminalChunk(chunk) {
					terminalCount++
					continue
				}
				data := bytes.TrimSpace(bytes.TrimPrefix(bytes.TrimSpace(chunk.Payload), dataTag))
				if got := gjson.GetBytes(data, "type").String(); got == "response.completed" {
					completionCount++
				}
			}
			if terminalCount != 1 || completionCount != 1 {
				t.Fatalf("terminal markers = %d, completion payloads = %d; want 1 each", terminalCount, completionCount)
			}
		})
	}
}

func TestCodexWebsocketsExecuteStreamEmptyTranslationEmitsTerminal(t *testing.T) {
	emptyFormat := sdktranslator.FromString("codex-empty-terminal-websocket-test")
	sdktranslator.Register(emptyFormat, sdktranslator.FormatCodex, nil, sdktranslator.ResponseTransform{
		Stream: func(context.Context, string, []byte, []byte, []byte, *any) [][]byte { return nil },
	})
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, errUpgrade := upgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			t.Errorf("upgrade websocket: %v", errUpgrade)
			return
		}
		defer func() { _ = conn.Close() }()
		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			t.Errorf("read websocket request: %v", errRead)
			return
		}
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"resp_ws","output":[]}}`))
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{})
	auth := &cliproxyauth.Auth{ID: "auth-empty-terminal", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	result, err := exec.ExecuteStream(context.Background(), auth, cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","input":"hi","stream":true}`),
	}, cliproxyexecutor.Options{SourceFormat: emptyFormat, Stream: true, Metadata: map[string]any{
		cliproxyexecutor.StreamTerminalMarkerMetadataKey: true,
	}})
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v", err)
	}

	chunks := make([]cliproxyexecutor.StreamChunk, 0, 1)
	for chunk := range result.Chunks {
		chunks = append(chunks, chunk)
	}
	if len(chunks) != 1 || !cliproxyexecutor.IsSuccessfulStreamTerminalChunk(chunks[0]) {
		t.Fatalf("chunks = %#v, want one successful terminal marker", chunks)
	}
}

func TestCodexWebsocketsCancellationUnblocksTerminalMarker(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, errUpgrade := upgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			return
		}
		defer conn.Close()
		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			return
		}
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"resp_ws","output":[]}}`))
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{})
	ctx, cancel := context.WithCancel(t.Context())
	result, errExecute := exec.ExecuteStream(ctx, &cliproxyauth.Auth{ID: "auth-cancel-terminal", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}, cliproxyexecutor.Request{
		Model: "gpt-5-codex", Payload: []byte(`{"model":"gpt-5-codex","input":"hi","stream":true}`),
	}, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatCodex, Stream: true, Metadata: map[string]any{
		cliproxyexecutor.StreamTerminalMarkerMetadataKey: true,
	}})
	if errExecute != nil {
		t.Fatalf("ExecuteStream() error = %v", errExecute)
	}
	select {
	case chunk := <-result.Chunks:
		if chunk.Err != nil || cliproxyexecutor.IsSuccessfulStreamTerminalChunk(chunk) {
			t.Fatalf("completion chunk = %#v", chunk)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for completion chunk")
	}
	cancel()
	closed := false
	for !closed {
		select {
		case _, ok := <-result.Chunks:
			closed = !ok
		case <-time.After(5 * time.Second):
			t.Fatal("stream remained blocked on terminal marker")
		}
	}
}

func TestCodexWebsocketsUpstreamDisconnectChanSignalsOnInvalidate(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		for {
			if _, _, errRead := conn.ReadMessage(); errRead != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	exec := NewCodexWebsocketsExecutor(&config.Config{})
	sessionID := "sess-1"
	exec.store = &codexWebsocketSessionStore{}
	t.Cleanup(func() { exec.CloseExecutionSession(sessionID) })
	disconnectCh := exec.UpstreamDisconnectChan(sessionID)
	if disconnectCh == nil {
		t.Fatal("expected disconnect channel")
	}

	sess := exec.getOrCreateSession(sessionID)
	if sess == nil {
		t.Fatal("expected session")
	}
	sess.connMu.Lock()
	sess.conn = conn
	sess.authID = "auth-1"
	sess.authInstanceID = "instance-1"
	sess.proxyBindingID = "binding-1"
	sess.proxyIdentity = "proxy-hash-1"
	sess.wsURL = "ws://example.test/responses"
	sess.readerConn = conn
	sess.connMu.Unlock()

	upstreamErr := errors.New("upstream gone")
	exec.invalidateUpstreamConn(sess, conn, "test_invalidate", upstreamErr)
	sess.connMu.Lock()
	authID, authInstanceID, proxyBindingID, proxyIdentity, upstreamURL := sess.authID, sess.authInstanceID, sess.proxyBindingID, sess.proxyIdentity, sess.wsURL
	sess.connMu.Unlock()
	if authID != "" || authInstanceID != "" || proxyBindingID != "" || proxyIdentity != "" || upstreamURL != "" {
		t.Fatalf("invalidated identity = (%q, %q, %q, %q, %q), want empty", authID, authInstanceID, proxyBindingID, proxyIdentity, upstreamURL)
	}

	select {
	case errRead, ok := <-disconnectCh:
		if !ok {
			t.Fatal("expected disconnect channel to deliver error before closing")
		}
		if errRead == nil || errRead.Error() != upstreamErr.Error() {
			t.Fatalf("disconnect error = %v, want %v", errRead, upstreamErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for disconnect signal")
	}
}

func TestCodexWebsocketDialDoesNotInstallRetiredAuthConnection(t *testing.T) {
	upgradeStarted := make(chan struct{})
	releaseUpgrade := make(chan struct{})
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(upgradeStarted)
		<-releaseUpgrade
		conn, errUpgrade := upgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			return
		}
		_ = conn.Close()
	}))
	defer server.Close()

	manager := cliproxyauth.NewManager(nil, nil, nil)
	selected, errRegister := manager.Register(t.Context(), &cliproxyauth.Auth{ID: "codex-dial-retire", Provider: "codex", Metadata: map[string]any{"type": "codex"}})
	if errRegister != nil {
		t.Fatalf("Register() error = %v", errRegister)
	}
	exec := NewCodexWebsocketsExecutor(&config.Config{})
	sess := &codexWebsocketSession{sessionID: "codex-dial-retire-session", upstreamDisconnectCh: make(chan error, 1)}
	type dialResult struct {
		conn *websocket.Conn
		err  error
	}
	done := make(chan dialResult, 1)
	go func() {
		conn, _, errDial := exec.ensureUpstreamConn(t.Context(), selected, sess, selected.ID, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
		done <- dialResult{conn: conn, err: errDial}
	}()
	select {
	case <-upgradeStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("websocket dial did not reach server")
	}
	if _, errUpdate := manager.Update(t.Context(), &cliproxyauth.Auth{ID: selected.ID, Provider: "xai", Metadata: map[string]any{"type": "xai"}}); errUpdate != nil {
		t.Fatalf("replace auth: %v", errUpdate)
	}
	close(releaseUpgrade)
	select {
	case result := <-done:
		if result.conn != nil || !errors.Is(result.err, errCodexWebsocketSessionTerminated) {
			t.Fatalf("dial result = (%v, %v), want terminated without connection", result.conn, result.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("retired websocket dial did not return")
	}
	sess.connMu.Lock()
	installed := sess.conn
	sess.connMu.Unlock()
	if installed != nil {
		t.Fatal("retired websocket connection was installed on session")
	}
}

func TestReadSessionlessCodexWebsocketStopsOnContextCancellation(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	connected := make(chan struct{})
	releaseServer := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, errUpgrade := upgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		close(connected)
		<-releaseServer
	}))
	defer server.Close()
	defer close(releaseServer)

	conn, _, errDial := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if errDial != nil {
		t.Fatalf("dial websocket: %v", errDial)
	}
	select {
	case <-connected:
	case <-time.After(5 * time.Second):
		t.Fatal("websocket server did not accept connection")
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	done := make(chan error, 1)
	go func() {
		_, _, errRead := readCodexWebsocketMessage(ctx, nil, conn, nil)
		done <- errRead
	}()
	wantErr := errors.New("auth retired")
	cancel(wantErr)
	select {
	case errRead := <-done:
		if !errors.Is(errRead, wantErr) {
			t.Fatalf("read error = %v, want cancellation cause", errRead)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("sessionless websocket read did not stop after cancellation")
	}
}

func TestApplyCodexWebsocketHeadersDefaultsToCurrentResponsesBeta(t *testing.T) {
	headers := applyCodexWebsocketHeaders(context.Background(), http.Header{}, nil, "", nil)

	if got := headers.Get("OpenAI-Beta"); got != codexResponsesWebsocketBetaHeaderValue {
		t.Fatalf("OpenAI-Beta = %s, want %s", got, codexResponsesWebsocketBetaHeaderValue)
	}
	if got := headers.Get("User-Agent"); got != codexUserAgent {
		t.Fatalf("User-Agent = %s, want %s", got, codexUserAgent)
	}
	if got := headers.Get("Originator"); got != codexOriginator {
		t.Fatalf("Originator = %s, want %s", got, codexOriginator)
	}
	if got := headers.Get("Version"); got != codexauth.DefaultClientVersion {
		t.Fatalf("Version = %q, want %q", got, codexauth.DefaultClientVersion)
	}
	if got := headers.Get("x-codex-beta-features"); got != "" {
		t.Fatalf("x-codex-beta-features = %q, want empty", got)
	}
	if got := headers.Get("X-Codex-Turn-Metadata"); got != "" {
		t.Fatalf("X-Codex-Turn-Metadata = %q, want empty", got)
	}
	if got := headers.Get("X-Client-Request-Id"); got != "" {
		t.Fatalf("X-Client-Request-Id = %q, want empty", got)
	}
	if got := headerValueCaseInsensitive(headers, "session_id"); !isCodexUUIDVersion(got, uuid.Version(7)) {
		t.Fatalf("session_id = %q, want UUIDv7 for default Mac OS user agent", got)
	}
	if _, ok := headers["session_id"]; !ok {
		t.Fatalf("expected lowercase session_id header key, got %#v", headers)
	}
}

func TestApplyCodexWebsocketHeadersIgnoresClientUserAgentWhenEnforced(t *testing.T) {
	auth := &cliproxyauth.Auth{Provider: "codex"}
	ctx := contextWithGinHeaders(map[string]string{
		"User-Agent": "codex-tui/0.150.0 (Linux; arm64)",
	})

	headers := applyCodexWebsocketHeaders(ctx, http.Header{}, auth, "", &config.Config{})

	if got := headers.Get("User-Agent"); got != codexUserAgent {
		t.Fatalf("User-Agent = %q, want canonical %q", got, codexUserAgent)
	}
	if got := headers.Get("Originator"); got != codexOriginator {
		t.Fatalf("Originator = %q, want %q", got, codexOriginator)
	}
	if got := headers.Get("Version"); got != codexauth.DefaultClientVersion {
		t.Fatalf("Version = %q, want %q", got, codexauth.DefaultClientVersion)
	}
}

func TestApplyCodexWebsocketHeadersPassesThroughClientIdentityHeaders(t *testing.T) {
	disabled := false
	cfg := &config.Config{Codex: config.CodexConfig{EnforceSoftwareIdentity: &disabled}}
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Metadata: map[string]any{"email": "user@example.com"},
	}
	ctx := contextWithGinHeaders(map[string]string{
		"Originator":            "Codex Desktop",
		"User-Agent":            "codex_cli_rs/0.1.0",
		"Version":               "0.115.0-alpha.27",
		"X-Codex-Turn-Metadata": `{"turn_id":"turn-1"}`,
		"X-Client-Request-Id":   "019d2233-e240-7162-992d-38df0a2a0e0d",
		"session_id":            "sess-client",
	})

	headers := applyCodexWebsocketHeaders(ctx, http.Header{}, auth, "", cfg)

	if got := headers.Get("Originator"); got != "Codex Desktop" {
		t.Fatalf("Originator = %s, want %s", got, "Codex Desktop")
	}
	if got := headers.Get("User-Agent"); got != "codex_cli_rs/0.1.0" {
		t.Fatalf("User-Agent = %s, want %s", got, "codex_cli_rs/0.1.0")
	}
	if got := headers.Get("Version"); got != "0.115.0-alpha.27" {
		t.Fatalf("Version = %s, want %s", got, "0.115.0-alpha.27")
	}
	if got := headers.Get("X-Codex-Turn-Metadata"); got != `{"turn_id":"turn-1"}` {
		t.Fatalf("X-Codex-Turn-Metadata = %s, want %s", got, `{"turn_id":"turn-1"}`)
	}
	if got := headers.Get("X-Client-Request-Id"); got != "019d2233-e240-7162-992d-38df0a2a0e0d" {
		t.Fatalf("X-Client-Request-Id = %s, want %s", got, "019d2233-e240-7162-992d-38df0a2a0e0d")
	}
	if got := headerValueCaseInsensitive(headers, "session_id"); got != "sess-client" {
		t.Fatalf("session_id = %s, want sess-client", got)
	}
	if _, ok := headers["session_id"]; !ok {
		t.Fatalf("expected lowercase session_id header key, got %#v", headers)
	}
}

func TestApplyCodexWebsocketHeadersUsesConfigDefaultsForOAuth(t *testing.T) {
	cfg := &config.Config{
		CodexHeaderDefaults: config.CodexHeaderDefaults{
			UserAgent:    "my-codex-client/1.0.0",
			BetaFeatures: "feature-a,feature-b",
		},
	}
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Metadata: map[string]any{"email": "user@example.com"},
	}

	headers := applyCodexWebsocketHeaders(context.Background(), http.Header{}, auth, "", cfg)

	if got := headers.Get("User-Agent"); got != "my-codex-client/1.0.0" {
		t.Fatalf("User-Agent = %s, want %s", got, "my-codex-client/1.0.0")
	}
	if got := headers.Get("Originator"); got != "my-codex-client" {
		t.Fatalf("Originator = %s, want my-codex-client", got)
	}
	if got := headers.Get("Version"); got != "1.0.0" {
		t.Fatalf("Version = %s, want 1.0.0", got)
	}
	if got := headers.Get("x-codex-beta-features"); got != "feature-a,feature-b" {
		t.Fatalf("x-codex-beta-features = %s, want %s", got, "feature-a,feature-b")
	}
	if got := headers.Get("OpenAI-Beta"); got != codexResponsesWebsocketBetaHeaderValue {
		t.Fatalf("OpenAI-Beta = %s, want %s", got, codexResponsesWebsocketBetaHeaderValue)
	}
}

func TestApplyCodexWebsocketHeadersPrefersExistingHeadersOverClientAndConfig(t *testing.T) {
	disabled := false
	cfg := &config.Config{
		Codex: config.CodexConfig{EnforceSoftwareIdentity: &disabled},
		CodexHeaderDefaults: config.CodexHeaderDefaults{
			UserAgent:    "config-ua",
			Originator:   "config-originator",
			BetaFeatures: "config-beta",
		},
	}
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Metadata: map[string]any{"email": "user@example.com"},
	}
	ctx := contextWithGinHeaders(map[string]string{
		"User-Agent":            "client-ua",
		"X-Codex-Beta-Features": "client-beta",
	})
	headers := http.Header{}
	headers.Set("User-Agent", "existing-ua")
	headers.Set("X-Codex-Beta-Features", "existing-beta")

	got := applyCodexWebsocketHeaders(ctx, headers, auth, "", cfg)

	if gotVal := got.Get("User-Agent"); gotVal != "existing-ua" {
		t.Fatalf("User-Agent = %s, want %s", gotVal, "existing-ua")
	}
	if gotVal := got.Get("x-codex-beta-features"); gotVal != "existing-beta" {
		t.Fatalf("x-codex-beta-features = %s, want %s", gotVal, "existing-beta")
	}
}

func TestApplyCodexWebsocketHeadersConfigUserAgentOverridesClientHeader(t *testing.T) {
	cfg := &config.Config{
		CodexHeaderDefaults: config.CodexHeaderDefaults{
			UserAgent:    "config-client/0.150.0 (Linux; arm64)",
			Originator:   "config-originator",
			BetaFeatures: "config-beta",
		},
	}
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Metadata: map[string]any{"email": "user@example.com"},
	}
	ctx := contextWithGinHeaders(map[string]string{
		"User-Agent":            "client-ua",
		"X-Codex-Beta-Features": "client-beta",
	})

	headers := applyCodexWebsocketHeaders(ctx, http.Header{}, auth, "", cfg)

	if got := headers.Get("User-Agent"); got != "config-client/0.150.0 (Linux; arm64)" {
		t.Fatalf("User-Agent = %s, want configured identity", got)
	}
	if got := headers.Get("x-codex-beta-features"); got != "client-beta" {
		t.Fatalf("x-codex-beta-features = %s, want %s", got, "client-beta")
	}
}

func TestApplyCodexWebsocketHeadersSkipsSessionIDForNonMacUserAgent(t *testing.T) {
	cfg := &config.Config{
		CodexHeaderDefaults: config.CodexHeaderDefaults{
			UserAgent: "codex-tui/0.118.0 (Linux x86_64)",
		},
	}
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Metadata: map[string]any{"email": "user@example.com"},
	}

	headers := applyCodexWebsocketHeaders(context.Background(), http.Header{}, auth, "", cfg)

	if got := headerValueCaseInsensitive(headers, "session_id"); got != "" {
		t.Fatalf("session_id = %q, want empty for non-Mac user agent", got)
	}
}

func TestApplyCodexWebsocketHeadersIgnoresConfigForAPIKeyAuth(t *testing.T) {
	cfg := &config.Config{
		CodexHeaderDefaults: config.CodexHeaderDefaults{
			UserAgent:    "config-ua",
			Originator:   "config-originator",
			BetaFeatures: "config-beta",
		},
	}
	auth := &cliproxyauth.Auth{
		Provider:   "codex",
		Attributes: map[string]string{"api_key": "sk-test"},
	}

	headers := applyCodexWebsocketHeaders(context.Background(), http.Header{}, auth, "sk-test", cfg)

	if got := headers.Get("User-Agent"); got != "" {
		t.Fatalf("User-Agent = %s, want empty", got)
	}
	if got := headers.Get("x-codex-beta-features"); got != "" {
		t.Fatalf("x-codex-beta-features = %q, want empty", got)
	}
	if got := headers.Get("Originator"); got != "" {
		t.Fatalf("Originator = %s, want empty", got)
	}
}

func TestApplyCodexWebsocketHeadersPreservesExplicitAPIKeyUserAgent(t *testing.T) {
	auth := &cliproxyauth.Auth{Provider: "codex", Attributes: map[string]string{"api_key": "sk-test"}}
	ctx := contextWithGinHeaders(map[string]string{"User-Agent": "api-key-client/1.0", "Originator": "explicit-origin"})

	headers := applyCodexWebsocketHeaders(ctx, http.Header{}, auth, "sk-test", nil)

	if got := headers.Get("User-Agent"); got != "api-key-client/1.0" {
		t.Fatalf("User-Agent = %s, want api-key-client/1.0", got)
	}
	if got := headers.Get("Originator"); got != "explicit-origin" {
		t.Fatalf("Originator = %s, want explicit-origin", got)
	}
}

func TestApplyCodexPromptCacheHeadersKeepsOpaquePromptCacheOutOfSessionHeaders(t *testing.T) {
	req := cliproxyexecutor.Request{Model: "gpt-5-codex", Payload: []byte(`{"prompt_cache_key":"cache-1"}`)}

	_, headers, err := (&CodexExecutor{}).applyCodexPromptCacheHeaders(t.Context(), "openai-response", req, cliproxyexecutor.Options{}, []byte(`{"model":"gpt-5-codex"}`))
	if err != nil {
		t.Fatalf("applyCodexPromptCacheHeaders() error = %v", err)
	}

	if got := headerValueCaseInsensitive(headers, "session_id"); got != "" {
		t.Fatalf("session_id = %s, want empty", got)
	}
	if got := headers.Get("Conversation_id"); got != "" {
		t.Fatalf("Conversation_id = %s, want empty", got)
	}
}

func TestApplyCodexWebsocketHeadersUsesCanonicalAccountHeader(t *testing.T) {
	auth := &cliproxyauth.Auth{Provider: "codex", Metadata: map[string]any{"account_id": "acct-1"}}

	headers := applyCodexWebsocketHeaders(context.Background(), http.Header{}, auth, "", nil)

	if got := headerValueCaseInsensitive(headers, "ChatGPT-Account-ID"); got != "acct-1" {
		t.Fatalf("ChatGPT-Account-ID = %s, want acct-1", got)
	}
	values, ok := headers["ChatGPT-Account-ID"]
	if !ok {
		t.Fatalf("expected exact ChatGPT-Account-ID key, got %#v", headers)
	}
	if len(values) != 1 || values[0] != "acct-1" {
		t.Fatalf("ChatGPT-Account-ID values = %#v, want [acct-1]", values)
	}
}

func TestApplyCodexWebsocketHeadersIdentityConfuseRemapsPromptCacheKey(t *testing.T) {
	cfg := &config.Config{
		Routing: config.RoutingConfig{SessionAffinity: true},
		Codex:   config.CodexConfig{IdentityConfuse: true},
	}
	auth := &cliproxyauth.Auth{ID: "auth-ws-1", Provider: "codex"}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"prompt_cache_key":"cache-ws-1","client_metadata":{"x-codex-installation-id":"install-ws-1"}}`),
	}

	turnID, errTurn := helps.NewCodexUUIDv7()
	if errTurn != nil {
		t.Fatalf("generate turn ID: %v", errTurn)
	}
	body, headers, err := (&CodexExecutor{}).applyCodexPromptCacheHeaders(t.Context(), "openai-response", req, cliproxyexecutor.Options{}, []byte(`{"model":"gpt-5-codex"}`))
	if err != nil {
		t.Fatalf("applyCodexPromptCacheHeaders() error = %v", err)
	}
	body, identityState := applyCodexIdentityConfuseBody(cfg, auth, req.Payload, body, turnID)
	ctx := contextWithGinHeaders(map[string]string{
		"X-Codex-Turn-Metadata": `{"prompt_cache_key":"cache-ws-1","turn_id":"turn-ws-1","window_id":"cache-ws-1:0"}`,
		"X-Client-Request-Id":   "client-request-1",
	})
	headers = applyCodexWebsocketHeaders(ctx, headers, auth, "oauth-token", cfg)
	applyCodexIdentityConfuseHeaders(headers, &identityState)

	expectedPromptCacheKey := codexIdentityConfuseUUID("auth-ws-1", "prompt-cache", "cache-ws-1")
	expectedTurnID := codexIdentityConfuseTurnUUID("auth-ws-1", "turn-ws-1", turnID)
	if gotKey := gjson.GetBytes(body, "prompt_cache_key").String(); gotKey != expectedPromptCacheKey {
		t.Fatalf("prompt_cache_key = %q, want %q", gotKey, expectedPromptCacheKey)
	}
	if gotSession := headerValueCaseInsensitive(headers, "session_id"); !isCodexUUIDVersion(gotSession, uuid.Version(7)) {
		t.Fatalf("session_id = %q, want generated UUIDv7", gotSession)
	}
	if gotSessionID := headers.Get("Session-Id"); gotSessionID != "" {
		t.Fatalf("Session-Id = %q, want empty", gotSessionID)
	}
	if gotRequestID := headers.Get("X-Client-Request-Id"); gotRequestID != "client-request-1" {
		t.Fatalf("X-Client-Request-Id = %q, want original client value", gotRequestID)
	}
	if gotThreadID := headers.Get("Thread-Id"); gotThreadID != "" {
		t.Fatalf("Thread-Id = %q, want empty", gotThreadID)
	}
	if gotConversation := headers.Get("Conversation_id"); gotConversation != "" {
		t.Fatalf("Conversation_id = %q, want empty", gotConversation)
	}
	if gotWindowID := headers.Get("X-Codex-Window-Id"); gotWindowID != "" {
		t.Fatalf("X-Codex-Window-Id = %q, want empty", gotWindowID)
	}
	gotMetadata := headers.Get("X-Codex-Turn-Metadata")
	if gotMetadataPromptCacheKey := gjson.Get(gotMetadata, "prompt_cache_key").String(); gotMetadataPromptCacheKey != expectedPromptCacheKey {
		t.Fatalf("X-Codex-Turn-Metadata.prompt_cache_key = %q, want %q", gotMetadataPromptCacheKey, expectedPromptCacheKey)
	}
	if gotMetadataTurnID := gjson.Get(gotMetadata, "turn_id").String(); gotMetadataTurnID != expectedTurnID {
		t.Fatalf("X-Codex-Turn-Metadata.turn_id = %q, want %q", gotMetadataTurnID, expectedTurnID)
	}
	if gotMetadataWindowID := gjson.Get(gotMetadata, "window_id").String(); gotMetadataWindowID != "cache-ws-1:0" {
		t.Fatalf("X-Codex-Turn-Metadata.window_id = %q, want original value", gotMetadataWindowID)
	}
	expectedInstallationID := codexIdentityConfuseUUID("auth-ws-1", "installation", "install-ws-1")
	if gotInstallationID := gjson.GetBytes(body, "client_metadata.x-codex-installation-id").String(); gotInstallationID != expectedInstallationID {
		t.Fatalf("installation id = %q, want %q", gotInstallationID, expectedInstallationID)
	}
}

func TestCodexIdentityConfuseResponsePayloadHidesUpstreamAndRestoresClient(t *testing.T) {
	state := codexIdentityConfuseState{
		enabled:                true,
		authID:                 "auth-ws-1",
		originalPromptCacheKey: "cache-ws-1",
		promptCacheKey:         codexIdentityConfuseUUID("auth-ws-1", "prompt-cache", "cache-ws-1"),
	}
	expectedTurnID := state.confuseTurnID("turn-ws-1")
	rawPayload := []byte(`{"type":"response.completed","response":{"prompt_cache_key":"cache-ws-1","turn_id":"turn-ws-1"},"prompt_cache_key":"cache-ws-1","turn_id":"turn-ws-1"}`)

	upstreamPayload := codexMappedResponseForTest(rawPayload, state)
	if bytes.Contains(upstreamPayload, []byte(`cache-ws-1`)) {
		t.Fatalf("upstream payload still contains original prompt_cache_key: %s", string(upstreamPayload))
	}
	if bytes.Contains(upstreamPayload, []byte(`turn-ws-1`)) {
		t.Fatalf("upstream payload still contains original turn_id: %s", string(upstreamPayload))
	}
	if !bytes.Contains(upstreamPayload, []byte(state.promptCacheKey)) {
		t.Fatalf("upstream payload missing confused prompt_cache_key: %s", string(upstreamPayload))
	}
	if !bytes.Contains(upstreamPayload, []byte(expectedTurnID)) {
		t.Fatalf("upstream payload missing confused turn_id: %s", string(upstreamPayload))
	}

	clientPayload := applyCodexIdentityExposeResponsePayload(upstreamPayload, state)
	if bytes.Contains(clientPayload, []byte(state.promptCacheKey)) {
		t.Fatalf("client payload still contains confused prompt_cache_key: %s", string(clientPayload))
	}
	if bytes.Contains(clientPayload, []byte(expectedTurnID)) {
		t.Fatalf("client payload still contains confused turn_id: %s", string(clientPayload))
	}
	if !bytes.Contains(clientPayload, []byte(`cache-ws-1`)) {
		t.Fatalf("client payload missing original prompt_cache_key: %s", string(clientPayload))
	}
	if !bytes.Contains(clientPayload, []byte(`turn-ws-1`)) {
		t.Fatalf("client payload missing original turn_id: %s", string(clientPayload))
	}

	rawSSE := []byte(`data: {"type":"response.completed","response":{"prompt_cache_key":"cache-ws-1","turn_id":"turn-ws-1"}}`)
	upstreamSSE := codexMappedResponseForTest(rawSSE, state)
	if bytes.Contains(upstreamSSE, []byte(`cache-ws-1`)) {
		t.Fatalf("upstream SSE still contains original prompt_cache_key: %s", string(upstreamSSE))
	}
	if bytes.Contains(upstreamSSE, []byte(`turn-ws-1`)) {
		t.Fatalf("upstream SSE still contains original turn_id: %s", string(upstreamSSE))
	}
	clientSSE := applyCodexIdentityExposeResponsePayload(upstreamSSE, state)
	if !bytes.Contains(clientSSE, []byte(`cache-ws-1`)) || bytes.Contains(clientSSE, []byte(state.promptCacheKey)) {
		t.Fatalf("client SSE prompt_cache_key was not restored: %s", string(clientSSE))
	}
	if !bytes.Contains(clientSSE, []byte(`turn-ws-1`)) || bytes.Contains(clientSSE, []byte(expectedTurnID)) {
		t.Fatalf("client SSE turn_id was not restored: %s", string(clientSSE))
	}
}

func TestCodexIdentityConfuseStatusErrorRestoresClientPayload(t *testing.T) {
	state := codexIdentityConfuseState{
		enabled:                true,
		authID:                 "auth-ws-1",
		originalPromptCacheKey: "cache-ws-1",
		promptCacheKey:         codexIdentityConfuseUUID("auth-ws-1", "prompt-cache", "cache-ws-1"),
	}
	_ = state.confuseTurnID("turn-ws-1")
	rawBody := []byte(`{"error":{"message":"cache-ws-1 turn-ws-1","type":"server_error","code":"server_error"}}`)

	upstreamBody := codexMappedResponseForTest(rawBody, state)
	if !bytes.Equal(upstreamBody, rawBody) {
		t.Fatalf("identity mapping changed an error message: %s", upstreamBody)
	}

	clientBody := applyCodexIdentityExposeResponsePayload(upstreamBody, state)
	err := newCodexStatusErr(http.StatusInternalServerError, clientBody)

	if !strings.Contains(err.Error(), "cache-ws-1") || !strings.Contains(err.Error(), "turn-ws-1") {
		t.Fatalf("status error did not restore client identity: %s", err.Error())
	}
}

func TestCodexIdentityConfuseWebsocketErrorRestoresClientPayload(t *testing.T) {
	state := codexIdentityConfuseState{
		enabled:                true,
		authID:                 "auth-ws-1",
		originalPromptCacheKey: "cache-ws-1",
		promptCacheKey:         codexIdentityConfuseUUID("auth-ws-1", "prompt-cache", "cache-ws-1"),
	}
	_ = state.confuseTurnID("turn-ws-1")
	rawPayload := []byte(`{"type":"error","status":429,"error":{"code":"server_error","message":"cache-ws-1 turn-ws-1"}}`)

	upstreamPayload := codexMappedResponseForTest(rawPayload, state)
	if !bytes.Equal(upstreamPayload, rawPayload) {
		t.Fatalf("identity mapping changed a websocket error message: %s", upstreamPayload)
	}

	clientPayload := applyCodexIdentityExposeResponsePayload(upstreamPayload, state)
	err, ok := parseCodexWebsocketError(clientPayload)
	if !ok {
		t.Fatalf("parseCodexWebsocketError() did not recognize client payload: %s", clientPayload)
	}

	if !strings.Contains(err.Error(), "cache-ws-1") || !strings.Contains(err.Error(), "turn-ws-1") {
		t.Fatalf("websocket error did not restore client identity: %s", err.Error())
	}
}

func TestBuildCodexResponsesWebsocketURLRequiresHTTPURL(t *testing.T) {
	if got, err := buildCodexResponsesWebsocketURL("https://example.com/backend/responses"); err != nil || got != "wss://example.com/backend/responses" {
		t.Fatalf("https URL = %q, %v; want wss URL", got, err)
	}
	if _, err := buildCodexResponsesWebsocketURL("ftp://example.com/responses"); err == nil {
		t.Fatalf("expected unsupported scheme error")
	}
	if _, err := buildCodexResponsesWebsocketURL("https:///responses"); err == nil {
		t.Fatalf("expected empty host error")
	}
}

func TestParseCodexWebsocketErrorMarksConnectionLimitRetryable(t *testing.T) {
	err, ok := parseCodexWebsocketError([]byte(`{"type":"error","status":429,"error":{"code":"websocket_connection_limit_reached","message":"too many websockets"},"headers":{"retry-after":"1"}}`))
	if !ok {
		t.Fatalf("expected websocket error")
	}
	status, ok := err.(interface{ StatusCode() int })
	if !ok || status.StatusCode() != http.StatusTooManyRequests {
		t.Fatalf("status = %#v, want 429", err)
	}
	retryable, ok := err.(interface{ RetryAfter() *time.Duration })
	if !ok || retryable.RetryAfter() == nil {
		t.Fatalf("expected retryable websocket connection limit error")
	}
	if got := *retryable.RetryAfter(); got != 0 {
		t.Fatalf("retryAfter = %v, want connection-limit fallback 0", got)
	}
	withHeaders, ok := err.(interface{ Headers() http.Header })
	if !ok || withHeaders.Headers().Get("retry-after") != "1" {
		t.Fatalf("headers = %#v, want retry-after", err)
	}
}

func TestParseCodexWebsocketErrorUsesUsageLimitRetryMetadata(t *testing.T) {
	err, ok := parseCodexWebsocketError([]byte(`{"type":"error","status":429,"body":{"error":{"type":"usage_limit_reached","message":"usage limit reached","resets_in_seconds":7}}}`))
	if !ok {
		t.Fatalf("expected websocket error")
	}

	retryable, ok := err.(interface{ RetryAfter() *time.Duration })
	if !ok || retryable.RetryAfter() == nil {
		t.Fatalf("expected retryable usage limit websocket error")
	}
	if got := *retryable.RetryAfter(); got != 7*time.Second {
		t.Fatalf("retryAfter = %v, want 7s", got)
	}
}

func TestParseCodexWebsocketErrorPreservesWrappedBodyAndHeaders(t *testing.T) {
	err, ok := parseCodexWebsocketError([]byte(`{"type":"error","status":429,"body":{"error":{"code":"websocket_connection_limit_reached","type":"server_error","message":"too many websocket connections"}},"headers":{"x-request-id":"req-1"}}`))
	if !ok {
		t.Fatalf("expected websocket error")
	}

	parsed := gjson.Parse(err.Error())
	if got := parsed.Get("status").Int(); got != http.StatusTooManyRequests {
		t.Fatalf("wrapped status = %d, want 429; payload=%s", got, err.Error())
	}
	if got := parsed.Get("body.error.code").String(); got != "websocket_connection_limit_reached" {
		t.Fatalf("wrapped body error code = %s, want websocket_connection_limit_reached; payload=%s", got, err.Error())
	}
	if got := parsed.Get("error.code").String(); got != "websocket_connection_limit_reached" {
		t.Fatalf("surface error code = %s, want websocket_connection_limit_reached; payload=%s", got, err.Error())
	}
	retryable, ok := err.(interface{ RetryAfter() *time.Duration })
	if !ok || retryable.RetryAfter() == nil {
		t.Fatalf("expected body.error.code websocket connection limit to be retryable")
	}
	withHeaders, ok := err.(interface{ Headers() http.Header })
	if !ok || withHeaders.Headers().Get("x-request-id") != "req-1" {
		t.Fatalf("headers = %#v, want x-request-id", err)
	}
}

func TestParseCodexWebsocketErrorClassifiesContextErrorsAsRequestScoped(t *testing.T) {
	tests := []struct {
		name           string
		payload        string
		wantRequestErr bool
	}{
		{
			name:           "explicit context code at 429",
			payload:        `{"type":"error","status":429,"error":{"code":"context_length_exceeded","message":"maximum context length exceeded"}}`,
			wantRequestErr: true,
		},
		{
			name:           "strict token count error",
			payload:        `{"type":"error","status":400,"error":{"type":"invalid_request_error","message":"too many tokens in request"}}`,
			wantRequestErr: true,
		},
		{
			name:           "token rate limit remains credential retryable",
			payload:        `{"type":"error","status":429,"error":{"code":"rate_limit_exceeded","message":"too many tokens per minute"}}`,
			wantRequestErr: false,
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			err, ok := parseCodexWebsocketError([]byte(testCase.payload))
			if !ok {
				t.Fatal("expected websocket error")
			}
			classified, ok := err.(interface {
				SkipAuthResult() bool
				RetryOtherAuth() bool
			})
			if !ok {
				t.Fatalf("error = %T, want request classification methods", err)
			}
			if got := classified.SkipAuthResult(); got != testCase.wantRequestErr {
				t.Fatalf("SkipAuthResult() = %v, want %v; error=%v", got, testCase.wantRequestErr, err)
			}
			if classified.RetryOtherAuth() {
				t.Fatalf("RetryOtherAuth() = true, want false; error=%v", err)
			}
		})
	}
}

func TestCodexWebsocketsExecutionPreservesStructured429(t *testing.T) {
	newServer := func(t *testing.T) *httptest.Server {
		t.Helper()
		upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, errUpgrade := upgrader.Upgrade(w, r, nil)
			if errUpgrade != nil {
				return
			}
			defer conn.Close()
			if _, _, errRead := conn.ReadMessage(); errRead != nil {
				return
			}
			_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"error","status":429,"error":{"code":"websocket_connection_limit_reached","message":"too many websockets"},"headers":{"retry-after":"3"}}`))
		}))
	}
	assert429 := func(t *testing.T, err error) {
		t.Helper()
		status, ok := err.(interface{ StatusCode() int })
		if !ok || status.StatusCode() != http.StatusTooManyRequests {
			t.Fatalf("error = %#v, want status 429", err)
		}
		withHeaders, ok := err.(interface{ Headers() http.Header })
		if !ok || withHeaders.Headers().Get("retry-after") != "3" {
			t.Fatalf("error headers = %#v, want Retry-After 3", err)
		}
	}
	request := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","input":"hi","tools":[]}`),
	}
	opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatCodex}

	t.Run("execute", func(t *testing.T) {
		server := newServer(t)
		defer server.Close()
		exec := NewCodexWebsocketsExecutor(&config.Config{})
		auth := &cliproxyauth.Auth{Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
		_, errExecute := exec.Execute(t.Context(), auth, request, opts)
		assert429(t, errExecute)
	})

	t.Run("stream", func(t *testing.T) {
		server := newServer(t)
		defer server.Close()
		exec := NewCodexWebsocketsExecutor(&config.Config{})
		auth := &cliproxyauth.Auth{Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
		streamOpts := opts
		streamOpts.Stream = true
		result, errExecute := exec.ExecuteStream(t.Context(), auth, request, streamOpts)
		if errExecute != nil {
			t.Fatalf("ExecuteStream() error = %v", errExecute)
		}
		var streamErr error
		for chunk := range result.Chunks {
			if chunk.Err != nil {
				streamErr = chunk.Err
			}
		}
		assert429(t, streamErr)
	})
}

func TestCodexWebsocketsResponseFailureKeepsReusableSession(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	var connections atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connections.Add(1)
		conn, errUpgrade := upgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			return
		}
		defer conn.Close()
		for requestIndex := range 2 {
			if _, _, errRead := conn.ReadMessage(); errRead != nil {
				return
			}
			if requestIndex == 0 {
				_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":"request failed"}}}`))
				continue
			}
			_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"resp-2","output":[]}}`))
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{})
	defer exec.CloseExecutionSession("reusable-failure-session")
	auth := &cliproxyauth.Auth{ID: "auth-reusable", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	request := cliproxyexecutor.Request{Model: "gpt-5-codex", Payload: []byte(`{"model":"gpt-5-codex","input":"hi","tools":[]}`)}
	opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatCodex, Metadata: map[string]any{
		cliproxyexecutor.ExecutionSessionMetadataKey: "reusable-failure-session",
	}}
	if _, errExecute := exec.Execute(t.Context(), auth, request, opts); errExecute == nil {
		t.Fatal("first Execute() error = nil, want response failure")
	}
	if _, errExecute := exec.Execute(t.Context(), auth, request, opts); errExecute != nil {
		t.Fatalf("second Execute() error = %v", errExecute)
	}
	if got := connections.Load(); got != 1 {
		t.Fatalf("websocket connections = %d, want reused connection", got)
	}
}

func TestCodexWebsocketsExecuteStreamHandshakeFailureReleasesSessionLock(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "handshake rejected", http.StatusBadRequest)
	}))
	defer server.Close()

	const sessionID = "handshake-failure-session"
	exec := NewCodexWebsocketsExecutor(&config.Config{})
	defer exec.CloseExecutionSession(sessionID)
	auth := &cliproxyauth.Auth{ID: "auth-handshake", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	request := cliproxyexecutor.Request{Model: "gpt-5-codex", Payload: []byte(`{"model":"gpt-5-codex","input":"hi","tools":[]}`)}
	opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatCodex, Metadata: map[string]any{
		cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
	}}
	if _, errExecute := exec.ExecuteStream(t.Context(), auth, request, opts); errExecute == nil {
		t.Fatal("ExecuteStream() error = nil, want handshake rejection")
	}
	sess := exec.getOrCreateSession(sessionID)
	if sess == nil || !sess.reqMu.TryLock() {
		t.Fatal("session request mutex remained locked after handshake rejection")
	}
	sess.reqMu.Unlock()
}

func TestCodexWebsocketsHandshakeContextErrorIsRequestScoped(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"code":"context_too_large","type":"invalid_request_error","message":"maximum context length exceeded"}}`))
	}))
	defer server.Close()

	request := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","input":"hi","tools":[]}`),
	}
	auth := &cliproxyauth.Auth{ID: "auth-handshake-context", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	exec := NewCodexWebsocketsExecutor(&config.Config{})

	assertRequestScoped := func(t *testing.T, err error) {
		t.Helper()
		if err == nil {
			t.Fatal("error = nil, want handshake rejection")
		}
		classified, ok := err.(interface {
			SkipAuthResult() bool
			RetryOtherAuth() bool
		})
		if !ok || !classified.SkipAuthResult() || classified.RetryOtherAuth() {
			t.Fatalf("error = %#v, want request-scoped context error", err)
		}
	}

	t.Run("execute", func(t *testing.T) {
		_, errExecute := exec.Execute(t.Context(), auth, request, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatCodex})
		assertRequestScoped(t, errExecute)
	})

	t.Run("stream", func(t *testing.T) {
		_, errExecute := exec.ExecuteStream(t.Context(), auth, request, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatCodex, Stream: true})
		assertRequestScoped(t, errExecute)
	})
}

func TestCodexWebsocketsHandshakeRateLimitPreservesRetryAfter(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"code":"rate_limit_exceeded","message":"too many tokens per minute"}}`))
	}))
	defer server.Close()

	request := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","input":"hi","tools":[]}`),
	}
	auth := &cliproxyauth.Auth{ID: "auth-handshake-rate-limit", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	exec := NewCodexWebsocketsExecutor(&config.Config{})

	assertRateLimit := func(t *testing.T, err error) {
		t.Helper()
		if err == nil {
			t.Fatal("error = nil, want handshake rejection")
		}
		status, ok := err.(interface{ StatusCode() int })
		if !ok || status.StatusCode() != http.StatusTooManyRequests {
			t.Fatalf("error = %#v, want status 429", err)
		}
		retryable, ok := err.(interface{ RetryAfter() *time.Duration })
		if !ok || retryable.RetryAfter() == nil || *retryable.RetryAfter() != 7*time.Second {
			t.Fatalf("RetryAfter() = %#v, want 7s; error=%v", retryable, err)
		}
		withHeaders, ok := err.(interface{ Headers() http.Header })
		if !ok || withHeaders.Headers().Get("Retry-After") != "7" {
			t.Fatalf("Headers() = %#v, want Retry-After 7; error=%v", withHeaders, err)
		}
		classified, ok := err.(interface{ SkipAuthResult() bool })
		if !ok || classified.SkipAuthResult() {
			t.Fatalf("SkipAuthResult() = %#v, want false; error=%v", classified, err)
		}
	}

	t.Run("execute", func(t *testing.T) {
		_, errExecute := exec.Execute(t.Context(), auth, request, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatCodex})
		assertRateLimit(t, errExecute)
	})

	t.Run("stream", func(t *testing.T) {
		_, errExecute := exec.ExecuteStream(t.Context(), auth, request, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatCodex, Stream: true})
		assertRateLimit(t, errExecute)
	})
}

func TestApplyCodexHeadersUsesConfigUserAgentForOAuth(t *testing.T) {
	req, err := http.NewRequest(http.MethodPost, "https://example.com/responses", nil)
	if err != nil {
		t.Fatalf("NewRequest() error = %v", err)
	}
	cfg := &config.Config{
		CodexHeaderDefaults: config.CodexHeaderDefaults{
			UserAgent:    "config-client/0.150.0 (Linux; arm64)",
			Originator:   "config-originator",
			BetaFeatures: "config-beta",
		},
	}
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Metadata: map[string]any{"email": "user@example.com"},
	}
	req = req.WithContext(contextWithGinHeaders(map[string]string{
		"User-Agent": "client-ua",
	}))

	applyCodexHeaders(req, auth, "oauth-token", true, cfg)

	if got := req.Header.Get("User-Agent"); got != "config-client/0.150.0 (Linux; arm64)" {
		t.Fatalf("User-Agent = %s, want configured identity", got)
	}
	if got := req.Header.Get("Originator"); got != "config-client" {
		t.Fatalf("Originator = %s, want config-client", got)
	}
	if got := req.Header.Get("Version"); got != "0.150.0" {
		t.Fatalf("Version = %s, want 0.150.0", got)
	}
	if got := req.Header.Get("x-codex-beta-features"); got != "config-beta" {
		t.Fatalf("x-codex-beta-features = %q, want config-beta", got)
	}
}

func TestApplyCodexHeadersIgnoresClientUserAgentWhenEnforced(t *testing.T) {
	req, err := http.NewRequest(http.MethodPost, "https://example.com/responses", nil)
	if err != nil {
		t.Fatalf("NewRequest() error = %v", err)
	}
	req = req.WithContext(contextWithGinHeaders(map[string]string{
		"User-Agent": "codex-tui/0.150.0 (Linux; arm64)",
	}))
	auth := &cliproxyauth.Auth{Provider: "codex"}

	if errApply := applyCodexHeaders(req, auth, "oauth-token", false, &config.Config{}); errApply != nil {
		t.Fatalf("applyCodexHeaders() error = %v", errApply)
	}
	if got := req.Header.Get("User-Agent"); got != codexUserAgent {
		t.Fatalf("User-Agent = %q, want canonical %q", got, codexUserAgent)
	}
	if got := req.Header.Get("Originator"); got != codexOriginator {
		t.Fatalf("Originator = %q, want %q", got, codexOriginator)
	}
	if got := req.Header.Get("Version"); got != codexauth.DefaultClientVersion {
		t.Fatalf("Version = %q, want %q", got, codexauth.DefaultClientVersion)
	}
}

func TestApplyCodexHeadersUpgradesOldConfiguredVersionWithoutMutation(t *testing.T) {
	const configuredUserAgent = "codex-tui/0.143.9 (Linux; arm64) tmux/3.5"
	cfg := &config.Config{CodexHeaderDefaults: config.CodexHeaderDefaults{UserAgent: configuredUserAgent}}
	req, err := http.NewRequest(http.MethodPost, "https://example.com/responses", nil)
	if err != nil {
		t.Fatalf("NewRequest() error = %v", err)
	}
	auth := &cliproxyauth.Auth{Provider: "codex"}

	if errApply := applyCodexHeaders(req, auth, "oauth-token", false, cfg); errApply != nil {
		t.Fatalf("applyCodexHeaders() error = %v", errApply)
	}
	if got := req.Header.Get("User-Agent"); got != "codex-tui/"+codexauth.DefaultClientVersion+" (Linux; arm64) tmux/3.5" {
		t.Fatalf("User-Agent = %q, want upgraded version with preserved shape", got)
	}
	if got := req.Header.Get("Originator"); got != "codex-tui" {
		t.Fatalf("Originator = %q, want codex-tui", got)
	}
	if got := req.Header.Get("Version"); got != codexauth.DefaultClientVersion {
		t.Fatalf("Version = %q, want %q", got, codexauth.DefaultClientVersion)
	}
	if cfg.CodexHeaderDefaults.UserAgent != configuredUserAgent {
		t.Fatalf("configured User-Agent mutated to %q", cfg.CodexHeaderDefaults.UserAgent)
	}
}

func TestApplyCodexHeadersPrefersCredentialSoftwareIdentityAndBetaFeatures(t *testing.T) {
	req, err := http.NewRequest(http.MethodPost, "https://example.com/responses", nil)
	if err != nil {
		t.Fatalf("NewRequest() error = %v", err)
	}
	req = req.WithContext(contextWithGinHeaders(map[string]string{
		"User-Agent":            "client/0.151.0",
		"X-Codex-Beta-Features": "client-beta",
	}))
	cfg := &config.Config{CodexHeaderDefaults: config.CodexHeaderDefaults{
		UserAgent:    "configured/0.152.0",
		BetaFeatures: "configured-beta",
	}}
	auth := &cliproxyauth.Auth{Provider: "codex", Attributes: map[string]string{
		"header:User-Agent":            "credential-client/0.153.0 (Linux; arm64)",
		"header:Originator":            "wrong-originator",
		"header:Version":               "9.9.9",
		"header:X-Codex-Beta-Features": "credential-beta",
	}}

	if errApply := applyCodexHeaders(req, auth, "oauth-token", false, cfg); errApply != nil {
		t.Fatalf("applyCodexHeaders() error = %v", errApply)
	}
	if got := req.Header.Get("User-Agent"); got != "credential-client/0.153.0 (Linux; arm64)" {
		t.Fatalf("User-Agent = %q, want credential identity", got)
	}
	if got := req.Header.Get("Originator"); got != "credential-client" {
		t.Fatalf("Originator = %q, want credential-client", got)
	}
	if got := req.Header.Get("Version"); got != "0.153.0" {
		t.Fatalf("Version = %q, want 0.153.0", got)
	}
	if got := req.Header.Get("X-Codex-Beta-Features"); got != "credential-beta" {
		t.Fatalf("X-Codex-Beta-Features = %q, want credential-beta", got)
	}
}

func TestApplyCodexDirectImageHeadersIgnoresDownstreamUserAgent(t *testing.T) {
	req, err := http.NewRequest(http.MethodPost, "https://example.com/images/generations", nil)
	if err != nil {
		t.Fatalf("NewRequest() error = %v", err)
	}
	auth := &cliproxyauth.Auth{Provider: "codex"}
	req = req.WithContext(contextWithGinHeaders(map[string]string{
		"User-Agent":          "client-ua",
		"Version":             "0.115.0-alpha.27",
		"X-Client-Request-Id": "req-1",
	}))

	applyCodexDirectImageHeaders(req, auth, "oauth-token", false, nil)

	if got := req.Header.Get("User-Agent"); got == "client-ua" {
		t.Fatalf("User-Agent = %s, want generated Codex default", got)
	}
	if got := req.Header.Get("Version"); got != codexauth.DefaultClientVersion {
		t.Fatalf("Version = %s, want %s", got, codexauth.DefaultClientVersion)
	}
	if got := req.Header.Get("X-Client-Request-Id"); got != "req-1" {
		t.Fatalf("X-Client-Request-Id = %s, want req-1", got)
	}
}

func TestApplyCodexHeadersDoesNotInjectChromeHeaders(t *testing.T) {
	cfg := &config.Config{
		CodexHeaderDefaults: config.CodexHeaderDefaults{
			UserAgent: "config-ua",
		},
	}
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Metadata: map[string]any{"email": "user@example.com"},
	}
	req, err := http.NewRequest(http.MethodPost, "https://chatgpt.com/backend-api/codex/responses", nil)
	if err != nil {
		t.Fatalf("NewRequest() error = %v", err)
	}

	applyCodexHeaders(req, auth, "oauth-token", false, cfg)

	for _, key := range []string{"Sec-CH-UA", "Sec-Fetch-Mode", "Origin", "Referer", "DNT", "Accept-Language"} {
		if got := req.Header.Get(key); got != "" {
			t.Fatalf("%s = %q, want empty", key, got)
		}
	}
}

func TestNewProxyAwareWebsocketDialerUsesUTLSWhenJA3Enabled(t *testing.T) {
	cfg := &config.Config{
		CodexFingerprint: config.CodexFingerprintConfig{
			JA3: true,
		},
	}
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Metadata: map[string]any{"email": "user@example.com"},
	}

	dialer := newProxyAwareWebsocketDialer(context.Background(), cfg, auth)

	if dialer.NetDialTLSContext == nil {
		t.Fatalf("NetDialTLSContext is nil, want uTLS dialer")
	}
	if dialer.Proxy != nil {
		t.Fatalf("Proxy is configured, want uTLS dialer to own proxy dialing")
	}
}

func TestCodexAutoExecutorExecuteStream_WebsocketStripsPrefixedModelFromOutboundRequest(t *testing.T) {
	t.Parallel()

	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	reqPathCh := make(chan string, 1)
	reqBodyCh := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()

		msgType, payload, err := conn.ReadMessage()
		if err != nil {
			t.Errorf("read websocket request: %v", err)
			return
		}
		if msgType != websocket.TextMessage {
			t.Errorf("message type = %d, want %d", msgType, websocket.TextMessage)
			return
		}
		reqPathCh <- r.URL.Path
		reqBodyCh <- payload

		if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.created","response":{"id":"resp_ws"}}`)); err != nil {
			t.Errorf("write websocket created event: %v", err)
			return
		}
		if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"resp_ws","model":"gpt-5.4","output":[{"type":"message","id":"msg-1"}]}}`)); err != nil {
			t.Errorf("write websocket completed event: %v", err)
		}
	}))
	defer server.Close()

	auth := &cliproxyauth.Auth{
		ID:       "auth-ws",
		Provider: "codex",
		Prefix:   "team",
		Attributes: map[string]string{
			"api_key":    "ws-key",
			"base_url":   server.URL,
			"websockets": "true",
		},
	}

	executor := NewCodexAutoExecutor(&config.Config{})
	ctx, cancel := context.WithTimeout(cliproxyexecutor.WithDownstreamWebsocket(context.Background()), 5*time.Second)
	defer cancel()

	result, err := executor.ExecuteStream(
		ctx,
		auth,
		cliproxyexecutor.Request{
			Model: "gpt-5.4",
			Payload: []byte(`{
				"model":"team/gpt-5.4",
				"input":[{"type":"reasoning","encrypted_content":"gAAAA-invalid"},{"type":"message","role":"user","content":[{"type":"input_text","text":"hi"}]}],
				"tools":[],
				"tool_choice":"auto",
				"parallel_tool_calls":true,
				"stream":true
			}`),
		},
		cliproxyexecutor.Options{
			Stream:       true,
			SourceFormat: sdktranslator.FromString("openai-response"),
			Metadata: map[string]any{
				cliproxyexecutor.RequestedModelMetadataKey: "team/gpt-5.4",
			},
		},
	)
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v", err)
	}

	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatalf("stream chunk error = %v", chunk.Err)
		}
	}

	select {
	case path := <-reqPathCh:
		if path != "/responses" {
			t.Fatalf("websocket path = %q, want %q", path, "/responses")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for websocket request path")
	}

	select {
	case payload := <-reqBodyCh:
		if got := gjson.GetBytes(payload, "type").String(); got != "response.create" {
			t.Fatalf("websocket request type = %q, want %q", got, "response.create")
		}
		if got := gjson.GetBytes(payload, "model").String(); got != "gpt-5.4" {
			t.Fatalf("websocket request model = %q, want %q", got, "gpt-5.4")
		}
		if gjson.GetBytes(payload, "input.0.encrypted_content").Exists() {
			t.Fatalf("invalid encrypted_content reached upstream; payload=%s", payload)
		}
		if gjson.GetBytes(payload, "tool_choice").Exists() || gjson.GetBytes(payload, "parallel_tool_calls").Exists() {
			t.Fatalf("tool controls remained with empty tools; payload=%s", payload)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for websocket request body")
	}
}

func TestApplyCodexHeadersPassesThroughClientIdentityHeaders(t *testing.T) {
	disabled := false
	req, err := http.NewRequest(http.MethodPost, "https://example.com/responses", nil)
	if err != nil {
		t.Fatalf("NewRequest() error = %v", err)
	}
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Metadata: map[string]any{"email": "user@example.com"},
	}
	cfg := &config.Config{Codex: config.CodexConfig{EnforceSoftwareIdentity: &disabled}}
	req = req.WithContext(contextWithGinHeaders(map[string]string{
		"Originator":                             "Codex Desktop",
		"Version":                                "0.115.0-alpha.27",
		"X-Codex-Turn-Metadata":                  `{"turn_id":"turn-1"}`,
		"X-Client-Request-Id":                    "019d2233-e240-7162-992d-38df0a2a0e0d",
		"X-Codex-Window-Id":                      "window-1",
		"Thread-Id":                              "thread-1",
		"Session-Id":                             "session-1",
		"X-OpenAI-Internal-Codex-Responses-Lite": "true",
	}))

	applyCodexHeaders(req, auth, "oauth-token", true, cfg)

	if got := req.Header.Get("Originator"); got != "Codex Desktop" {
		t.Fatalf("Originator = %s, want %s", got, "Codex Desktop")
	}
	if got := req.Header.Get("Version"); got != "0.115.0-alpha.27" {
		t.Fatalf("Version = %s, want %s", got, "0.115.0-alpha.27")
	}
	if got := req.Header.Get("X-Codex-Turn-Metadata"); got != `{"turn_id":"turn-1"}` {
		t.Fatalf("X-Codex-Turn-Metadata = %s, want %s", got, `{"turn_id":"turn-1"}`)
	}
	if got := req.Header.Get("X-Client-Request-Id"); got != "019d2233-e240-7162-992d-38df0a2a0e0d" {
		t.Fatalf("X-Client-Request-Id = %s, want %s", got, "019d2233-e240-7162-992d-38df0a2a0e0d")
	}
	if got := req.Header.Get("X-Codex-Window-Id"); got != "window-1" {
		t.Fatalf("X-Codex-Window-Id = %s, want %s", got, "window-1")
	}
	if got := req.Header.Get("Thread-Id"); got != "thread-1" {
		t.Fatalf("Thread-Id = %s, want %s", got, "thread-1")
	}
	if got := req.Header.Get("Session-Id"); got != "session-1" {
		t.Fatalf("Session-Id = %s, want %s", got, "session-1")
	}
	if got := req.Header.Get("X-OpenAI-Internal-Codex-Responses-Lite"); got != "true" {
		t.Fatalf("X-OpenAI-Internal-Codex-Responses-Lite = %s, want true", got)
	}
}

func TestApplyCodexHeadersNormalizesSessionHeader(t *testing.T) {
	tests := []struct {
		name       string
		downstream map[string]string
		attrs      map[string]string
		want       string
	}{
		{
			name: "generated session retained",
			want: "generated-session",
		},
		{
			name:       "legacy downstream header",
			downstream: map[string]string{"Session_id": "legacy-client"},
			want:       "legacy-client",
		},
		{
			name: "canonical downstream header wins",
			downstream: map[string]string{
				"Session-Id": "canonical-client",
				"Session_id": "legacy-client",
			},
			want: "canonical-client",
		},
		{
			name:       "custom legacy header overrides downstream",
			downstream: map[string]string{"Session-Id": "canonical-client"},
			attrs:      map[string]string{"header:Session_id": "legacy-custom"},
			want:       "legacy-custom",
		},
		{
			name:       "custom canonical header wins",
			downstream: map[string]string{"Session_id": "legacy-client"},
			attrs: map[string]string{
				"header:Session-Id": "canonical-custom",
				"header:Session_id": "legacy-custom",
			},
			want: "canonical-custom",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPost, "https://example.com/responses", nil)
			if err != nil {
				t.Fatalf("NewRequest() error = %v", err)
			}
			req.Header.Set("Session-Id", "generated-session")
			req = req.WithContext(contextWithGinHeaders(tt.downstream))
			auth := &cliproxyauth.Auth{Provider: "codex", Attributes: tt.attrs}

			if errApply := applyCodexHeaders(req, auth, "oauth-token", true, nil); errApply != nil {
				t.Fatalf("applyCodexHeaders() error = %v", errApply)
			}

			if got := req.Header.Get("Session-Id"); got != tt.want {
				t.Fatalf("Session-Id = %q, want %q", got, tt.want)
			}
			if got := headerValueCaseInsensitive(req.Header, "Session_id"); got != "" {
				t.Fatalf("Session_id = %q, want empty", got)
			}
			if values, ok := req.Header["Session-Id"]; !ok || len(values) != 1 {
				t.Fatalf("canonical Session-Id = %#v, want exactly one value", values)
			}
		})
	}
}

func TestApplyCodexHeadersDoesNotInjectClientOnlyHeadersByDefault(t *testing.T) {
	req, err := http.NewRequest(http.MethodPost, "https://example.com/responses", nil)
	if err != nil {
		t.Fatalf("NewRequest() error = %v", err)
	}

	applyCodexHeaders(req, nil, "oauth-token", true, nil)

	if got := req.Header.Get("Version"); got != codexauth.DefaultClientVersion {
		t.Fatalf("Version = %q, want %q", got, codexauth.DefaultClientVersion)
	}
	if got := req.Header.Get("X-Codex-Turn-Metadata"); got != "" {
		t.Fatalf("X-Codex-Turn-Metadata = %q, want empty", got)
	}
	if got := req.Header.Get("X-Client-Request-Id"); got != "" {
		t.Fatalf("X-Client-Request-Id = %q, want empty", got)
	}
	for _, key := range []string{"X-Codex-Window-Id", "Thread-Id", "Session-Id", "Session_id", "X-OpenAI-Internal-Codex-Responses-Lite"} {
		if got := headerValueCaseInsensitive(req.Header, key); got != "" {
			t.Fatalf("%s = %q, want empty", key, got)
		}
	}
}

func contextWithGinHeaders(headers map[string]string) context.Context {
	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)
	ginCtx.Request = httptest.NewRequest(http.MethodPost, "/", nil)
	ginCtx.Request.Header = make(http.Header, len(headers))
	for key, value := range headers {
		ginCtx.Request.Header.Set(key, value)
	}
	return context.WithValue(context.Background(), "gin", ginCtx)
}

func TestNewProxyAwareWebsocketDialerDirectDisablesProxy(t *testing.T) {
	t.Parallel()

	dialer := newProxyAwareWebsocketDialer(
		context.Background(),
		&config.Config{SDKConfig: sdkconfig.SDKConfig{ProxyURL: "http://global-proxy.example.com:8080"}},
		&cliproxyauth.Auth{ProxyURL: "direct"},
	)

	if dialer.Proxy != nil {
		t.Fatal("expected websocket proxy function to be nil for direct mode")
	}
}

func TestNewProxyAwareWebsocketDialerOwnsHTTPAndHTTPSProxyDialing(t *testing.T) {
	for _, proxyURL := range []string{
		"http://user:pass@proxy.example.com:8080",
		"https://user:pass@proxy.example.com:8443",
	} {
		t.Run(proxyURL[:strings.Index(proxyURL, "://")], func(t *testing.T) {
			dialer := newProxyAwareWebsocketDialer(
				context.Background(),
				&config.Config{},
				&cliproxyauth.Auth{ProxyURL: proxyURL},
			)
			if dialer.Proxy != nil {
				t.Fatal("websocket dialer delegated proxy handling to gorilla")
			}
			if dialer.NetDialContext == nil {
				t.Fatal("NetDialContext is nil, want shared CONNECT dialer")
			}
		})
	}
}

func TestNewProxyAwareWebsocketDialerInvalidProxyDoesNotFallBack(t *testing.T) {
	dialer := newProxyAwareWebsocketDialer(
		context.Background(),
		&config.Config{},
		&cliproxyauth.Auth{ProxyURL: "http://proxy.example.com:0"},
	)
	conn, errDial := dialer.NetDialContext(context.Background(), "tcp", "upstream.example:443")
	if conn != nil {
		_ = conn.Close()
	}
	if errDial == nil {
		t.Fatal("NetDialContext() error = nil, want invalid proxy error")
	}
}

func TestMapCodexWebsocketReadErrorMessageTooBig(t *testing.T) {
	err := mapCodexWebsocketReadError(&websocket.CloseError{Code: websocket.CloseMessageTooBig, Text: "message too big"})
	status, ok := err.(interface{ StatusCode() int })
	if !ok || status.StatusCode() != http.StatusRequestEntityTooLarge {
		t.Fatalf("mapped error = %T %[1]v, want status %d", err, http.StatusRequestEntityTooLarge)
	}
	if !strings.Contains(err.Error(), `"code":"message_too_big"`) {
		t.Fatalf("mapped error = %v, want message_too_big code", err)
	}

	original := errors.New("read failed")
	if got := mapCodexWebsocketReadError(original); !errors.Is(got, original) {
		t.Fatalf("non-close error = %v, want original", got)
	}
}
