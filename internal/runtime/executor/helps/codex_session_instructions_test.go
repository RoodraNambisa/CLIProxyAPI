package helps

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestSessionInstructionsBoundaries(t *testing.T) {
	cred := &auth.Auth{ID: uuid.NewString()}
	cfg := &config.Config{}
	opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Headers: http.Header{"Session_id": {"s"}}, Metadata: map[string]any{core.CallerScopeMetadataKey: "client"}}
	prepare := func(raw string, status int) ([]byte, CodexInstructionTurn) {
		t.Helper()
		body := []byte(raw)
		got, turn, err := standaloneClients.PrepareCodexSessionInstructions(t.Context(), cfg, cred, core.Request{Model: "m", Payload: body}, opts, body, true)
		if !bytes.Equal(body, []byte(raw)) {
			t.Fatal("source mutation")
		}
		if status == 0 && err != nil {
			t.Fatal(err)
		}
		if status != 0 {
			var e core.StatusError
			if !errors.As(err, &e) || e.StatusCode() != status {
				t.Fatalf("want %d: %v", status, err)
			}
		}
		return got, turn
	}
	const reuse = `{"client_metadata":{"cpa_session_instructions":"reuse"},"input":[]}`
	const start = `{"client_metadata":{"cpa_session_instructions":"start"},"instructions":"baseline","input":"user"}`
	prepare(reuse, 409)
	opts.Headers["X-Session-Id"] = []string{"conflict"}
	prepare(start, 400)
	delete(opts.Headers, "X-Session-Id")
	prepare(`{"client_metadata":{"cpa_session_instructions":"start","cpa_session_instructions":"reuse"}}`, 400)
	prepare(`{"client_metadata":{"cpa_session_instructions":"start"},"instructions":"a","instructions":"b"}`, 400)
	prepare(`{"client_metadata":{"cpa_session_instructions":"invalid"}}`, 400)
	prepare(`{"client_metadata":{"cpa_session_instructions":"start"},"instructions":"`+strings.Repeat("x", instructionMaxBytes+1)+`"}`, 400)
	prepare(`{"client_metadata":{"cpa_session_instructions":"start"}}`, 400)
	cfg.Client.Codex.DisableSessionInstructions = true
	prepare(start, 400)
	cfg.Client.Codex.DisableSessionInstructions = false
	opts.Alt = "responses/compact"
	control, _ := prepare(start, 0)
	if bytes.Contains(control, []byte(sessionInstructionMarker)) {
		t.Fatal("marker leaked")
	}
	opts.Alt = ""
	prepare(reuse, 409)
	first, turn := prepare(start, 0)
	if turn.LogBody(first) != nil || gjson.GetBytes(first, "input.0.content.0.text").Str != "baseline" || gjson.GetBytes(first, "input.1.content.0.text").Str != "user" || gjson.GetBytes(first, "instructions").Str != "" {
		t.Fatal(string(first))
	}
	duplicate, _ := prepare(`{"client_metadata":{"cpa_session_instructions":"reuse"},"instructions":"delta","input":[{"role":"developer","content":"baseline"}]}`, 0)
	if gjson.GetBytes(duplicate, "input.#").Int() != 1 || gjson.GetBytes(duplicate, "instructions").Str != "delta" {
		t.Fatal(string(duplicate))
	}
	opts.Metadata[core.CallerScopeMetadataKey] = "peer"
	prepare(reuse, 409)
	opts.Metadata[core.CallerScopeMetadataKey] = "client"
	id := cred.ID
	cred.ID = "another"
	prepare(reuse, 409)
	cred.ID = id
	var chain CodexInstructionChain
	conn := &websocket.Conn{}
	if turn.Bind(&chain, conn) != nil {
		t.Fatal("start rejected")
	}
	turn.Observe(&chain, conn, []byte(`{"type":"response.created","response":{"id":"r"}}`))
	_, child := prepare(`{"previous_response_id":"r","client_metadata":{"cpa_session_instructions":"reuse"}}`, 0)
	if child.Bind(&chain, conn) == nil {
		t.Fatal("uncommitted parent")
	}
	turn.Observe(&chain, conn, []byte(`{"type":"response.completed","response":{"id":"r"}}`))
	if child.Bind(&chain, &websocket.Conn{}) == nil || child.Bind(&chain, conn) != nil || child.Bind(&chain, conn) == nil {
		t.Fatal("connection proof was reused")
	}
	standaloneClients.instructions.load(turn.key, "", false, time.Now().Add(instructionLifetime), instructionLifetime, instructionSessions, instructionSessions*instructionMaxBytes)
	prepare(reuse, 409)
	prepare(start, 0)
}

func TestSessionInstructionsConcurrentFirstWriter(t *testing.T) {
	cred := &auth.Auth{ID: uuid.NewString()}
	opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Headers: http.Header{"X-Session-Id": {"thread"}}, Metadata: map[string]any{core.CallerScopeMetadataKey: "client"}}
	var wg sync.WaitGroup
	results := make(chan string, 32)
	for i := range 32 {
		wg.Go(func() {
			raw := []byte(fmt.Sprintf(`{"client_metadata":{"cpa_session_instructions":"start"},"instructions":"candidate%d","input":[]}`, i))
			out, _, err := standaloneClients.PrepareCodexSessionInstructions(t.Context(), nil, cred, core.Request{Payload: raw}, opts, raw, false)
			if err != nil {
				t.Error(err)
				return
			}
			results <- gjson.GetBytes(out, "input.0.content.0.text").Str
		})
	}
	wg.Wait()
	close(results)
	first := <-results
	for s := range results {
		if s == "" || s != first {
			t.Fatal("multiple winners")
		}
	}
}

func TestSessionInstructionsIsolateFrameScope(t *testing.T) {
	cred := &auth.Auth{ID: uuid.NewString()}
	opts := core.Options{
		SourceFormat: translator.FormatOpenAIResponse,
		Headers:      http.Header{"Session-Id": {"handshake"}},
		Metadata:     map[string]any{core.CallerScopeMetadataKey: "caller"},
	}
	prepare := func(meta, mode, text string) (string, error) {
		raw := []byte(fmt.Sprintf(`{"client_metadata":{"cpa_session_instructions":%q,%s},"instructions":%q,"input":[]}`, mode, meta, text))
		out, _, err := standaloneClients.PrepareCodexSessionInstructions(t.Context(), nil, cred, core.Request{Model: "m", Payload: raw}, opts, raw, true)
		return gjson.GetBytes(out, "input.0.content.0.text").Str, err
	}
	const main = `"session_id":"A","thread_id":"main"`
	opts.Headers.Set("X-Client-Request-Id", "one")
	if got, err := prepare(main, "start", "baseline-A"); err != nil || got != "baseline-A" {
		t.Fatalf("start: %q %v", got, err)
	}
	opts.Headers.Set("X-Client-Request-Id", "two")
	for _, other := range []string{
		`"session_id":"B","thread_id":"main"`,
		`"session_id":"A","thread_id":"sub"`,
		`"x-codex-turn-metadata":{"session_id":"A","thread_id":"main","request_kind":"memory"}`,
	} {
		var status core.StatusError
		if got, err := prepare(other, "reuse", ""); !errors.As(err, &status) || status.StatusCode() != http.StatusConflict || got != "" {
			t.Fatalf("foreign reuse: %q %v", got, err)
		}
		if got, err := prepare(other, "start", "baseline-B"); err != nil || got != "baseline-B" {
			t.Fatalf("independent start: %q %v", got, err)
		}
	}
	if got, err := prepare(main, "reuse", ""); err != nil || got != "baseline-A" {
		t.Fatalf("original scope: %q %v", got, err)
	}
	opts.Headers.Set("Thread-Id", "header")
	if got, err := prepare(`"session_id":"A"`, "reuse", ""); err == nil || got != "" {
		t.Fatalf("header thread inherited another baseline: %q", got)
	}
	opts.Headers.Del("Thread-Id")
	if got, err := prepare(`"session_id":"C"`, "start", "stable"); err != nil || got != "stable" {
		t.Fatalf("session-only start: %q %v", got, err)
	}
	opts.Headers.Set("X-Client-Request-Id", "three")
	if got, err := prepare(`"session_id":"C"`, "reuse", ""); err != nil || got != "stable" {
		t.Fatalf("per-request ID broke reuse: %q %v", got, err)
	}
}
