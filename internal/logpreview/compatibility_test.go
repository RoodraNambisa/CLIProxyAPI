package logpreview

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

const projectUUID = "b4ae35fc-8e93-4b72-8ed5-ad657ebe1379"

func TestPreviewBusinessFields(t *testing.T) {
	for _, s := range []string{projectUUID, "[" + projectUUID + "]", "[" + projectUUID + "] service_tier=priority", "project_uuid=" + projectUUID, "service_tier=default"} {
		if got := Text(s, 256); got != s {
			t.Errorf("changed ordinary metadata %q to %q", s, got)
		}
	}
	raw := `{"project_id":"` + projectUUID + `","service_tier":"priority","prompt_cache_retention":"24h","max_output_tokens":2048,"messages":[{"role":"user","content":"[project] ` + projectUUID + `"}],"usage":{"prompt_tokens":14,"completion_tokens":8,"total_tokens":22}}`
	for _, kind := range []string{"application/json", "application/websocket"} {
		if got := mustBody(t, raw, kind); string(got) != raw {
			t.Errorf("changed business payload: %s", got)
		}
	}
	h := Headers(http.Header{"X-Request-ID": {projectUUID}, "Sec-WebSocket-Protocol": {canary}, "Proxy-Authorization": {canary}})
	if h.Get("X-Request-ID") != projectUUID || h.Get("Sec-WebSocket-Protocol") != redacted || h.Get("Proxy-Authorization") != redacted {
		t.Fatalf("header selection: %v", h)
	}
}

func TestPreviewStructuredLabels(t *testing.T) {
	for _, name := range []string{
		"prompt_cache_key", "promptCacheKey[0]", "key[1]", "auth[password]", "proxy_auth", "proxy-authenticate",
		"Auth-Value", "X-Auth", "X-Codex-Turn-State", "X-Goog-Api-Key", "Sec-WebSocket-Protocol",
		"auth_header", "auth[custom]", "headers[X-Private]", "set-cookie", "session_id", "X-Amz-Credential",
	} {
		t.Run(name, func(t *testing.T) {
			raw := `{"service_tier":"priority","` + name + `":{"value":"` + canary + `"},"project_uuid":"` + projectUUID + `"}`
			mustBody(t, raw, "application/json", "priority", projectUUID, redacted)
			mustBody(t, name+"="+canary+"&service_tier=priority", "application/x-www-form-urlencoded", "service_tier=priority", redacted)
		})
	}
	for _, pair := range []string{
		`{"name":"Proxy-Authorization","value":"FAKE_PREVIEW_CANARY"}`,
		`{"value":["FAKE_PREVIEW_CANARY"],"key":"Cookie"}`,
		`{"name":"prompt_cache_key","value":"FAKE_PREVIEW_CANARY"}`,
		`{"Value":{"token":"FAKE_PREVIEW_CANARY","extra":"FAKE_PREVIEW_CANARY"},"Name":"api-key","values":["FAKE_PREVIEW_CANARY"]}`,
		`{"delta":"FAKE_PREVIEW_CANARY","name":"Cookie","value":"FAKE_PREVIEW_CANARY","type":"response.function_call_arguments.delta"}`,
	} {
		got := mustBody(t, `{"params":[`+pair+`],"service_tier":"default"}`, "ws", "default", redacted)
		if !json.Valid(got) {
			t.Fatalf("invalid pair: %s", got)
		}
	}
	mustBody(t, `{"name":"service_tier","value":"priority","request_id":"`+projectUUID+`"}`, "ws", "priority", projectUUID)
}

func TestPreviewCredentialEcho(t *testing.T) {
	for _, label := range []string{
		"prompt_cache_key is ", "promptCacheKey ", "X-Codex-Turn-State: ", "Proxy-Auth: ", "auth value=",
		"Proxy-Authenticate: Custom ", "Proxy-Authorization: Negotiate ", "Cookie: a=", "Set-Cookie: a=",
		"X-Api-Key: ", "api key is ", "X-Auth: ", "Authorization: Basic ", "authorization=Bearer ",
		"Bearer\t", "Bearer\u00a0", `Bearer\t`, "openai-insecure-api-key.", "openai-organization.", "openai-project.",
		"https://user:pass@example.test/path?X-Goog-Signature=", "https://example.test/asset?X-Amz-Signature=",
	} {
		t.Run(label, func(t *testing.T) {
			msg := "request failed: " + label + canary
			requireSafe(t, []byte(Text(msg, 256)), "request failed", redacted)
			value, _ := json.Marshal(msg)
			raw := `{"type":"response.failed","error":{"message":` + string(value) + `},"service_tier":"default"}`
			mustBody(t, raw, "ws", "response.failed", "default", redacted)
			mustBody(t, "event: response.failed\ndata: "+raw+"\n\n", "text/event-stream", "response.failed", "default", redacted)
		})
	}
}

func TestPreviewToolMessages(t *testing.T) {
	for _, raw := range []string{
		`{"type":"response.function_call_arguments.delta","delta":"FAKE_PREVIEW_CANARY" ,"output_index":1}`,
		`{"delta":"FAKE_PREVIEW_CANARY","type":"response.function_call_arguments.delta","output_index":1}`,
		`{"type":"content_block_delta","delta":{"type":"input_json_delta","partial_json":"FAKE_PREVIEW_CANARY"},"output_index":1}`,
		`{"choices":[{"delta":{"tool_calls":[{"function":{"arguments":"FAKE_PREVIEW_CANARY"}}]}}],"output_index":1}`,
	} {
		mustBody(t, raw, "application/websocket", "output_index", redacted)
		mustBody(t, "data: "+raw+"\n\n", "text/event-stream", "output_index", redacted)
	}
	raw := `{"type":"response.function_call_arguments.done","arguments":"{\"service_tier\":\"priority\",\"prompt_cache_key\":\"FAKE_PREVIEW_CANARY\"}"}`
	mustBody(t, raw, "application/websocket", "priority", redacted)
	mustBody(t, "data: "+raw+"\n\n", "text/event-stream", "priority", redacted)
	mustBody(t, "event: response.function_call_arguments.delta\ndata: {\"delta\":\""+canary+"\",\"output_index\":1}\n\n",
		"text/event-stream", "output_index", redacted)
	mustBody(t, "event: response.output_text.delta\ndata: {\"delta\":\"normal text\"}\n\n", "text/event-stream", "normal text")
	mustBody(t, "arguments="+canary+"&service_tier=default", "application/x-www-form-urlencoded", "default", redacted)
	mustBody(t, `{"arguments":"[1]"}`, "application/json", `"arguments":"[1]"`)
}

func TestPreviewLargeJSON(t *testing.T) {
	for _, blob := range []string{
		strings.Repeat("A", 2<<20),
		strings.Repeat(`\/`, 128<<10),
		strings.Repeat(`\u0041`, 32<<10),
		strings.Repeat(strings.Repeat("q", 32)+`\r\n`, 512),
	} {
		raw := `{"blob":"` + blob + `","service_tier":"default","request_id":"` + projectUUID + `"}`
		got := mustBody(t, raw, "application/json", "default", projectUUID, redacted)
		if len(got) > 128 || !json.Valid(got) {
			t.Fatalf("kept large payload: %d", len(got))
		}
	}
	message := `{"role":"user","content":"` + strings.Repeat("ordinary message ", 150) + `"},`
	raw := `{"service_tier":"priority","messages":[` + strings.Repeat(message, 1000) + `{"role":"user","content":"tail"}],"token":"` + canary + `"}`
	if got := mustBody(t, raw, "application/json"); string(got) != strings.ReplaceAll(raw, canary, redacted) {
		t.Fatalf("ordinary large message array changed: %d bytes", len(got))
	}
}

func TestPreviewSSEFraming(t *testing.T) {
	raw := "\xef\xbb\xbf: ping\r\nevent: response.output_text.delta\r\ndata: {\"delta\":\"你好\",\r\ndata: \"prompt_cache_key\":\"" + canary + "\"}\r\n\r\ndata: [DONE]\r\n\r\n"
	if got := mustBody(t, raw, "text/event-stream"); string(got) != strings.ReplaceAll(raw, canary, redacted) {
		t.Fatalf("unexpected event framing: %q", got)
	}
	frame := "event: response.completed\n" +
		"data: {\"response\":{\"service_tier\":\"priority\",\"key\":\"" + canary + "\",\"token\":\"" + canary + "\"}}\n\n"
	raw = strings.Repeat(frame, 256) + "data: [DONE]\n\n"
	if got := mustBody(t, raw, "text/event-stream"); string(got) != strings.ReplaceAll(raw, canary, redacted) {
		t.Fatal("consecutive redacted events changed framing or positions")
	}
	wrapped := strings.Repeat("data: "+strings.Repeat("A", 8192)+"\n", 256) + "\n"
	got := mustBody(t, wrapped+frame, "text/event-stream", redacted, "priority")
	if bytes.Contains(got, []byte("AAAA")) || bytes.Count(got, []byte("data:")) != 257 {
		t.Fatalf("unexpected wrapped data result: %.100s", got)
	}
	if got := mustBody(t, "data\ndata: pass\ndata: word="+canary+"\n\n", "text/event-stream", redacted); !bytes.HasPrefix(got, []byte("data\ndata: ")) {
		t.Fatalf("empty data field corrupted: %q", got)
	}
}

func TestPreviewLoggerMixedSSE(t *testing.T) {
	const raw = `=== RESPONSE ===
Status: 200
Content-Type: text/event-stream

event: response.created
data: {"service_tier":"priority","prompt_cache_key":"FAKE_PREVIEW_CANARY"}

event: response.output_audio.delta
data: {"delta":"FAKE_PREVIEW_CANARY"}

data: {"type":"response.output_text.delta","delta":"hello"}

data: {"type":"response.completed","response":{"service_tier":"default"}}

data: [DONE]
`
	for _, sep := range []string{"\n", "\r\n"} {
		got, reason := Legacy([]byte(strings.ReplaceAll(raw, "\n", sep)), false)
		if reason != "partial" || bytes.Count(got, []byte("[SKIPPED:")) != 1 {
			t.Fatalf("mixed SSE: %q (%s)", got, reason)
		}
		requireSafe(t, got, "priority", "[SKIPPED: media]", "hello", "default", "[DONE]")
	}
}

func TestPreviewLoggerSections(t *testing.T) {
	const upstream = `=== API REQUEST 1 ===
Timestamp: 2026-12-14T12:00:00.123456789+09:00
Upstream URL: <unknown>
HTTP Method: POST
Auth: provider=demo, type=api_key value=FAKE_PREVIEW_CANARY

Headers:
<none>

Body:
<request body log released after stream established; original size 268435456 bytes>

=== API RESPONSE 1 ===
Timestamp: 2026-12-14T12:00:00.456+09:00

Status: 503
Headers:
Content-Type: application/json

Body:
{"error":{"message":"busy","key":"FAKE_PREVIEW_CANARY"}}
Error: retry Proxy-Authorization: Custom FAKE_PREVIEW_CANARY

=== API RESPONSE 2 ===
Timestamp: 2026-12-14T12:00:01+09:00

Status: 200
Headers:
Content-Type: text/event-stream; charset=UTF-8

Body:
event: response.failed
data: {"type":"response.failed","service_tier":"priority","prompt_cache_key":"FAKE_PREVIEW_CANARY"}
Error: stream ended Cookie: id=FAKE_PREVIEW_CANARY

=== RESPONSE ===
Status: 502
Content-Type: text/plain; charset=UTF-8

upstream unavailable, X-API-Key: FAKE_PREVIEW_CANARY
`
	for _, raw := range []string{upstream, strings.ReplaceAll(upstream, "\n", "\r\n")} {
		got, reason := Legacy([]byte(raw), false)
		if reason != "partial" {
			t.Fatalf("expected release gap, got %q: %s", reason, got)
		}
		requireSafe(t, got, "[SKIPPED: released]", "busy", "retry", "response.failed", "priority", "stream ended", "upstream unavailable")
		if bytes.Count(got, []byte("[SKIPPED:")) != 1 {
			t.Fatalf("unexpected omission: %s", got)
		}
	}
}

func TestPreviewLoggerGaps(t *testing.T) {
	quoted := "=== REQUEST BODY ===\n" + `{"message":"example [REQUEST LOG GAP: test]","service_tier":"priority"}`
	if got, reason := Legacy([]byte(quoted), false); reason != "" || !bytes.Contains(got, []byte("priority")) {
		t.Fatalf("quoted gap marker: %s (%s)", got, reason)
	}
	for _, raw := range []string{
		"=== RESPONSE ===\nStatus: 200\nContent-Type: text/event-stream\n\ndata: " + canary + "\n\n[REQUEST LOG GAP: dropped 2 chunks (5 bytes) from the file queue]\n",
		"=== RESPONSE ===\nStatus: 200\nContent-Type: text/plain\n\n" + canary + "\n[DECOMPRESSION ERROR: bad data]\n",
		"=== API RESPONSE 1 ===\nBody:\n{\"secret\":\"" + canary + "\nError: Cookie: " + canary,
	} {
		got, reason := Legacy([]byte(raw), false)
		if reason != "partial" {
			t.Fatalf("missing omission for %q: %s", raw, got)
		}
		requireSafe(t, got, "[SKIPPED:")
	}
}

func TestPreviewLoggerWebsocketFallback(t *testing.T) {
	const raw = `=== REQUEST INFO ===
Version: v6.1.0-fork.214
URL: /v1/responses?access_token=FAKE_PREVIEW_CANARY
Method: GET
Downstream Transport: websocket
Upstream Transport: websocket+http
Timestamp: 2026-12-14T12:00:00.01Z

=== HEADERS ===
Sec-WebSocket-Protocol: openai-insecure-api-key.FAKE_PREVIEW_CANARY

=== WEBSOCKET TIMELINE ===
Timestamp: 2026-12-14T12:00:01Z
Event: websocket.request
{"type":"response.create","prompt_cache_key":"FAKE_PREVIEW_CANARY","service_tier":"priority"}

Timestamp: 2026-12-14T12:00:02Z
Event: websocket.response
{"type":"response.audio.delta","delta":"FAKE_PREVIEW_CANARY"}

Timestamp: 2026-12-14T12:00:03Z
Event: websocket.response
{"type":"response.completed","response":{"service_tier":"default","output_text":"final answer"}}

=== API WEBSOCKET TIMELINE ===
Timestamp: 2026-12-14T12:00:01Z
Event: api.websocket.request
Upstream URL: wss://host.test/ws?signature=FAKE_PREVIEW_CANARY
Auth: type=api_key value=FAKE_PREVIEW_CANARY
Headers:
Proxy-Authorization: Basic FAKE_PREVIEW_CANARY

Body:
{"type":"response.create","session_id":"FAKE_PREVIEW_CANARY","input":"hello"}

Timestamp: 2026-12-14T12:00:02Z
Event: api.websocket.error
Stage: dial_retry
Error: rejected Bearer FAKE_PREVIEW_CANARY

=== API REQUEST 1 ===
<missing>

=== API RESPONSE 1 ===
Status: 200
Headers:
<none>

Body:
{"type":"response.completed","message":"fallback"}
`
	got, reason := Legacy([]byte(raw), false)
	if reason != "partial" || bytes.Count(got, []byte("[SKIPPED:")) != 2 {
		t.Fatalf("unexpected timeline gaps: %s (%s)", got, reason)
	}
	requireSafe(t, got, "websocket+http", "priority", "[SKIPPED: media]", "default", "final answer",
		"wss://host.test/ws", "hello", "dial_retry", "rejected", "[SKIPPED: missing]", "fallback")
}
