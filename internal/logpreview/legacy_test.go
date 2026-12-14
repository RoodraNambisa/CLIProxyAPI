package logpreview

import (
	"bytes"
	"strings"
	"testing"
)

const legacyHTTP = `=== REQUEST INFO ===
Version: v6.1.0
URL: /v1/responses?key=FAKE_PREVIEW_CANARY
Method: POST
Downstream Transport: http
Upstream Transport: http
Timestamp: 2026-01-01T00:00:00Z

=== HEADERS ===
Content-Type: application/json
Authorization: Bearer FAKE_PREVIEW_CANARY
X-Unverified: FAKE_PREVIEW_CANARY
Cookie: s=FAKE_PREVIEW_CANARY

=== REQUEST BODY ===
{ "model": "test", "service_tier": "priority", "token":"FAKE_PREVIEW_CANARY" }

=== API REQUEST 1 ===
Timestamp: 2026-01-01T00:00:01Z
Upstream URL: https://user:FAKE_PREVIEW_CANARY@host.test/path?q=FAKE_PREVIEW_CANARY
HTTP Method: POST
Auth: provider=test, id=FAKE_PREVIEW_CANARY

Headers:
Content-Type: application/json
X-Api-Key: FAKE_PREVIEW_CANARY

Body:
{"service_tier":"default","message":"client_secret=FAKE_PREVIEW_CANARY"}

=== API REQUEST 2 ===
Headers:
<none>

Body:
{"text":"retry"}

=== API ERROR RESPONSE ===
HTTP Status: 503
upstream failed Bearer FAKE_PREVIEW_CANARY

=== API RESPONSE 1 ===
Timestamp: 2026-01-01T00:00:02Z

Status: 503
Headers:
Set-Cookie: id=FAKE_PREVIEW_CANARY

Error: bad token FAKE_PREVIEW_CANARY

=== API RESPONSE 2 ===
Status: 200
Headers:
Content-Type: text/event-stream

Body:
event: response.completed
data: {"text":"works","signature":"FAKE_PREVIEW_CANARY"}

data: [DONE]

=== RESPONSE ===
Status: 200
Content-Type: application/json
Set-Cookie: session=FAKE_PREVIEW_CANARY
X-Private: FAKE_PREVIEW_CANARY

{"output":"answer","usage":{"output_tokens":15},"password":"FAKE_PREVIEW_CANARY"}
`

func TestLegacyHTTP(t *testing.T) {
	for _, raw := range []string{legacyHTTP, strings.ReplaceAll(legacyHTTP, "\n", "\r\n")} {
		src := []byte(raw)
		got, reason := Legacy(src, false)
		if reason != "" || string(src) != raw {
			t.Fatalf("reason=%q or input changed\n%s", reason, got)
		}
		clear(src)
		requireSafe(t, got, "URL: /v1/responses", "Upstream URL: https://host.test/path", "=== API REQUEST 2 ===",
			`"service_tier": "priority"`, `"service_tier":"default"`, "retry", "HTTP Status: 503", "upstream failed",
			"event: response.completed", "works", "[DONE]", "answer", "output_tokens", redacted)
		if bytes.Contains(got, []byte("X-Unverified")) {
			t.Fatal("unknown header retained")
		}
	}
}

func TestLegacyWebsocket(t *testing.T) {
	raw := `=== WEBSOCKET TIMELINE ===
Timestamp: 2026-01-01T00:00:00Z
Event: websocket.request
{"type":"response.create","request":{"token":"FAKE_PREVIEW_CANARY","input":"hello"}}

Timestamp: 2026-01-01T00:00:01Z
Event: websocket.response
{"type":"response.completed","output_text":"response body"}

Timestamp: 2026-01-01T00:00:02Z
Event: websocket.disconnect
error: Authorization: Bearer FAKE_PREVIEW_CANARY

=== API WEBSOCKET TIMELINE ===
Timestamp: 2026-01-01T00:00:00Z
Event: api.websocket.handshake
Status: 101
Headers:
Sec-WebSocket-Protocol: FAKE_PREVIEW_CANARY

Timestamp: 2026-01-01T00:00:01Z
Event: api.websocket.request
Upstream URL: wss://host.test/echo?sig=FAKE_PREVIEW_CANARY
Auth: FAKE_PREVIEW_CANARY
Headers:
Cookie: FAKE_PREVIEW_CANARY

Body:
{"type":"response.create","service_tier":"priority","key":"FAKE_PREVIEW_CANARY"}

Timestamp: 2026-01-01T00:00:02Z
Event: api.websocket.response
{"type":"response.failed","error":{"message":"auth=FAKE_PREVIEW_CANARY"}}

Timestamp: 2026-01-01T00:00:03Z
Event: api.websocket.error
Stage: send_retry
Error: bearer FAKE_PREVIEW_CANARY
`
	got, reason := Legacy([]byte(raw), false)
	if reason != "" {
		t.Fatalf("%q: %s", reason, got)
	}
	requireSafe(t, got, "response.create", "response body", "response.failed", "priority", "Status: 101", "Stage: send_retry")
}

func TestLegacyGaps(t *testing.T) {
	for _, tc := range []struct {
		name, raw, reason string
		cut               bool
	}{
		{"no sections", canary, "invalid_legacy", false},
		{"unknown heading", "=== " + canary + " ===\n" + canary, "invalid_legacy", false},
		{"untyped body", "=== REQUEST BODY ===\n" + canary, "partial", false},
		{"bad metadata", "=== REQUEST INFO ===\nURL: " + canary + "\nVersion: " + canary, "partial", false},
		{"malformed", "=== REQUEST BODY ===\n{\"x\":\"" + canary, "partial", false},
		{"media", "=== RESPONSE ===\nStatus: 200\nContent-Type: audio/mpeg\n\n{\"delta\":\"" + canary + "\"}", "partial", false},
		{"bad timeline", "=== WEBSOCKET TIMELINE ===\nEvent: " + canary + "\n" + canary, "partial", false},
		{"truncated", "=== REQUEST BODY ===\n{\"input\":\"" + canary + "\"}", "truncated", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, reason := Legacy([]byte(tc.raw), tc.cut)
			if reason != tc.reason {
				t.Fatalf("got %q, want %q: %s", reason, tc.reason, got)
			}
			requireSafe(t, got, "[SKIPPED:")
		})
	}
	got, reason := Legacy([]byte(legacyHTTP), true)
	if reason != "truncated" || bytes.Contains(got, []byte("answer")) {
		t.Fatalf("truncated section retained: %s", got)
	}
	requireSafe(t, got, "service_tier", "[SKIPPED: truncated]")
}

func BenchmarkLegacy(b *testing.B) {
	src := []byte(legacyHTTP)
	b.SetBytes(int64(len(src)))
	b.ReportAllocs()
	for b.Loop() {
		if clean, why := Legacy(src, false); len(clean) == 0 || why != "" {
			b.Fatal(why)
		}
	}
}
