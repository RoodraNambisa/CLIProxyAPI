package codexterminal

import (
	"strings"
	"testing"
)

func TestTerminalEnvelope(t *testing.T) {
	for _, tc := range []struct {
		name     string
		payload  string
		status   int
		hasError bool
	}{
		{"ordinary completion", `{"response":{"status":"completed","error":null},"status":200}`, 0, false},
		{"nested tool data", `{"response":{"output":[{"error":true,"status":429}],"metadata":{"code":500}}}`, 0, false},
		{"first status", `{"status":402,"response":{"status_code":500,"error":{"code":429}}}`, 402, true},
		{"first error", `{"error":{"code":401},"body":{"error":{"status":409}}}`, 409, true},
		{"escaped envelope", `{"respo\u006ese":{"err\u006fr":{"status_code":403}}}`, 403, true},
		{"late nested key", `{"response":{"error":0,"error":{"code":499}}}`, 499, true},
		{"no numeric status", `{"body":{"error":{"status_code":"400"}},"code":401.2}`, 0, true},
		{"non-null error", `{"response":{"error":false,"status":"completed"}}`, 0, true},
		{"body status", `{"body":{"status":422}}`, 422, false},
		{"response status code", `{"response":{"status_code":429}}`, 429, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := Inspect([]byte(tc.payload))
			if got != (Result{Valid: true, HasError: tc.hasError, HTTPStatus: tc.status}) || got.OK() != (tc.status == 0 && !tc.hasError) {
				t.Fatalf("unexpected envelope %+v", got)
			}
		})
	}
	if got := Inspect([]byte(`{"response":{"status":"completed"}`)); got.OK() || got.Valid {
		t.Fatal("an incomplete envelope must not authorize a follow-up")
	}
}

func TestErrorNodeOwnsBytes(t *testing.T) {
	raw := []byte(`{"response":{"error":{"code":403}}}`)
	node := ErrorNode(raw)
	clear(raw)
	if node.Get("code").Int() != 403 {
		t.Fatal("error node retained the caller's buffer")
	}
}

func BenchmarkInspectCompletion(b *testing.B) {
	for _, tc := range []struct {
		name string
		size int
	}{{"short", 128}, {"large", 1 << 20}} {
		payload := []byte(`{"type":"response.completed","response":{"id":"resp_1","status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"` + strings.Repeat("x", tc.size) + `"}]}],"error":null}}`)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			for b.Loop() {
				if !Inspect(payload).OK() {
					b.Fatal("unexpected transport error")
				}
			}
		})
	}
}
