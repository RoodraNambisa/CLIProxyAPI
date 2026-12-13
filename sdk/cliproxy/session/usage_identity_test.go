package session

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
)

func TestExtractUsageIdentity(t *testing.T) {
	for _, tc := range []struct {
		h                          http.Header
		body, sid, parent, request string
	}{
		{http.Header{"Thread_id": {"child"}, "Session_id": {"root"}}, "{}", "child", "root", ""},
		{http.Header{"X-Session-ID": {"s"}, "X-Parent-Session-ID": {"p"}, "X-Request-Id": {"r"}}, "{}", "s", "p", "r"},
		{http.Header{"X-Codex-Parent-Thread-Id": {"stale"}}, `{"client_metadata":{"x-codex-turn-metadata":"{\"thread_id\":\"frame\"}"}}`, "frame", "", ""},
		{nil, `{"thread_id":"a","parent_thread_id":"a","request_id":"r"}`, "a", "", "r"},
		{nil, `{"metadata":{"session_id":"a","parent_session_id":"b"}}`, "a", "b", ""},
		{nil, `{"prompt_cache_key":"secret","metadata":{"user_id":"secret"},"input":[{"arguments":{"request_id":"bogus","thread_id":"bogus"}}]}`, "", "", ""},
		{http.Header{"X-Session-ID": {strings.Repeat("a", 257)}, "X-Client-Request-ID": {"bad\nvalue"}}, "{}", "", "", ""},
	} {
		got, request := ExtractUsageIdentity(tc.h, []byte(tc.body))
		if got.SessionID != tc.sid || got.ParentSessionID != tc.parent || request != tc.request {
			t.Errorf("%s: %+v request=%q", tc.body, got, request)
		}
	}
}

func TestLargeUsageIdentityFieldsAtTail(t *testing.T) {
	head := `{"input":[{"content":"` + strings.Repeat("a", 32<<10) + `"}]`
	h := http.Header{"Session-Id": {"header"}, "X-Request-Id": {"request"}}
	for _, tt := range []struct{ rest, sid, parent, request string }{
		{`}`, "header", "", "request"},
		{`,"conversation":{"id":"body"}}`, "body", "", "request"},
		{`,"conversation":{},"conversation":{"id":"later"}}`, "later", "", "request"},
		{`,"thre\u0061d_id":"first","thread_id":"second","parent_thread_id":"root"}`, "first", "root", "request"},
		{`,"thread_id":null,"thread_id":"second","ignored":[{"thread_id":"third"}]}`, "header", "", "request"},
		{`,"threadId":"child","parentSessionId":"parent","client_request_id":"req"}`, "child", "parent", "req"},
		{`,"client_metadata":{"x-codex-turn-metadata":{"thread_id":"thread","parent_thread_id":"old","request_id":"req"}}}`, "thread", "old", "req"},
		{`,"metadata":{"thread_id":"body","session_id":"root"}}`, "body", "root", "request"},
	} {
		id, request := ExtractUsageIdentity(h, []byte(head+tt.rest))
		if id.SessionID != tt.sid || id.ParentSessionID != tt.parent || request != tt.request {
			t.Errorf("tail %s: %v / %q", tt.rest, id, request)
		}
	}
}

func BenchmarkUsageIdentityAtScale(b *testing.B) {
	for _, size := range []int{4 << 10, 1 << 20, 16 << 20} {
		for _, metadata := range []string{``, `"client_metadata":{"x-codex-turn-metadata":{"thread_id":"turn","session_id":"session"}},`} {
			b.Run(fmt.Sprintf("KiB=%d/metadata=%t", size>>10, metadata != ""), func(b *testing.B) {
				raw := []byte(`{"model":"test","stream":true,` + metadata + `"input":[{"role":"user","content":"` + strings.Repeat("x", size) + `"}]}`)
				b.ReportAllocs()
				b.SetBytes(int64(len(raw)))
				for b.Loop() {
					ExtractUsageIdentity(nil, raw)
				}
			})
		}
	}
}

func TestUsageIdentityDoesNotRetainBorrowedPayload(t *testing.T) {
	raw := []byte(`{"thread_id":"first","session_id":"root","request_id":"submitted"}`)
	id, req := ExtractUsageIdentity(nil, raw)
	clear(raw)
	if id.SessionID != "first" || id.ParentSessionID != "root" || req != "submitted" {
		t.Fatal("usage kept a borrowed value")
	}
}
