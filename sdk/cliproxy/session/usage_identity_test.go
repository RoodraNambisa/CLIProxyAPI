package session

import (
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
