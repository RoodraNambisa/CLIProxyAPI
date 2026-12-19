package executor

import (
	"errors"
	"net/http"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

func TestWebsocketRejectNilCredential(t *testing.T) {
	e := NewCodexWebsocketsExecutor(&config.Config{})
	_, err := e.Execute(t.Context(), nil, core.Request{}, core.Options{})
	_, streamErr := e.ExecuteStream(t.Context(), nil, core.Request{}, core.Options{})
	for _, got := range []error{err, streamErr} {
		if v, ok := errors.AsType[statusErr](got); !ok || !v.SkipAuthResult() || v.StatusCode() != 503 {
			t.Errorf("unexpected rejection: %v", got)
		}
	}
}

func TestWebsocketUntypedAndStringFailures(t *testing.T) {
	for _, payload := range []string{
		`{"status":429,"error":"backoff"}`,
		`{"status":429,"body":{"error":"backoff"}}`,
		`{"status":429,"response":{"error":{"message":"backoff","code":"rate_limit_exceeded"}}}`,
		`{"status":429,"code":"rate_limit_exceeded","message":"backoff"}`,
	} {
		failure, ok := parseCodexWebsocketError([]byte(payload))
		if !ok || gjson.Get(failure.Error(), "error.message").Str != "backoff" {
			t.Errorf("lost untyped error: %v", failure)
		}
		if status, terminal := codexTerminalStreamError([]byte(payload)); !terminal || status.StatusCode() != http.StatusTooManyRequests {
			t.Errorf("status not preserved: %v", status)
		}
	}
	for _, valid := range []string{`{"type":"response.output_text.delta","error":"data","status":429}`, `{"error":null}`, `{"body":{}}`, `{"status":429}`} {
		if _, ok := parseCodexWebsocketError([]byte(valid)); ok {
			t.Errorf("unexpected error: %s", valid)
		}
	}
	payload := []byte(`{"headers":{"retry-after":"4"},"response":{"error":{"headers":{"Retry-After":"5","authorization":"hidden","retry-after-ms":"160","X-Debug":"foo"}}}}`)
	h := parseCodexWebsocketErrorHeaders(payload)
	if h.Get("Retry-After") != "4" || h.Get("Retry-After-Ms") != "160" || len(h) != 2 {
		t.Fatalf("invalid retry headers: %v", h)
	}
}
