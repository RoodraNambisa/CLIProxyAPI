package executor

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestAntigravityAttemptPolicyAcrossResponseModes(t *testing.T) {
	for _, mode := range []string{"json", "buffered", "stream"} {
		for _, scenario := range []string{"fallback", "single", "release", "cancel", "before-start"} {
			t.Run(mode+"/"+scenario, func(t *testing.T) { testAntigravityAttemptPolicy(t, mode, scenario) })
		}
	}
}

func testAntigravityAttemptPolicy(t *testing.T, mode, scenario string) {
	req := antigravityStreamTestRequest("gemini-2.5-flash")
	if mode == "buffered" {
		req.Model = "claude-sonnet-4-5"
	}
	opts := core.Options{SourceFormat: translator.FormatAntigravity}
	auth := antigravityStreamTestAuth()
	auth.ID = t.Name()
	e := NewAntigravityExecutor(&config.Config{RequestRetry: 1})
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	ctrl := core.NewRequestBodyReleaseController(int64(len(req.Payload)), []byte("{}"))
	rejected := &antigravityCloseSignalBody{Reader: strings.NewReader(`{"error":{"message":"busy"}}`), closed: make(chan struct{})}
	var called []string
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	transport := antigravityStreamRoundTripperFunc(func(r *http.Request) (*http.Response, error) {
		called = append(called, r.URL.Host)
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		if len(called) == 1 {
			if scenario == "release" {
				ctrl.Release()
			}
			if scenario == "cancel" {
				cancel()
				return nil, context.Canceled
			}
			return &http.Response{StatusCode: 429, Header: http.Header{}, Body: rejected}, nil
		}
		select {
		case <-rejected.closed:
		default:
			t.Fatal("fallback started before closing the rejected response")
		}
		body := `{"response":{"candidates":[{"content":{"parts":[{"text":"OK"}]},"finishReason":"STOP"}]}}`
		if mode != "json" {
			body = "data: " + body + "\n\n"
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"X-Final": {"yes"}}, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	ctx = context.WithValue(ctx, "cliproxy.roundtripper", transport)
	ctx = core.WithRequestBodyReleaseController(ctx, ctrl)
	if scenario == "single" {
		ctx = core.WithSingleAttempt(ctx)
	}
	if scenario == "before-start" {
		ctrl.Release()
	}
	var err error
	var header http.Header
	if mode == "stream" {
		var result *core.StreamResult
		result, err = e.ExecuteStream(ctx, auth, req, opts)
		if err == nil {
			header = result.Headers
			for chunk := range result.Chunks {
				if chunk.Err != nil {
					t.Fatal(chunk.Err)
				}
			}
		}
	} else {
		var resp core.Response
		resp, err = e.Execute(ctx, auth, req, opts)
		header = resp.Headers
	}
	if scenario == "fallback" {
		if err != nil || len(called) != 2 || called[0] == called[1] || header.Get("X-Final") != "yes" {
			t.Fatalf("calls=%v, header=%v error=%v", called, header, err)
		}
		if (mode == "stream") != ctrl.Released() {
			t.Fatal("body released at the wrong phase")
		}
		return
	}
	want := 1
	if scenario == "before-start" {
		want = 0
	}
	if len(called) != want || err == nil {
		t.Fatalf("expected %d calls and failure, got %v and %v", want, called, err)
	}
	if scenario == "cancel" {
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("lost cancellation: %v", err)
		}
		return
	}
	if want > 0 {
		select {
		case <-rejected.closed:
		default:
			t.Fatal("terminal rejection leaked the body")
		}
	}
	var status core.StatusError
	wantStatus := 408
	if scenario == "single" {
		wantStatus = 429
	}
	if !errors.As(err, &status) || status.StatusCode() != wantStatus {
		t.Fatalf("error %v, want status %d", err, wantStatus)
	}
}
