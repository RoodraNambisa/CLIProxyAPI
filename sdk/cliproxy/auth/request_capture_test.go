package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	x "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type captureProvider struct {
	ProviderExecutor
	cancel context.CancelCauseFunc
}

func (captureProvider) Identifier() string { return "capture-test" }

func (p captureProvider) Execute(ctx context.Context, a *Auth, req x.Request, opts x.Options) (x.Response, error) {
	w := requestcapture.OpenSend(ctx, "HTTP", nil, []byte("{}"))
	p.cancel(&x.ImageRequestTimeoutError{Limit: time.Second})
	w.Finish(ctx.Err())
	return x.Response{}, ctx.Err()
}
func (p captureProvider) ExecuteStream(ctx context.Context, a *Auth, req x.Request, opts x.Options) (*x.StreamResult, error) {
	w := requestcapture.OpenSend(ctx, "HTTP", nil, []byte("{}"))
	w.Response(200, http.Header{"Content-Type": {"text/event-stream"}})
	out := make(chan x.StreamChunk)
	go func() {
		defer close(out)
		defer w.Finish(nil)
		if req.Model == "model-a" {
			w.Write([]byte("data: {\"type\":\"response.failed\"}\n\n"))
			out <- x.StreamChunk{Err: errors.New("bootstrap failed")}
			return
		}
		w.Write([]byte("data: {\"type\":\"response.completed\"}\n\n"))
		out <- x.StreamChunk{Payload: []byte("{}")}
	}()
	return &x.StreamResult{Chunks: out}, nil
}
func newCaptureAttempt(t *testing.T) (context.Context, *requestcapture.Record, *requestcapture.Session) {
	var b requestcapture.Store
	t.Cleanup(b.Close)
	s, err := b.Start(strings.Repeat("ef", 32), requestcapture.Options{Mode: "continuous"}, config.RequestCapturePolicy{})
	if err != nil {
		t.Fatal(err)
	}
	r := s.Begin(requestcapture.Seed{Method: "POST", Path: "/v1/responses"})
	return requestcapture.WithRecord(t.Context(), r), r, s
}

func TestCaptureStreamFirstChunk(t *testing.T) {
	ctx, r, s := newCaptureAttempt(t)
	m := NewManager(nil, nil, nil)
	executor := captureProvider{}
	auth := &Auth{ID: "capture-test", Index: "a", Provider: executor.Identifier(), Status: StatusActive}
	res, err := m.executeStreamWithModelPool(ctx, ctx, executor, auth, []string{auth.Provider}, auth.Provider, x.Request{Model: "route-model"}, x.Options{}, "route-model", []string{"model-a", "model-b"}, true, OAuthModelAliasResult{}, func() bool { return false })
	if err != nil {
		t.Fatal(err)
	}
	var payload string
	for chunk := range res.Chunks {
		if chunk.Err != nil {
			t.Fatal(chunk.Err)
		}
		payload += string(chunk.Payload)
	}
	if payload != "{}" {
		t.Fatalf("result = %q", payload)
	}
	r.Finish(200, "")
	d, err := s.Detail("1")
	if err != nil {
		t.Fatal(err)
	}
	if len(d.Attempts) != 2 {
		t.Fatal(d)
	}
	if d.Attempts[0].Outcome != "failed" || d.Attempts[1].Outcome != "completed" || d.Record.State != "completed" {
		t.Errorf("bootstrap error then success | first=%s second=%s logical=%s", d.Attempts[0].Outcome, d.Attempts[1].Outcome, d.Record.State)
	}
}
func TestCaptureImageDeadline(t *testing.T) {
	ctx, r, s := newCaptureAttempt(t)
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var dispatch providerDispatch
	_, err := dispatch.unary(ctx, captureProvider{cancel: cancel}, &Auth{Index: "a", Provider: "codex"}, x.Request{Model: "m"}, x.Options{})
	r.Finish(504, "")
	d, errD := s.Detail("1")
	if errD != nil {
		t.Fatal(errD)
	}
	if !x.IsImageRequestTimeout(err) || d.Attempts[0].Outcome != "failed" || d.Attempts[0].Code != "timeout" {
		t.Errorf("image deadline=%v recorded_error=%s recorded_outcome=%s", x.IsImageRequestTimeout(err), d.Attempts[0].Code, d.Attempts[0].Outcome)
	}
}
