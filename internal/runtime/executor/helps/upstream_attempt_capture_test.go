package helps

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type captureRoundTrip func(req *http.Request) (*http.Response, error)

func (rt captureRoundTrip) RoundTrip(req *http.Request) (*http.Response, error) { return rt(req) }
func TestCaptureDelayedClose(t *testing.T) {
	var b requestcapture.Store
	defer b.Close()
	s, err := b.Start(strings.Repeat("ef", 32), requestcapture.Options{Mode: "continuous", Parts: []string{"upstream.request.body"}}, config.RequestCapturePolicy{})
	if err != nil {
		t.Fatal(err)
	}
	r := s.Begin(requestcapture.Seed{Method: "POST", Path: "/v1/responses"})
	ctx, d := requestcapture.WithAttempt(requestcapture.WithRecord(t.Context(), r), "a", "codex", "m")
	req, _ := http.NewRequestWithContext(ctx, "POST", "https://example.invalid/v1/responses", strings.NewReader("{\"input\":1}"))
	req.Header.Set("Content-Type", "application/json")
	var closer io.Closer
	client := &http.Client{Transport: captureRoundTrip(func(q *http.Request) (*http.Response, error) {
		closer = q.Body
		sent := make([]byte, q.ContentLength)
		if _, e := io.ReadFull(q.Body, sent); e != nil {
			return nil, e
		}
		return &http.Response{Body: http.NoBody, StatusCode: 200, Header: http.Header{}, Request: q}, nil
	})}
	resp, err := DoUpstreamHTTPRequest(client, req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	d.End(nil)
	r.Finish(200, "")
	_ = closer.Close()
	detail, err := s.Detail("1")
	if err != nil {
		t.Fatal(err)
	}
	for until := time.Now().Add(time.Second); detail.Record.Processing && time.Now().Before(until); {
		time.Sleep(time.Millisecond)
		detail, _ = s.Detail("1")
	}
	p := detail.Parts[0]
	if p.Observed != req.ContentLength || p.Retained != req.ContentLength || p.Truncated {
		t.Errorf("delayed request close: content_length=%d observed=%d retained=%d gap=%q", req.ContentLength, p.Observed, p.Retained, p.Reason)
	}
}

type cancelProbeTransport struct {
	got     chan *http.Request
	matched bool
}

func (tr *cancelProbeTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	_ = r.Body.Close()
	select {
	case cancelled := <-tr.got:
		tr.matched = cancelled == r
		if tr.matched {
			return nil, context.Canceled
		}
		return nil, io.ErrUnexpectedEOF
	case <-time.After(time.Second):
		return nil, io.ErrNoProgress
	}
}
func (tr *cancelProbeTransport) CancelRequest(r *http.Request) { tr.got <- r }
func TestCaptureLegacyCancel(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		var b requestcapture.Store
		defer b.Close()
		ctx := t.Context()
		if enabled {
			s, err := b.Start(strings.Repeat("fc", 32), requestcapture.Options{Mode: "continuous", Parts: []string{"upstream.request.body"}}, config.RequestCapturePolicy{})
			if err != nil {
				t.Fatal(err)
			}
			r := s.Begin(requestcapture.Seed{Path: "/v1/responses", Method: "POST"})
			ctx, _ = requestcapture.WithAttempt(requestcapture.WithRecord(ctx, r), "a", "test", "m")
		}
		req, _ := http.NewRequestWithContext(ctx, "POST", "https://example.invalid/v1/responses", strings.NewReader("{}"))
		rt := &cancelProbeTransport{got: make(chan *http.Request, 1)}
		cl := &http.Client{Timeout: 10 * time.Millisecond, Transport: rt}
		_, err := DoUpstreamHTTPRequest(cl, req)
		if err == nil || strings.Contains(err.Error(), io.ErrNoProgress.Error()) {
			t.Fatal("cancel hook not invoked")
		}
		if !rt.matched {
			t.Errorf("capture=%v cancel request pointer match=%t", enabled, rt.matched)
		}
	}
}

func TestCaptureCodexCompressionFallback(t *testing.T) {
	var store requestcapture.Store
	defer store.Close()
	session, err := store.Start(strings.Repeat("ac", 32), requestcapture.Options{
		Filters: requestcapture.Filters{Outcome: "retried", UpstreamModels: []string{"routed"}},
		Parts:   []string{"upstream.request.body", "upstream.response.body"},
	}, config.RequestCapturePolicy{})
	if err != nil {
		t.Fatal(err)
	}
	r := session.Begin(requestcapture.Seed{Method: "POST", Path: "/v1/responses/compact", Model: "alias"})
	ctx, dispatch := requestcapture.WithAttempt(requestcapture.WithRecord(t.Context(), r), "index", "codex", "routed(high)")
	raw := `{"model":"routed","input":"` + strings.Repeat("sample ", 1024) + `","metadata":{"api_key":"synthetic-marker"}}`
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, config.DefaultCodexBaseURL+"/responses/compact", strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	calls := 0
	client := &http.Client{Transport: captureRoundTrip(func(req *http.Request) (*http.Response, error) {
		calls++
		body, err := io.ReadAll(req.Body)
		_ = req.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		code, result := 200, `{"ok":true}`
		if calls == 1 {
			if req.Header.Get("Content-Encoding") != "zstd" || len(body) >= len(raw) {
				t.Fatal("compression lost")
			}
			code, result = 400, `{"error":{"message":"Content-Encoding zstd is not supported"}}`
		} else if calls != 2 || string(body) != raw || req.Header.Get("Content-Encoding") != "" {
			t.Fatal("unexpected replay")
		}
		return &http.Response{Body: io.NopCloser(strings.NewReader(result)), Header: http.Header{"Content-Type": {"application/json"}}, StatusCode: code, Request: req}, nil
	})}
	resp, err := DoCodexHTTPRequest(client, req, []byte(raw), &coreauth.Auth{Provider: "codex"}, &config.Config{Codex: config.CodexConfig{UpstreamRequestCompression: "zstd"}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	dispatch.End(err)
	r.Finish(resp.StatusCode, "")
	if err != nil || string(got) != `{"ok":true}` || calls != 2 {
		t.Fatal("unexpected compact result", err, calls)
	}
	until := time.Now().Add(2 * time.Second)
	for {
		d, err := session.Detail("1")
		if err != nil {
			t.Fatal(err)
		}
		if d.Record.Processing && time.Now().Before(until) {
			time.Sleep(time.Millisecond)
			continue
		}
		if d.Record.Processing || d.Record.Attempts != 1 || d.Record.Sends != 2 || len(d.Attempts) != 2 || d.Attempts[0].Status != 400 || d.Attempts[1].Status != 200 || d.Record.Truncated || len(d.Parts) != 4 {
			t.Fatalf("capture: %+v", d)
		}
		for _, p := range d.Parts {
			page, err := session.Read("1", p.ID, 0, 64<<10)
			defer page.Release()
			if err != nil || page.Text == "" || strings.Contains(page.Text, "synthetic-marker") {
				t.Fatal("unexpected part", p, err)
			}
			if p.Kind == "upstream.request.body" && (p.Observed != int64(len(raw)) || !strings.Contains(page.Text, `"model":"routed"`)) {
				t.Fatal("missing logical payload", p)
			}
		}
		break
	}
}
