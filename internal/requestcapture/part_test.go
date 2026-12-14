package requestcapture

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func readPart(t testing.TB, s *Session, id string, p Part, limit int) string {
	t.Helper()
	var dst strings.Builder
	for pos := int64(0); ; {
		v, err := s.Read(id, p.ID, pos, limit)
		if err != nil || !utf8.ValidString(v.Text) || len(v.Text) > limit {
			t.Fatalf("invalid page %d: %v", pos, err)
		}
		dst.WriteString(v.Text)
		v.Release()
		if v.Next == 0 {
			break
		}
		if v.Next <= pos || v.Next != int64(dst.Len()) {
			t.Fatal("offset mismatch")
		}
		pos = v.Next
	}
	if int64(dst.Len()) != p.Retained {
		t.Fatalf("short part %d != %d", dst.Len(), p.Retained)
	}
	return dst.String()
}

func TestStreamFragmentsAndPages(t *testing.T) {
	s := sessionFor(t, Options{Mode: "continuous", Parts: []string{"client.response.body"}, StreamEvents: true})
	for _, newline := range []string{"\n", "\r\n", "\r"} {
		r := s.Begin(seedFor("abcdefgh"))
		r.ClientStart(sseH, 200)
		raw := strings.ReplaceAll(": hello\n\nevent: response.delta\ndata: {\"type\":\"response.delta\",\ndata: \"token\":\"presence-hidden\",\"delta\":\"字测试\"}\n\ndata: [DONE]\n\n", "\n", newline)
		for i := range len(raw) {
			r.ClientWrite([]byte{raw[i]})
		}
		r.Finish(200, "")
		d := settled(t, s, r.id)
		if len(d.Events) != 3 || len(d.Parts) != 1 || d.Record.Truncated {
			t.Fatalf("bad events for %q: %+v", newline, d)
		}
		p := d.Parts[0]
		text := readPart(t, s, r.id, p, 5)
		if strings.Contains(text, "presence-hidden") || !strings.Contains(text, "字测试") || p.Observed != int64(len(raw)) {
			t.Fatalf("event mismatch: %q %+v", text, p)
		}
		for _, e := range d.Events {
			if e.Offset < 0 || int(e.Offset)+e.Bytes > len(text) {
				t.Fatal(e)
			}
		}
		bad := int64(strings.Index(text, "字") + 1)
		if _, err := s.Read(r.id, p.ID, bad, 64); err != ErrInvalid {
			t.Fatal("invalid UTF-8 offset allowed")
		}
	}
}

func TestLongStreamBoundedEvents(t *testing.T) {
	s := sessionFor(t, Options{Parts: []string{"client.response.body"}, StreamEvents: true})
	r := s.Begin(seedFor("long"))
	r.ClientStart(sseH, 200)
	b := []byte("data: {\"type\":\"response.delta\",\"delta\":\"x\"}\n\n")
	for range 10000 {
		r.ClientWrite(b)
	}
	r.ClientWrite([]byte("data: [DONE]\n\n"))
	r.Finish(200, "")
	d := settled(t, s, r.id)
	if len(d.Events) != maxEvents || d.Events[0].Seq != 1 || d.Events[len(d.Events)-1].Seq != 10001 || d.Record.Truncated {
		t.Fatalf("event retention: %d %+v", len(d.Events), d.Record)
	}
	if n := len(readPart(t, s, r.id, d.Parts[0], 65536)); n != len(b)*10000+14 {
		t.Fatalf("truncated stream %d", n)
	}
}

func TestRecordBudgetDoesNotExposePartialMessage(t *testing.T) {
	for _, kind := range []string{"memory", "record", "queue"} {
		t.Run(kind, func(t *testing.T) {
			limits := Limits{MemoryMiB: 1}
			if kind == "record" {
				limits.RecordKiB = 1
			}
			s := sessionFor(t, Options{Parts: []string{"client.request.body", "client.response.body"}, Limits: limits})
			if kind == "queue" {
				// Simulate saturated workers without changing consumer state.
				for range 2 {
					blocker := &Record{s: s}
					blocker.mu.Lock()
					defer blocker.mu.Unlock()
					s.jobs <- &part{r: blocker}
				}
				for len(s.jobs) > 0 {
					time.Sleep(time.Millisecond)
				}
				for range cap(s.jobs) {
					s.jobs <- &part{r: &Record{s: s, dead: true}}
				}
			}
			r := s.Begin(seedFor(kind))
			size := 1 << 20
			if kind == "record" {
				size = 1536
			}
			if kind == "queue" {
				size = 200
			}
			raw := []byte(`{"secret":"never-show","input":"` + strings.Repeat("x", size) + `"}`)
			r.ClientRequest(jsonH, raw)
			r.Finish(200, "")
			d := settled(t, s, r.id)
			p := d.Parts[0]
			if p.Reason == "" || p.Observed != int64(len(raw)) || p.Retained != 0 || !d.Record.Truncated || s.Info(testKey).Retained > 1<<20 {
				t.Fatalf("visible unverified message: %+v", d)
			}
			if readPart(t, s, r.id, p, 100) != "" {
				t.Fatal("partial bytes were published")
			}
		})
	}
}

func TestLargeRequestUsesSharedBudget(t *testing.T) {
	s := sessionFor(t, Options{Parts: []string{"client.request.body"}})
	r := s.Begin(seedFor("big"))
	src := []byte(`{"model":"visible","image":"data:image/png;base64,` + strings.Repeat("A", 4<<20) + `","service_tier":"priority"}`)
	r.ClientRequest(jsonH, src)
	clear(src)
	r.Finish(200, "")
	d := settled(t, s, r.id)
	if d.Record.Truncated || d.Record.Bytes >= 1024 || d.Parts[0].Observed < 4<<20 {
		t.Fatal(d)
	}
	got := readPart(t, s, r.id, d.Parts[0], 256)
	if !strings.Contains(got, "priority") || strings.Contains(got, "base64") {
		t.Fatal("media masking failed")
	}
}

func TestCredentialFilterIsolatesAttempts(t *testing.T) {
	s := sessionFor(t, Options{Mode: "continuous", Filters: Filters{Credentials: []string{"keep"}}, Parts: allParts})
	r := s.Begin(seedFor("logical"))
	r.ClientRequest(jsonH, []byte(`{"model":"client"}`))
	for i, index := range []string{"skip", "keep", "skip"} {
		ctx, d := WithAttempt(WithRecord(t.Context(), r), index, "codex", "out")
		payload := []byte(fmt.Sprintf(`{"actor":%q}`, index))
		send := OpenSend(ctx, "HTTP", jsonH, payload)
		send.Response([]int{503, 502, 200}[i], jsonH)
		send.Write(payload)
		send.Finish(nil)
		d.End(nil)
	}
	r.ClientStart(jsonH, 200)
	r.ClientWrite([]byte(`{"actor":"skip"}`))
	r.Finish(200, "")
	d := settled(t, s, r.id)
	if len(d.Attempts) != 3 || d.Record.Sends != 3 || d.Record.Attempts != 3 || d.Attempts[1].AuthIndex != "keep" || d.Attempts[0].AuthIndex != "" || d.Attempts[2].AuthIndex != "" || d.Record.State != "completed" {
		t.Fatal(d)
	}
	for _, p := range d.Parts {
		if p.Send != 0 && p.Send != 2 || strings.Contains(readPart(t, s, r.id, p, 256), "skip") {
			t.Fatal("other attempt exposed", p)
		}
	}
}

type ctrlStub struct {
	f       func([]byte)
	removed bool
}

func (c *ctrlStub) RegisterReleaseCallback(f func([]byte)) func() {
	c.f = f
	return func() { c.removed = true }
}

func TestReleaseRetainsCleanCopyAndRevokesPending(t *testing.T) {
	s := sessionFor(t, Options{Mode: "continuous", Parts: allParts})
	r := s.Begin(seedFor("release"))
	first, next := new(ctrlStub), new(ctrlStub)
	r.BindRelease(first)
	r.BindRelease(next)
	if !first.removed {
		t.Fatal("old callback still attached")
	}
	first.f(nil)
	r.ClientRequest(jsonH, []byte(`{"input":"approved"}`))
	before := settled(t, s, r.id)
	if before.Parts[1].Retained == 0 {
		t.Fatal("old controller changed capture")
	}
	ctx, d := WithAttempt(WithRecord(t.Context(), r), "a", "test", "m")
	w := OpenSend(ctx, "HTTP", jsonH, nil)
	w.RequestWrite([]byte(`{"input":"unreleased`))
	next.f(nil)
	w.RequestWrite([]byte(`"}`))
	w.requestEnd(true)
	w.Response(200, jsonH)
	w.Write([]byte(`{"output":"ok"}`))
	w.Finish(nil)
	d.End(nil)
	r.Finish(200, "")
	after := settled(t, s, r.id)
	if !next.removed || after.Parts[3].Reason != "released" || after.Parts[3].Retained != 0 || after.Parts[1].Retained == 0 || after.Parts[5].Retained == 0 {
		t.Fatal(after)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type observedCloser struct {
	io.Reader
	closed int
}

func (c *observedCloser) Close() error { c.closed++; return nil }

func TestTransportResendAndDispatch(t *testing.T) {
	s := sessionFor(t, Options{Parts: allParts, StreamEvents: true})
	r := s.Begin(seedFor("compressed"))
	ctx, d := WithAttempt(WithRecord(t.Context(), r), "alpha", "codex", "m")
	calls := 0
	var src *observedCloser
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls++
		data, err := io.ReadAll(req.Body)
		if err != nil || !bytes.Equal(data, []byte("upstream-wire")) {
			t.Fatal("changed upstream bytes")
		}
		_ = req.Body.Close()
		src = &observedCloser{Reader: bytes.NewBufferString(`{"value":"response"}`)}
		return &http.Response{Body: src, Header: jsonH, StatusCode: []int{415, 200}[calls-1], ContentLength: -1, Request: req}, nil
	})}
	for range 2 {
		req, _ := http.NewRequestWithContext(ctx, "POST", "https://example.invalid/v1/responses", strings.NewReader("upstream-wire"))
		req.Header.Set("Content-Encoding", "zstd")
		req.Header.Set("Content-Type", "application/json")
		view := TrackHTTP(client, req, []byte(`{"model":"logical"}`))
		res, err := view.Do(req)
		if err != nil || src.closed != 0 || src.Reader.(*bytes.Buffer).Len() == 0 {
			t.Fatal("early read or close", err)
		}
		body, _ := io.ReadAll(res.Body)
		_ = res.Body.Close()
		if string(body) != `{"value":"response"}` || src.closed != 1 {
			t.Fatal("response was altered")
		}
	}
	d.End(nil)
	r.Finish(200, "")
	info := settled(t, s, r.id)
	if info.Record.Attempts != 1 || info.Record.Sends != 2 || len(info.Attempts) != 2 || info.Attempts[0].Code != "http_415" || info.Attempts[1].Number != 1 || info.Attempts[1].Send != 2 || info.Attempts[1].Status != 200 {
		t.Fatal(info)
	}
	if !strings.Contains(readPart(t, s, r.id, info.Parts[1], 100), "logical") {
		t.Fatal("missing logical bytes")
	}
}

func TestDisabledFastPath(t *testing.T) {
	b := new(Store)
	ctx := context.Background()
	req, _ := http.NewRequestWithContext(ctx, "POST", "https://example.invalid", nil)
	client := new(http.Client)
	if n := testing.AllocsPerRun(5000, func() {
		if b.Active() != nil || TrackHTTP(client, req, nil) != client {
			panic("modified disabled request")
		}
		c, d := WithAttempt(ctx, "idx", "provider", "model")
		if c != ctx || d != nil || OpenSend(c, "WS", nil, nil) != nil {
			panic("created disabled trace")
		}
		d.End(nil)
	}); n != 0 {
		t.Fatalf("disabled allocated %.2f", n)
	}
}
