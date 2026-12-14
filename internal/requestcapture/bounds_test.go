package requestcapture

import (
	"context"
	"io"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestCaptureResponseAttribution(t *testing.T) {
	for _, order := range [][]string{{"keep", "other"}, {"other", "keep"}} {
		s := sessionFor(t, Options{Mode: "continuous", Parts: []string{"client.response.body", "upstream.response.body"}, Filters: Filters{Credentials: []string{"keep"}}})
		r := s.Begin(seedFor("retry"))
		ctx := WithRecord(context.Background(), r)
		first, d := WithAttempt(ctx, order[0], "test", "m")
		x := OpenSend(first, "HTTP", jsonH, nil)
		r.ClientStart(jsonH, 200)
		r.ClientWrite([]byte("\n"))
		x.Response(503, jsonH)
		x.Finish(nil)
		d.End(nil)
		next, d2 := WithAttempt(ctx, order[1], "test", "m")
		y := OpenSend(next, "HTTP", jsonH, nil)
		y.Response(200, jsonH)
		b := []byte("{\"result\":\"" + order[1] + "\"}")
		y.Write(b)
		y.Finish(nil)
		d2.End(nil)
		r.ClientWrite(b)
		r.Finish(200, "")
		dt := settled(t, s, r.id)
		got := "<missing>"
		for _, p := range dt.Parts {
			if p.Kind == "client.response.body" {
				got = readPart(t, s, r.id, p, 128)
			}
		}
		if (order[1] == "keep" && !strings.Contains(got, "keep")) || strings.Contains(got, "other") || order[1] == "other" && !dt.Record.Truncated {
			t.Errorf("attempts=%v client=%q gap=%v", order, got, dt.Record.Truncated)
		}
	}
}

func TestCaptureResponseBoundary(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		eof        bool
	}{
		{"unfinished", "data: partial", true},
		{"open-with-event", "data: one\n\n", false},
		{"valid-terminal", "data: [DONE]\n\n", false},
		{"empty-close", "", false},
	} {
		s := sessionFor(t, Options{Mode: "continuous", Parts: []string{"upstream.response.body"}, StreamEvents: true})
		r := s.Begin(seedFor("stream"))
		ctx, d := WithAttempt(WithRecord(t.Context(), r), "a", "test", "m")
		req, _ := http.NewRequestWithContext(ctx, "POST", "https://example.invalid/v1/responses", nil)
		client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{Body: io.NopCloser(strings.NewReader(tc.body)), Header: sseH, StatusCode: 200, ContentLength: -1, Request: req}, nil
		})}
		res, err := TrackHTTP(client, req, nil).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if tc.eof {
			_, _ = io.ReadAll(res.Body)
		} else if tc.body != "" {
			_, _ = io.ReadFull(res.Body, make([]byte, len(tc.body)))
		}
		_ = res.Body.Close()
		d.End(nil)
		r.Finish(200, "")
		dt := settled(t, s, r.id)
		if (tc.name == "valid-terminal") != (dt.Attempts[0].Outcome == "completed") || (tc.name != "valid-terminal") != dt.Record.Truncated || tc.name == "unfinished" && len(dt.Events) != 0 {
			t.Errorf("%s outcome=%s retained=%q gap=%v events=%d", tc.name, dt.Attempts[0].Outcome, readPart(t, s, r.id, dt.Parts[0], 256), dt.Record.Truncated, len(dt.Events))
		}
	}
}

func TestCaptureExpansion(t *testing.T) {
	s := sessionFor(t, Options{Mode: "continuous", Parts: []string{"client.request.body"}, Limits: Limits{RecordKiB: 1}})
	raw := []byte("{\"key\":0}" + strings.Repeat(" ", 1015))
	r := s.Begin(seedFor("expand"))
	r.ClientRequest(jsonH, raw)
	r.Finish(200, "")
	dt := settled(t, s, r.id)
	if dt.Record.Bytes > 1024 || !dt.Record.Truncated {
		t.Errorf("limit=1024 input=%d output=%d gap=%v", len(raw), len(readPart(t, s, r.id, dt.Parts[0], 128)), dt.Record.Truncated)
	}
}

func TestCaptureControlOutcome(t *testing.T) {
	s := sessionFor(t, Options{Mode: "continuous", Parts: []string{"upstream.response.body"}, StreamEvents: true})
	seed := seedFor("control")
	seed.Protocol = "WS"
	r := s.Begin(seed)
	ctx, d := WithAttempt(WithRecord(t.Context(), r), "alpha", "test", "m")
	main := OpenSend(ctx, "WS", nil, []byte("{}"))
	main.Response(101, nil)
	d.End(nil)
	control := OpenControl(ctx, []byte("{}"))
	control.Response(101, nil)
	control.Finish(nil)
	main.Terminal("failed")
	main.Finish(nil)
	r.Terminal("failed")
	r.Finish(101, "")
	dt := settled(t, s, r.id)
	if dt.Attempts[0].Outcome != "failed" || !dt.Attempts[1].Control || dt.Attempts[1].Outcome != "completed" || dt.Record.State != "failed" {
		t.Errorf("main=%s control=%s logical=%s", dt.Attempts[0].Outcome, dt.Attempts[1].Outcome, dt.Record.State)
	}
}

func pauseCaptureWorkers(t *testing.T, s *Session) func() {
	var blocked [2]*Record
	for i := range blocked {
		b := &Record{s: s}
		b.mu.Lock()
		blocked[i] = b
		s.jobs <- &part{r: b}
	}
	for end := time.Now().Add(time.Second); len(s.jobs) != 0; {
		if time.Now().After(end) {
			t.Fatal("failed to simulate busy workers")
		}
		runtime.Gosched()
	}
	return func() {
		for _, r := range blocked {
			r.mu.Unlock()
		}
	}
}

func TestCaptureStopRelease(t *testing.T) {
	for _, logOnly := range []bool{true, false} {
		s := sessionFor(t, Options{Mode: "continuous", Parts: []string{"client.request.body"}})
		unblock := pauseCaptureWorkers(t, s)
		r := s.Begin(seedFor("stopped"))
		ctrl := executor.NewRequestBodyReleaseControllerWithMode(42, nil, logOnly)
		r.BindRelease(ctrl)
		r.ClientRequest(jsonH, []byte("{\"input\":\"synthetic\"}"))
		s.Stop()
		ctrl.Release()
		r.mu.Lock()
		pending := r.clientIn.head != nil
		r.mu.Unlock()
		unblock()
		dt := settled(t, s, r.id)
		if pending || dt.Parts[0].Retained != 0 || dt.Record.State != "stopped" {
			t.Errorf("logOnly=%t pending after release=%v retained=%d state=%s part reason=%q", logOnly, pending, dt.Parts[0].Retained, dt.Record.State, dt.Parts[0].Reason)
		}
	}
}

func TestCaptureQueueSaturation(t *testing.T) {
	s := sessionFor(t, Options{Mode: "continuous", Parts: []string{"client.response.body", "client.request.body"}, StreamEvents: true, Limits: Limits{MemoryMiB: 16}})
	unblock := pauseCaptureWorkers(t, s)
	r := s.Begin(seedFor("events"))
	r.ClientStart(sseH, 200)
	frame := []byte("data: " + strings.Repeat("z ", 2048) + "\n\n")
	for range 2100 {
		r.ClientWrite(frame)
	}
	n := 0
	for p := r.clientOut.head; p != nil; p = p.next {
		n++
	}
	pre := s.Info(testKey)
	next := s.Begin(seedFor("other"))
	next.ClientRequest(jsonH, []byte("{\"item\":\""+strings.Repeat("x ", 2048)+"\"}"))
	d, _ := s.Detail(next.id)
	if n > 1024 || pre.Retained > 8<<20 || r.clientOut.info.Reason != "queue_full" || d.Record.Reason != "" {
		t.Errorf("jobs=%d packets=%d raw=%d charged=%d statusFirst=%s next_summary=%v next_reason=%s", len(s.jobs), n, n*len(frame), pre.Retained, r.clientOut.info.Reason, d.Record.ID, d.Record.Reason)
	}
	s.Clear()
	unblock()
}

func TestCaptureClearJobs(t *testing.T) {
	s := sessionFor(t, Options{Mode: "continuous", Parts: []string{"client.request.body"}, Limits: Limits{MemoryMiB: 8}})
	unblock := pauseCaptureWorkers(t, s)
	defer unblock()
	for range cap(s.jobs) {
		r := s.Begin(seedFor("queued"))
		r.ClientRequest(jsonH, []byte("{}"))
	}
	s.Clear()
	used := s.Info(testKey).Retained
	before := len(s.jobs)
	r := s.Begin(seedFor("new"))
	r.ClientRequest(jsonH, []byte("{}"))
	d, _ := s.Detail(r.id)
	if before != 0 || used != 0 || d.Parts[0].Reason != "" {
		t.Errorf("post-clear jobs=%d of %d budget=%d next=%s", before, cap(s.jobs), used, d.Parts[0].Reason)
	}
}

func TestCaptureControlRetryFilter(t *testing.T) {
	s := sessionFor(t, Options{Mode: "continuous", Filters: Filters{Outcome: "retried"}})
	r := s.Begin(seedFor("turn"))
	ctx, d := WithAttempt(WithRecord(t.Context(), r), "a", "test", "m")
	main := OpenSend(ctx, "WS", nil, []byte("{}"))
	main.Response(101, nil)
	d.End(nil)
	ctrl := OpenControl(ctx, []byte("{}"))
	ctrl.Response(101, nil)
	ctrl.Finish(nil)
	main.Finish(nil)
	r.Finish(101, "")
	v, _ := s.List(Query{})
	if v.Total != 0 {
		t.Errorf("successful primary + control, no retries: retried list rows=%d", v.Total)
	}
}

func TestCaptureWSRecordAllowance(t *testing.T) {
	s := sessionFor(t, Options{Mode: "continuous", Parts: []string{"client.response.body"}, Limits: Limits{RecordKiB: 1}, StreamEvents: true})
	seed := seedFor("ws")
	seed.Protocol = "WS"
	r := s.Begin(seed)
	r.ClientStart(nil, 101)
	for range 512 {
		r.ClientWrite([]byte("{}"))
	}
	r.Finish(101, "")
	dt := settled(t, s, r.id)
	if dt.Parts[0].Retained > 1024 || !dt.Record.Truncated {
		t.Errorf("record limit=1024 observed=%d retained=%d gap=%v", dt.Parts[0].Observed, dt.Parts[0].Retained, dt.Record.Truncated)
	}
}

func TestCaptureReaderRevocation(t *testing.T) {
	s := sessionFor(t, Options{Mode: "continuous"})
	for range 4 {
		ctx, release, err := s.BeginRead()
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		defer func() {
			if ctx.Err() == nil {
				t.Error("read survived clear")
			}
		}()
	}
	if _, _, err := s.BeginRead(); err != ErrBusy {
		t.Fatal(err)
	}
	s.Clear()
	ctx, release, err := s.BeginRead()
	if err != nil || ctx.Err() != nil {
		t.Fatal("old reads blocked fresh content")
	}
	release()
}

func TestCaptureOneMiBWorkspace(t *testing.T) {
	s := sessionFor(t, Options{Mode: "continuous", Parts: []string{"client.request.body"}, Limits: Limits{MemoryMiB: 1}})
	r := s.Begin(seedFor("heavy"))
	r.ClientRequest(jsonH, []byte("["+strings.Repeat(`{"key":"0123456789"},`, 20999)+`{"key":"0123456789"}]`))
	r.Finish(200, "")
	d := settled(t, s, r.id)
	if !d.Record.Truncated || d.Record.Bytes != 0 || s.Info(testKey).Retained > 1<<20 {
		t.Fatal(d.Record)
	}
}

func TestCaptureAggregatedResponseChecksEveryContributor(t *testing.T) {
	for _, first := range []string{"match", "foreign"} {
		s := sessionFor(t, Options{Parts: allParts, Filters: Filters{Credentials: []string{"match"}}})
		r := s.Begin(seedFor("composite"))
		ctx := WithRecord(t.Context(), r)
		for _, index := range []string{first, "match"} {
			_, attempt := WithAttempt(ctx, index, "codex", "m")
			attempt.End(nil)
			r.IncludeResult()
		}
		r.ClientStart(jsonH, 200)
		r.ClientWrite([]byte(`{"data":[{"revised_prompt":"picture one"},{"revised_prompt":"picture two"}]}`))
		r.Finish(200, "")
		d := settled(t, s, r.id)
		if first == "foreign" {
			if !d.Record.Truncated || d.Record.Reason != "other_attempt" || len(d.Parts) != 1 || d.Parts[0].Retained != 0 {
				t.Fatalf("mixed response: %+v", d)
			}
		} else if d.Record.Truncated || len(d.Parts) != 2 || d.Parts[1].Retained == 0 {
			t.Fatalf("matched response: %+v", d)
		}
	}
}

func TestCaptureReadPagesChargeAndRelease(t *testing.T) {
	s := sessionFor(t, Options{Mode: "continuous", Limits: Limits{MemoryMiB: 1}, Parts: []string{"client.request.body"}})
	r := s.Begin(seedFor("page-budget"))
	r.ClientRequest(jsonH, []byte(`{"text":"`+strings.Repeat("page_text ", 20000)+`"}`))
	r.Finish(200, "")
	d := settled(t, s, r.id)
	initial := s.store.budget.Load()
	if d.Record.Truncated {
		t.Fatal(d.Record)
	}
	var pages []Page
	for range 4 {
		p, err := s.Read(r.id, d.Parts[0].ID, 0, maxPage)
		if err != nil && err != ErrBusy {
			t.Fatal(err)
		}
		if err == nil {
			if len(p.Text) == 0 || p.Next == 0 {
				t.Fatal("expected limited page")
			}
			pages = append(pages, p)
		}
	}
	if v := s.store.budget.Load(); v <= initial || v > s.limit || len(pages) == 0 {
		t.Fatal(initial, v)
	}
	for i := range pages {
		pages[i].Release()
		pages[i].Release()
	}
	if v := s.store.budget.Load(); v != initial {
		t.Errorf("initial=%d after=%d", initial, v)
	}
	if len(readPart(t, s, r.id, d.Parts[0], maxPage)) != int(d.Parts[0].Retained) {
		t.Fatal("read back length")
	}
}

func TestCaptureWireModel(t *testing.T) {
	for _, tc := range []struct {
		route, wire, want string
		matched           bool
	}{
		{"model(high)", "", "model", true},
		{"alias", "model", "model", true},
		{"alias", "model", "alias", false},
		{"model(high)", "", "model(high)", false},
	} {
		s := sessionFor(t, Options{Parts: allParts, Filters: Filters{UpstreamModels: []string{tc.want}}})
		r := s.Begin(seedFor("model"))
		ctx, d := WithAttempt(WithRecord(t.Context(), r), "alpha", "codex", tc.route)
		if tc.wire != "" {
			ObserveModel(ctx, []byte(`{"model":"`+tc.wire+`"}`))
		}
		w := OpenSend(ctx, "HTTP", jsonH, []byte("{}"))
		w.Response(200, jsonH)
		w.Finish(nil)
		d.End(nil)
		r.Finish(200, "")
		got, err := s.Detail(r.id)
		if !tc.matched {
			if err != ErrGone {
				t.Fatal("wrong model matched", tc, got)
			}
			continue
		}
		if err != nil || len(got.Attempts) != 1 || got.Attempts[0].Model != tc.want || got.Record.Model != "client" {
			t.Fatal(tc, got, err)
		}
	}
}

func TestCaptureSSETerminalWithoutEventStorage(t *testing.T) {
	for _, tc := range []struct{ raw, want string }{
		{"data: [DONE]\r\n\r\n", "completed"},
		{"event: response.completed\n" + "data: " + strings.Repeat("x", 8192) + "\n\n", "completed"},
		{"event: response.failed\n" + "data: {}\n\n", "failed"},
		{"data: {\"delta\":\"[DONE]\"}\n\n", "incomplete"},
	} {
		s := sessionFor(t, Options{Parts: []string{"upstream.response.body"}, StreamEvents: false})
		r := s.Begin(seedFor("no-events"))
		ctx, d := WithAttempt(WithRecord(t.Context(), r), "alpha", "test", "m")
		send := OpenSend(ctx, "HTTP", nil, nil)
		send.Response(200, sseH)
		b := &observedBody{ReadCloser: io.NopCloser(strings.NewReader(tc.raw)), w: send, expected: -1}
		for range len(tc.raw) {
			if _, err := io.ReadFull(b, make([]byte, 1)); err != nil {
				t.Fatal(err)
			}
		}
		_ = b.Close()
		d.End(nil)
		r.Finish(200, "")
		dt := settled(t, s, r.id)
		if len(dt.Events) != 0 || dt.Parts[0].Retained != 0 || dt.Parts[0].Reason != "events_disabled" || dt.Attempts[0].Outcome != tc.want || send.output.raw != nil {
			t.Fatalf("wanted %q without payload: %+v", tc.want, dt)
		}
	}
}

func TestCaptureImageBatchFiltering(t *testing.T) {
	for _, retry := range []bool{false, true} {
		s := sessionFor(t, Options{Mode: "continuous", Parts: allParts, Filters: Filters{Outcome: "retried", Credentials: []string{"selected"}}})
		r := s.Begin(seedFor("batch"))
		ctx := WithRecord(t.Context(), r)
		sub := ImageCall(ctx, true)
		_, first := WithAttempt(sub, "foreign", "test", "m")
		_, second := WithAttempt(ImageCall(ctx, true), "selected", "test", "m")
		second.End(nil)
		first.End(nil)
		if retry {
			_, extra := WithAttempt(sub, "selected", "test", "m")
			extra.End(nil)
		}
		r.ClientStart(jsonH, 200)
		r.ClientWrite([]byte(`{"result":"non-separable"}`))
		r.Finish(200, "")
		d, err := s.Detail(r.id)
		if !retry {
			if err != ErrGone {
				t.Fatal("two independent images counted as a retry", d)
			}
		} else if err != nil || !d.Record.Truncated || d.Record.Bytes != 0 || d.Record.Reason != "other_attempt" {
			t.Fatal("unsafe combined output", d, err)
		}
	}
}

func TestCaptureKnownUploadOnlyReservesOnRead(t *testing.T) {
	for _, tc := range []struct {
		n      int64
		record int
		reason string
	}{
		{(1 << 20) + 1, 0, ""},
		{maxDocument + 1, 0, "too_large"},
		{1 << 20, 4, "record_limit"},
		{maxDocument, 0, "memory_limit"},
	} {
		s := sessionFor(t, Options{Mode: "continuous", Parts: []string{"upstream.request.body"}, Limits: Limits{MemoryMiB: 16, RecordKiB: tc.record}})
		r := s.Begin(seedFor("upload"))
		ctx, d := WithAttempt(WithRecord(t.Context(), r), "demo", "example", "model")
		send := OpenSend(ctx, "HTTP", jsonH, nil)
		p := send.input
		before := s.Info("").Retained
		if cap(p.raw) != 0 {
			t.Fatal("reserved an unread payload")
		}
		send.requestChunk([]byte("{"), tc.n)
		want := tc.n
		if tc.reason != "" {
			want = 0
		}
		if int64(cap(p.raw)) != want || p.info.Reason != tc.reason || p.info.Observed != 1 {
			t.Fatalf("upload %d retained=%d reason=%q", tc.n, cap(p.raw), p.info.Reason)
		}
		send.requestEnd(false)
		if used := s.Info("").Retained; used != before {
			t.Fatal("aborted upload retained memory", before, used)
		}
		send.Finish(context.Canceled)
		d.End(context.Canceled)
		r.Finish(499, "cancelled")
	}
}
