package live

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
)

type capturePipeWriter struct {
	*httptest.ResponseRecorder
	conn net.Conn
}

func (w capturePipeWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.conn, bufio.NewReadWriter(bufio.NewReader(w.conn), bufio.NewWriter(w.conn)), nil
}

// The fixture never opens a listener. Both websocket peers use a net.Pipe.
func realtimeCapturePipe(t *testing.T) (*websocket.Conn, *websocket.Conn) {
	t.Helper()
	a, b := net.Pipe()
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	result := make(chan *websocket.Conn, 1)
	go func() {
		dialer := websocket.Dialer{NetDial: func(string, string) (net.Conn, error) { return a, nil }}
		conn, resp, err := dialer.DialContext(t.Context(), "ws://fixture.invalid/realtime", nil)
		if resp != nil {
			closeRealtimeResponse(resp)
		}
		if err != nil {
			t.Error(err)
		}
		result <- conn
	}()
	req, err := http.ReadRequest(bufio.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	upgrader := websocket.Upgrader{}
	conn, err := upgrader.Upgrade(capturePipeWriter{httptest.NewRecorder(), b}, req, nil)
	if err != nil {
		t.Fatal(err)
	}
	peer := <-result
	if peer == nil {
		t.Fatal("in-memory upgrade failed")
	}
	return conn, peer
}

func startRealtimeCapture(t *testing.T, store *requestcapture.Store, mode string) *requestcapture.Session {
	t.Helper()
	s, err := store.Start(strings.Repeat("03", 32), requestcapture.Options{
		Mode:    mode,
		Parts:   []string{"client.request.body", "upstream.request.body", "upstream.response.body", "client.response.body"},
		Filters: requestcapture.Filters{Credentials: []string{"index"}, ClientModels: []string{"requested"}, UpstreamModels: []string{"routed"}},
	}, config.RequestCapturePolicy{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestRealtimeCaptureRelay(t *testing.T) {
	store := &requestcapture.Store{}
	t.Cleanup(store.Close)
	s := startRealtimeCapture(t, store, "continuous")
	var capture realtimeCapture
	capture.setup(store, requestcapture.SocketSeed("socket", "/v1/realtime", ""), "requested", "index", "codex", "routed", http.Header{}, http.Header{})
	capture.handshake(&http.Response{StatusCode: http.StatusSwitchingProtocols, Header: http.Header{"X-Request-Id": {"handshake"}}}, nil, nil)
	update := []byte(`{"type":"session.update","session":{}}`)
	capture.current.initialUpdate(update, nil)
	capture.upgraded(http.Header{})
	downstream, client := realtimeCapturePipe(t)
	upstream, provider := realtimeCapturePipe(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- relayWebsockets(ctx, downstream, upstream, 0, &capture)
	}()
	request := []byte(`{"type":"conversation.item.create","text":"hello"}`)
	response := []byte(`{"type":"response.output_text.delta","delta":"world"}`)
	for _, msg := range []struct {
		from, to *websocket.Conn
		body     []byte
	}{{client, provider, request}, {provider, client, response}, {client, provider, request}} {
		if err := msg.from.WriteMessage(websocket.TextMessage, msg.body); err != nil {
			t.Fatal(err)
		}
		kind, received, err := msg.to.ReadMessage()
		if err != nil || kind != websocket.TextMessage || !bytes.Equal(received, msg.body) {
			t.Fatalf("message changed: %v", err)
		}
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("lost relay cancellation: %v", err)
	}
	d, err := s.Detail("1")
	if err != nil || d.Record.State != "cancelled" || d.Record.Turn != 1 || d.Record.Protocol != "Realtime" || len(d.Attempts) != 1 || d.Attempts[0].UpstreamID != "handshake" || d.Attempts[0].Transport != "Realtime" {
		t.Fatalf("bad realtime record: %+v, %v", d, err)
	}
	got := map[string]int64{}
	for _, p := range d.Parts {
		got[p.Kind] += p.Observed
	}
	for direction, n := range map[string]int{
		"client.request.body": 2 * len(request), "upstream.request.body": 2*len(request) + len(update),
		"upstream.response.body": len(response), "client.response.body": len(response),
	} {
		if got[direction] != int64(n) {
			t.Fatalf("%s observed %d, want %d", direction, got[direction], n)
		}
	}
}

func TestRealtimeCaptureSegmentBoundaries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &requestcapture.Store{}
		defer store.Close()
		var capture realtimeCapture
		capture.setup(store, requestcapture.SocketSeed("socket", "/v1/realtime", ""), "requested", "index", "codex", "routed", nil, nil)
		if allocs := testing.AllocsPerRun(100, func() { _ = capture.acquire() }); allocs != 0 {
			t.Fatalf("inactive relay allocated: %v", allocs)
		}
		s := startRealtimeCapture(t, store, "continuous")
		first, pending := capture.acquire(), capture.acquire()
		if first == nil || first != pending {
			t.Fatal("directions started different segments")
		}
		capture.release(first, realtimeCaptureBytes, nil)
		next := capture.acquire()
		if next == nil || next == pending {
			t.Fatal("byte threshold did not rotate at a message boundary")
		}
		capture.release(pending, 64, nil)
		capture.release(next, 10, nil)
		time.Sleep(realtimeCaptureDuration + time.Millisecond)
		synctest.Wait()
		list, err := s.List(requestcapture.Query{})
		if err != nil || list.Total != 2 || list.Items[0].Turn != 2 || list.Items[0].State != "completed" || list.Items[1].State != "completed" {
			t.Fatalf("could not close idle segment: %+v, %v", list, err)
		}
		old := capture.acquire()
		store.Reset()
		replacement := startRealtimeCapture(t, store, "next")
		fresh := capture.acquire()
		if fresh == nil || fresh == old {
			t.Fatal("replacement session inherited a segment")
		}
		capture.release(old, 1, nil)
		capture.release(fresh, 2, nil)
		capture.close(nil)
		d, err := replacement.Detail("1")
		if err != nil || d.Record.Turn != 4 || d.Record.State != "completed" || store.Active() != nil {
			t.Fatalf("late callback changed replacement: %+v, %v", d, err)
		}
	})
}

func TestRealtimeCaptureSetupFailure(t *testing.T) {
	store := &requestcapture.Store{}
	t.Cleanup(store.Close)
	s := startRealtimeCapture(t, store, "continuous")
	var capture realtimeCapture
	capture.setup(store, requestcapture.SocketSeed("socket", "/v1/realtime", ""), "requested", "index", "codex", "routed", nil, nil)
	capture.handshake(&http.Response{StatusCode: http.StatusNotFound}, []byte(`{"error":"upstream"}`), websocket.ErrBadHandshake)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	original := c.Writer
	w := &realtimeSetupWriter{ResponseWriter: original, segment: capture.current}
	w.WriteHeader(http.StatusNotImplemented)
	public := []byte(`{"error":"projected"}`)
	if _, err := w.Write(public); err != nil {
		t.Fatal(err)
	}
	capture.setupFailed(original)
	d, err := s.Detail("1")
	if err != nil || d.Record.State != "failed" || d.Record.Status != http.StatusNotImplemented || len(d.Attempts) != 1 || d.Attempts[0].Status != http.StatusNotFound {
		t.Fatalf("upstream and projected statuses conflated: %+v, %v", d, err)
	}
	if len(d.Parts) != 4 || d.Parts[3].Kind != "client.response.body" || d.Parts[3].Observed != int64(len(public)) {
		t.Fatalf("projected error body missing: %+v", d.Parts)
	}
}

func TestRealtimeCaptureFrameLimit(t *testing.T) {
	store := &requestcapture.Store{}
	t.Cleanup(store.Close)
	s := startRealtimeCapture(t, store, "continuous")
	var capture realtimeCapture
	capture.setup(store, requestcapture.SocketSeed("socket", "/v1/realtime", ""), "requested", "index", "codex", "routed", nil, nil)
	capture.handshake(nil, nil, nil)
	capture.upgraded(nil)
	defer capture.close(nil)
	for _, tc := range []struct {
		kind   int
		reason string
	}{
		{websocket.BinaryMessage, "binary"}, {websocket.TextMessage, "too_large"},
	} {
		input := bytes.Repeat([]byte("media"), 20000)
		seg := capture.acquire()
		if seg == nil || seg.session != s {
			t.Fatal("missing selected realtime segment")
		}
		frame := seg.observe(bytes.NewReader(input), tc.kind, true)
		got, err := io.ReadAll(frame)
		if err != nil || !bytes.Equal(got, input) || frame.body != nil || frame.gap != tc.reason || frame.size != int64(len(input)) {
			t.Fatalf("unbounded or altered relay: %d, %v", frame.size, err)
		}
		frame.complete(seg, true, nil, nil)
		capture.release(seg, frame.size, nil)
	}
}

func TestRealtimeCaptureLastFlushFailure(t *testing.T) {
	store := &requestcapture.Store{}
	t.Cleanup(store.Close)
	s := startRealtimeCapture(t, store, "continuous")
	var capture realtimeCapture
	capture.setup(store, requestcapture.SocketSeed("socket", "/v1/realtime", ""), "requested", "index", "codex", "routed", nil, nil)
	capture.handshake(nil, nil, nil)
	capture.upgraded(nil)
	seg := capture.acquire()
	body := []byte(`{"type":"response.done","response":{"status":"completed"}}`)
	frame := seg.observe(io.MultiReader(bytes.NewReader(body[:10]), bytes.NewReader(body[10:])), websocket.TextMessage, false)
	if _, err := io.Copy(io.Discard, frame); err != nil {
		t.Fatal(err)
	}
	frame.complete(seg, false, nil, io.ErrClosedPipe)
	capture.release(seg, frame.size, io.ErrClosedPipe)
	capture.close(context.Canceled)
	d, err := s.Detail("1")
	if err != nil || d.Record.State != "cancelled" || len(d.Parts) != 4 {
		t.Fatalf("wrong short write result: %+v, %v", d, err)
	}
	if d.Parts[2].Observed != int64(len(body)) || d.Parts[3].Observed != 0 || d.Parts[3].Reason != "short_write" {
		t.Fatalf("final write failure changed source observation: %+v", d.Parts)
	}
}

func TestRealtimeCaptureSkipMediaAndResumeText(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &requestcapture.Store{}
		defer store.Close()
		s := startRealtimeCapture(t, store, "continuous")
		var capture realtimeCapture
		capture.setup(store, requestcapture.SocketSeed("socket", "/v1/realtime", ""), "requested", "index", "codex", "routed", nil, nil)
		capture.handshake(nil, nil, nil)
		capture.upgraded(nil)
		for _, tc := range []struct {
			kind       int
			body, gap  string
			toUpstream bool
		}{
			{websocket.BinaryMessage, `{"type":"binary-fixture"}`, "binary", true},
			{websocket.TextMessage, `{"type":"input_audio_buffer.append","audio":"test-fixture"}`, "audio", true},
			{websocket.TextMessage, `{"type":"response.output_audio.delta","delta":"test-fixture"}`, "audio", false},
			{websocket.TextMessage, `{"type":"response.output_text.delta","delta":"visible"}`, "", false},
		} {
			seg := capture.acquire()
			reader := io.MultiReader(strings.NewReader(tc.body[:8]), strings.NewReader(tc.body[8:]))
			frame := seg.observe(reader, tc.kind, tc.toUpstream)
			if _, err := io.Copy(io.Discard, frame); err != nil {
				t.Fatal(err)
			}
			frame.complete(seg, tc.toUpstream, nil, nil)
			if frame.gap != tc.gap || frame.size != int64(len(tc.body)) {
				t.Fatalf("bad frame metadata: %q, %d", frame.gap, frame.size)
			}
			capture.release(seg, frame.size, nil)
		}
		capture.close(nil)
		synctest.Wait()
		d, err := s.Detail("1")
		if err != nil || len(d.Parts) < 4 {
			t.Fatalf("capture: %+v, %v", d, err)
		}
		for _, part := range d.Parts {
			page, err := s.Read(d.Record.ID, part.ID, 0, 4096)
			defer page.Release()
			if err != nil || strings.Contains(page.Text, "fixture") || strings.HasSuffix(part.Kind, "response.body") && !strings.Contains(page.Text, "visible") {
				t.Fatalf("media retained or later text missing: %+v, %v", part, err)
			}
		}
	})
}

func TestRealtimeCaptureRoutedModel(t *testing.T) {
	store := &requestcapture.Store{}
	t.Cleanup(store.Close)
	s, err := store.Start(strings.Repeat("03", 32), requestcapture.Options{
		Filters: requestcapture.Filters{ClientModels: []string{"voice"}, UpstreamModels: []string{registry.CodexRealtimeModelID}},
	}, config.RequestCapturePolicy{})
	if err != nil {
		t.Fatal(err)
	}
	var capture realtimeCapture
	routed := directRealtimeModel(registry.CodexLiveModelID)
	capture.setup(store, requestcapture.SocketSeed("socket", "/v1/realtime", ""), "voice", "index", "codex", routed, nil, nil)
	capture.handshake(nil, nil, nil)
	capture.upgraded(nil)
	capture.close(nil)
	d, err := s.Detail("1")
	if err != nil || d.Record.Model != "voice" || len(d.Attempts) != 1 || d.Attempts[0].Model != registry.CodexRealtimeModelID {
		t.Fatalf("model filter mismatch: %+v, %v", d, err)
	}
}

func TestCaptureClearOnConnection(t *testing.T) {
	var b requestcapture.Store
	defer b.Close()
	s, err := b.Start(strings.Repeat("ef", 32), requestcapture.Options{Mode: "continuous", Parts: []string{"client.response.body"}}, config.RequestCapturePolicy{})
	if err != nil {
		t.Fatal(err)
	}
	seed := requestcapture.SocketSeed("test", "/v1/realtime", "")
	c := new(realtimeCapture)
	c.setup(&b, seed, "m", "a", "codex", "m", nil, nil)
	c.handshake(nil, nil, nil)
	c.upgraded(nil)
	defer c.close(nil)
	previous := c.current
	s.Clear()
	seg := c.acquire()
	if seg == nil {
		t.Fatal("no segment")
	}
	seg.record.ClientWrite([]byte("{}"))
	c.release(seg, 2, nil)
	v, err := s.List(requestcapture.Query{})
	if err != nil {
		t.Fatal(err)
	}
	if previous == seg || !seg.record.WantsBody(requestcapture.ClientResponse) || s.Info("").Active != 1 || v.Total != 1 {
		t.Errorf("sameSegmentAfterClear=%v wants=%v active=%d rows=%d", previous == seg, seg.record.WantsBody(requestcapture.ClientResponse), s.Info("").Active, v.Total)
	}
}

func TestRealtimeCaptureTerminalMetadataAndFrameBudget(t *testing.T) {
	for _, parts := range [][]string{nil, {"upstream.response.body", "client.response.body"}} {
		store := new(requestcapture.Store)
		t.Cleanup(store.Close)
		s, err := store.Start(strings.Repeat("03", 32), requestcapture.Options{Parts: parts, Filters: requestcapture.Filters{Outcome: "failed"}, Limits: requestcapture.Limits{MemoryMiB: 1}}, config.RequestCapturePolicy{})
		if err != nil {
			t.Fatal(err)
		}
		var capture realtimeCapture
		capture.setup(store, requestcapture.SocketSeed("socket", "/v1/realtime", ""), "client", "index", "codex", "routed", nil, nil)
		capture.handshake(nil, nil, nil)
		capture.upgraded(nil)
		seg := capture.acquire()
		before := s.Info("").Retained
		frame := seg.observe(strings.NewReader(`{"type":"response.done","response":{"status":"failed"}}`), websocket.TextMessage, false)
		if _, err := io.Copy(io.Discard, frame); err != nil {
			t.Fatal(err)
		}
		if s.Info("").Retained <= before {
			t.Fatal("frame not reserved")
		}
		frame.complete(seg, false, nil, nil)
		if frame.body != nil || frame.release != nil {
			t.Fatal("frame retained")
		}
		capture.release(seg, frame.size, nil)
		capture.close(nil)
		d, err := s.Detail("1")
		if err != nil || d.Record.State != "failed" || len(d.Attempts) != 1 || d.Attempts[0].Outcome != "failed" || len(d.Parts) != len(parts) {
			t.Fatalf("terminal: %+v %v", d, err)
		}
		s.Clear()
		until := time.Now().Add(time.Second)
		for s.Info("").Retained > 0 {
			if time.Now().After(until) {
				t.Fatal("frame reservation leaked")
			}
			time.Sleep(time.Millisecond)
		}
	}
}
