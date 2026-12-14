package executor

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

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
)

// Exercise Gorilla's write path entirely in memory without an HTTP listener.
type codexCaptureSink struct {
	net.Conn
	*httptest.ResponseRecorder
	raw  bytes.Buffer
	fail bool
}

func (sink *codexCaptureSink) Write(b []byte) (int, error) {
	if sink.fail {
		return 0, io.ErrClosedPipe
	}
	return sink.raw.Write(b)
}

func (sink *codexCaptureSink) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return sink, bufio.NewReadWriter(bufio.NewReader(sink), bufio.NewWriter(sink)), nil
}

func codexCaptureConn(t *testing.T, fail bool) (*websocket.Conn, *codexCaptureSink) {
	t.Helper()
	local, peer := net.Pipe()
	t.Cleanup(func() { _ = local.Close(); _ = peer.Close() })
	sink := &codexCaptureSink{Conn: local, ResponseRecorder: httptest.NewRecorder()}
	req := httptest.NewRequest(http.MethodGet, "/responses", nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", "AAAAAAAAAAAAAAAAAAAAAA==")
	upgrader := websocket.Upgrader{}
	conn, err := upgrader.Upgrade(sink, req, nil)
	if err != nil {
		t.Fatal(err)
	}
	sink.raw.Reset()
	sink.fail = fail
	return conn, sink
}

func startCodexWebsocketCapture(t *testing.T) (context.Context, *requestcapture.Record, *requestcapture.Session) {
	t.Helper()
	store := &requestcapture.Store{}
	t.Cleanup(store.Close)
	s, err := store.Start(strings.Repeat("02", 32), requestcapture.Options{
		Mode:  "continuous",
		Parts: []string{"upstream.request.body", "upstream.response.body", "upstream.request.headers", "upstream.response.headers"},
	}, config.RequestCapturePolicy{})
	if err != nil {
		t.Fatal(err)
	}
	r := s.Begin(requestcapture.Seed{Protocol: "WS", Model: "source", Turn: 1})
	ctx, _ := requestcapture.WithAttempt(requestcapture.WithRecord(t.Context(), r), "index", "codex", "routed")
	return ctx, r, s
}

func TestCodexWebsocketCaptureRetryAndReceive(t *testing.T) {
	ctx, record, session := startCodexWebsocketCapture(t)
	first, _ := codexCaptureConn(t, true)
	second, sink := codexCaptureConn(t, false)
	initial := []byte(`{"type":"response.create","model":"first"}`)
	retry := []byte(`{"type":"response.create","model":"retry","input":[]}`)
	headers := http.Header{"User-Agent": {"fixture"}}
	if failed, err := writeCurrentCodexWebsocketMessage(ctx, nil, nil, first, initial, headers, nil); !errors.Is(err, io.ErrClosedPipe) || failed != nil {
		t.Fatalf("write error was changed: %v", err)
	}
	hs := &http.Response{StatusCode: http.StatusSwitchingProtocols, Header: http.Header{"X-Request-Id": {"second"}}}
	send, err := writeCurrentCodexWebsocketMessage(ctx, nil, nil, second, retry, headers, hs)
	if err != nil || send == nil || !bytes.Contains(sink.raw.Bytes(), retry) {
		t.Fatalf("retry not written: %v", err)
	}
	ch := make(chan codexWebsocketRead, 2)
	ch <- codexWebsocketRead{conn: first, msgType: websocket.TextMessage, payload: []byte(`{"type":"stale"}`)}
	original := []byte("  " + `{"type":"response.incomplete","response":{"status":"incomplete"}}` + "\n")
	ch <- codexWebsocketRead{conn: second, msgType: websocket.TextMessage, payload: original}
	close(ch)
	kind, payload, err := readCodexWebsocketFrame(ctx, &codexWebsocketSession{}, second, ch, send)
	if err != nil || kind != websocket.TextMessage || !bytes.Equal(payload, original) {
		t.Fatalf("incorrect frame: %v", err)
	}
	send.Terminal("incomplete")
	send.Finish(nil)
	record.Finish(http.StatusSwitchingProtocols, "incomplete")
	d, err := session.Detail("1")
	if err != nil || len(d.Attempts) != 2 || d.Record.Attempts != 1 || d.Record.Sends != 2 {
		t.Fatalf("unexpected attempt count: %+v, %v", d, err)
	}
	if d.Attempts[0].Outcome != "failed" || d.Attempts[1].Outcome != "incomplete" || d.Attempts[1].UpstreamID != "second" {
		t.Fatalf("retry not isolated: %+v", d.Attempts)
	}
	want := map[string]int{"upstream.request.body": len(retry), "upstream.response.body": len(original)}
	for _, part := range d.Parts {
		if part.Send == 1 {
			if part.Kind != "upstream.request.body" || part.Observed != int64(len(initial)) {
				t.Fatalf("reused connection inherited a handshake or response: %+v", part)
			}
			continue
		}
		if n, ok := want[part.Kind]; ok {
			if part.Observed != int64(n) {
				t.Fatalf("wire bytes changed: %+v", part)
			}
			delete(want, part.Kind)
		}
	}
	if len(want) != 0 {
		t.Fatalf("missing observations: %+v", want)
	}
}

func TestCodexWebsocketCaptureRejectedUpgradeAndLocalCancellation(t *testing.T) {
	ctx, record, session := startCodexWebsocketCapture(t)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if send, err := writeCurrentCodexWebsocketMessage(cancelled, nil, nil, nil, []byte("{}"), nil, nil); !errors.Is(err, context.Canceled) || send != nil {
		t.Fatalf("cancelled write: %v", err)
	}
	body := []byte(`{"error":{"message":"upgrade rejected"}}`)
	captureCodexWebsocketHandshakeError(ctx, nil, &http.Response{StatusCode: http.StatusUpgradeRequired}, body, websocket.ErrBadHandshake)
	fallback := requestcapture.OpenSend(ctx, "HTTP", nil, []byte("{}"))
	fallback.Response(http.StatusOK, nil)
	fallback.Finish(nil)
	record.Finish(http.StatusSwitchingProtocols, "")
	d, err := session.Detail("1")
	if err != nil || len(d.Attempts) != 2 || d.Record.State != "completed" || d.Attempts[0].Status != 426 || d.Attempts[0].Outcome != "failed" || d.Attempts[1].Transport != "HTTP" {
		t.Fatalf("handshake and fallback: %+v, %v", d, err)
	}
	if len(d.Parts) < 2 || d.Parts[0].Observed != 0 || d.Parts[1].Observed != int64(len(body)) {
		t.Fatalf("upgrade captured an unsent application body or lost the rejection: %+v", d.Parts)
	}
}

func TestCodexWebsocketCaptureTerminalVersusEOF(t *testing.T) {
	for _, terminal := range []bool{false, true} {
		ctx, record, session := startCodexWebsocketCapture(t)
		conn := &websocket.Conn{}
		ch := make(chan codexWebsocketRead, 1)
		send := requestcapture.OpenSend(ctx, "WS", nil, []byte("{}"))
		send.Response(http.StatusSwitchingProtocols, nil)
		if terminal {
			ch <- codexWebsocketRead{conn: conn, msgType: websocket.TextMessage, payload: []byte(`{"type":"response.failed"}`)}
		} else {
			ch <- codexWebsocketRead{conn: conn, err: io.EOF}
		}
		_, _, err := readCodexWebsocketFrame(ctx, &codexWebsocketSession{}, conn, ch, send)
		if terminal {
			if err != nil {
				t.Fatal(err)
			}
			captureCodexWebsocketFailure(send)
		} else if !errors.Is(err, io.EOF) {
			t.Fatalf("read result changed: %v", err)
		}
		send.Finish(err)
		record.Finish(101, "failed")
		d, err := session.Detail("1")
		if err != nil || len(d.Attempts) != 1 || d.Attempts[0].Outcome != "failed" || len(d.Parts) != 2 || d.Parts[1].Truncated == terminal {
			t.Fatalf("terminal=%t: %+v, %v", terminal, d, err)
		}
	}
}
