package handlers

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

type countingFlusher struct {
	count int
}

func (f *countingFlusher) Flush() {
	f.count++
}

type notifyingFlusher struct {
	flushed chan struct{}
}

func (f *notifyingFlusher) Flush() {
	select {
	case f.flushed <- struct{}{}:
	default:
	}
}

func newForwardStreamTestContext(t *testing.T) (*BaseAPIHandler, *gin.Context, *countingFlusher) {
	t.Helper()

	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodGet, "/stream", nil)
	return NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil), c, &countingFlusher{}
}

func TestForwardStreamBatchesFlushesByMinBytes(t *testing.T) {
	h, c, flusher := newForwardStreamTestContext(t)
	data := make(chan []byte, 4)
	errs := make(chan *interfaces.ErrorMessage)
	data <- []byte("ab")
	data <- []byte("cd")
	data <- []byte("ef")
	data <- []byte("g")
	close(data)
	close(errs)

	interval := time.Hour
	h.ForwardStream(c, flusher, func(error) {}, data, errs, StreamForwardOptions{
		FlushInterval: &interval,
		FlushMinBytes: 5,
		WriteChunk: func(chunk []byte) {
			_, _ = c.Writer.Write(chunk)
		},
	})

	if flusher.count >= 5 {
		t.Fatalf("flush count = %d, want fewer than per-chunk flushing", flusher.count)
	}
}

func TestForwardStreamFlushBudgetUsesActualWrittenBytes(t *testing.T) {
	h, c, _ := newForwardStreamTestContext(t)
	ctx, cancelContext := context.WithCancel(c.Request.Context())
	c.Request = c.Request.WithContext(ctx)
	data := make(chan []byte)
	errs := make(chan *interfaces.ErrorMessage)
	flusher := &notifyingFlusher{flushed: make(chan struct{}, 1)}
	done := make(chan struct{})
	var pending bytes.Buffer
	go func() {
		defer close(done)
		h.ForwardStream(c, flusher, func(error) {}, data, errs, StreamForwardOptions{
			FlushMinBytes: 32,
			WriteChunk: func(chunk []byte) {
				_, _ = pending.Write(chunk)
				if !bytes.Contains(pending.Bytes(), []byte("\n\n")) {
					return
				}
				_, _ = c.Writer.Write(pending.Bytes())
				pending.Reset()
			},
		})
	}()

	data <- []byte("data: \"" + strings.Repeat("x", 64))
	select {
	case <-flusher.flushed:
		t.Fatal("buffered input bytes triggered an empty flush")
	case <-time.After(20 * time.Millisecond):
	}
	data <- []byte("\"\n\n")
	select {
	case <-flusher.flushed:
	case <-time.After(time.Second):
		t.Fatal("completed frame did not flush after its bytes were written")
	}

	cancelContext()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("ForwardStream did not stop after cancellation")
	}
}

func TestForwardStreamFlushChunkBypassesMinBytes(t *testing.T) {
	h, c, _ := newForwardStreamTestContext(t)
	ctx, cancelContext := context.WithCancel(c.Request.Context())
	c.Request = c.Request.WithContext(ctx)
	data := make(chan []byte, 1)
	errs := make(chan *interfaces.ErrorMessage)
	flusher := &notifyingFlusher{flushed: make(chan struct{}, 1)}
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ForwardStream(c, flusher, func(error) {}, data, errs, StreamForwardOptions{
			FlushMinBytes: 32768,
			WriteChunk: func(chunk []byte) {
				_, _ = c.Writer.Write(chunk)
			},
			FlushChunk: func(chunk []byte) bool {
				return string(chunk) == ": pending\n\n"
			},
		})
	}()

	data <- []byte(": pending\n\n")
	select {
	case <-flusher.flushed:
	case <-time.After(time.Second):
		t.Fatal("forced chunk was not flushed")
	}
	cancelContext()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("ForwardStream did not stop after cancellation")
	}
}

func TestForwardStreamStopsOnChunkTransformationError(t *testing.T) {
	h, c, flusher := newForwardStreamTestContext(t)
	data := make(chan []byte, 2)
	errs := make(chan *interfaces.ErrorMessage)
	data <- []byte("oversized")
	data <- []byte("must-not-be-written")
	wantErr := errors.New("transform failed")
	var transformed atomic.Bool
	var canceled error
	var written bytes.Buffer
	var terminal *interfaces.ErrorMessage

	h.ForwardStream(c, flusher, func(err error) {
		canceled = err
	}, data, errs, StreamForwardOptions{
		WriteChunk: func(chunk []byte) {
			_, _ = written.Write(chunk)
			transformed.Store(true)
		},
		ChunkError: func() error {
			if transformed.Load() {
				return wantErr
			}
			return nil
		},
		WriteTerminalError: func(errMsg *interfaces.ErrorMessage) {
			terminal = errMsg
		},
	})

	if !errors.Is(canceled, wantErr) {
		t.Fatalf("cancel error = %v, want %v", canceled, wantErr)
	}
	if got := written.String(); got != "oversized" {
		t.Fatalf("response body = %q", got)
	}
	if terminal == nil || terminal.StatusCode != http.StatusBadGateway || !errors.Is(terminal.Error, wantErr) {
		t.Fatalf("terminal error = %#v, want 502 %v", terminal, wantErr)
	}
	if flusher.count == 0 {
		t.Fatal("fatal transformed chunk was not flushed")
	}
}

func TestForwardStreamSurfacesErrorCreatedByWriteDone(t *testing.T) {
	h, c, flusher := newForwardStreamTestContext(t)
	data := make(chan []byte)
	errs := make(chan *interfaces.ErrorMessage)
	close(data)
	close(errs)
	wantErr := errors.New("stream ended incomplete")
	var fatal error
	var canceled error
	var terminal *interfaces.ErrorMessage

	h.ForwardStream(c, flusher, func(err error) {
		canceled = err
	}, data, errs, StreamForwardOptions{
		WriteDone: func() {
			fatal = wantErr
		},
		ChunkError: func() error {
			return fatal
		},
		WriteTerminalError: func(errMsg *interfaces.ErrorMessage) {
			terminal = errMsg
		},
	})

	if !errors.Is(canceled, wantErr) {
		t.Fatalf("cancel error = %v, want %v", canceled, wantErr)
	}
	if terminal == nil || terminal.StatusCode != http.StatusBadGateway || !errors.Is(terminal.Error, wantErr) {
		t.Fatalf("terminal error = %#v, want 502 %v", terminal, wantErr)
	}
	if flusher.count == 0 {
		t.Fatal("terminal error created by WriteDone was not flushed")
	}
}

func TestForwardStreamRewritesLocalTerminalErrorBeforeFirstPayload(t *testing.T) {
	body := map[string]any{"error": map[string]any{"code": "moderation_blocked"}}
	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodGet, "/stream", nil)
	h := NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil)
	flusher := &countingFlusher{}
	h.Cfg.ErrorResponseRewrites = []sdkconfig.ErrorResponseRewriteRule{{
		StatusCode:         http.StatusBadGateway,
		MessageContains:    "did not return image output",
		ResponseStatusCode: http.StatusBadRequest,
		ResponseBody:       &body,
	}}
	data := make(chan []byte)
	errs := make(chan *interfaces.ErrorMessage)
	close(data)
	close(errs)
	var fatal error
	terminalCalled := false

	h.ForwardStream(c, flusher, func(error) {}, data, errs, StreamForwardOptions{
		WriteDone: func() {
			fatal = errors.New("upstream did not return image output")
		},
		ChunkError: func() error {
			return fatal
		},
		WriteTerminalError: func(*interfaces.ErrorMessage) {
			terminalCalled = true
		},
	})

	if terminalCalled {
		t.Fatal("rewritten preflight error used the committed-stream callback")
	}
	if recorder.Code != http.StatusBadRequest ||
		!strings.Contains(recorder.Body.String(), "moderation_blocked") {
		t.Fatalf("response = status %d body %q", recorder.Code, recorder.Body.String())
	}
}

func TestForwardStreamWritesProjectedErrorAsHTTPBeforeFirstPayload(t *testing.T) {
	body := map[string]any{"error": map[string]any{"message": "rewritten"}}
	h, c, flusher := newForwardStreamTestContext(t)
	h.Cfg.ErrorResponseRewrites = []sdkconfig.ErrorResponseRewriteRule{
		{StatusCode: http.StatusTooManyRequests, ResponseStatusCode: http.StatusBadRequest, ResponseBody: &body},
	}
	c.Writer.Header().Set("Retry-After", "30")
	c.Writer.Header().Set("Content-Length", "999")
	c.Writer.Header().Set("ETag", `"stale"`)
	c.Writer.Header().Set("X-Request-Id", "request-1")
	data := make(chan []byte)
	errs := make(chan *interfaces.ErrorMessage, 1)
	close(data)
	errs <- h.RewriteExecutionErrorResponse(&interfaces.ErrorMessage{
		StatusCode: http.StatusTooManyRequests,
		Error:      errors.New("limited"),
	})
	close(errs)
	terminalCalled := false

	h.ForwardStream(c, flusher, func(error) {}, data, errs, StreamForwardOptions{
		WriteTerminalError: func(*interfaces.ErrorMessage) { terminalCalled = true },
	})

	if terminalCalled {
		t.Fatal("projected first error used the committed-stream callback")
	}
	if c.Writer.Status() != http.StatusBadRequest || c.Writer.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("response = status %d content-type %q", c.Writer.Status(), c.Writer.Header().Get("Content-Type"))
	}
	for _, key := range []string{"Retry-After", "Content-Length", "ETag"} {
		if value := c.Writer.Header().Get(key); value != "" {
			t.Fatalf("%s = %q, want removed", key, value)
		}
	}
	if value := c.Writer.Header().Get("X-Request-Id"); value != "request-1" {
		t.Fatalf("X-Request-Id = %q", value)
	}
}

func TestForwardStreamDoesNotRewriteUnclassifiedTerminalError(t *testing.T) {
	body := map[string]any{"error": map[string]any{"code": "rewritten"}}
	h, c, flusher := newForwardStreamTestContext(t)
	h.Cfg.ErrorResponseRewrites = []sdkconfig.ErrorResponseRewriteRule{{
		StatusCode:         http.StatusForbidden,
		MessageContains:    "provider_not_allowed",
		ResponseStatusCode: http.StatusBadRequest,
		ResponseBody:       &body,
	}}
	data := make(chan []byte)
	errs := make(chan *interfaces.ErrorMessage, 1)
	close(data)
	errs <- &interfaces.ErrorMessage{
		StatusCode: http.StatusForbidden,
		Error:      errors.New("provider_not_allowed"),
	}
	close(errs)
	var terminal *interfaces.ErrorMessage

	h.ForwardStream(c, flusher, func(error) {}, data, errs, StreamForwardOptions{
		WriteTerminalError: func(errMsg *interfaces.ErrorMessage) {
			terminal = errMsg
		},
	})

	if terminal == nil || terminal.StatusCode != http.StatusForbidden ||
		IsErrorResponseRewritten(terminal) {
		t.Fatalf("terminal error = %#v, want unmodified 403", terminal)
	}
}

func TestForwardStreamUpdatesDynamicFlushPolicy(t *testing.T) {
	h, c, _ := newForwardStreamTestContext(t)
	ctx, cancelContext := context.WithCancel(c.Request.Context())
	c.Request = c.Request.WithContext(ctx)
	data := make(chan []byte)
	errs := make(chan *interfaces.ErrorMessage)
	flusher := &notifyingFlusher{flushed: make(chan struct{}, 1)}
	var immediate atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ForwardStream(c, flusher, func(error) {}, data, errs, StreamForwardOptions{
			ResolveFlushPolicy: func() (*time.Duration, int) {
				if immediate.Load() {
					return nil, 0
				}
				interval := time.Hour
				return &interval, 1 << 20
			},
			WriteChunk: func(chunk []byte) {
				_, _ = c.Writer.Write(chunk)
			},
		})
	}()

	data <- []byte("buffered")
	select {
	case <-flusher.flushed:
		t.Fatal("initial batched policy flushed immediately")
	case <-time.After(20 * time.Millisecond):
	}
	immediate.Store(true)
	data <- []byte("immediate")
	select {
	case <-flusher.flushed:
	case <-time.After(time.Second):
		t.Fatal("dynamic immediate policy did not flush pending data")
	}
	cancelContext()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("ForwardStream did not stop after cancellation")
	}
}

func TestSSECommentDetectorHandlesSplitFrame(t *testing.T) {
	detector := &SSECommentDetector{}
	if detector.Feed([]byte(": pending\n")) {
		t.Fatal("partial comment frame was reported complete")
	}
	if !detector.Feed([]byte("\n")) {
		t.Fatal("split comment frame was not detected")
	}
	if detector.Feed([]byte("data: {}\n\n")) {
		t.Fatal("data frame was reported as comment-only")
	}
}

func TestSSEBootstrapDetectorTracksActualLineBoundaries(t *testing.T) {
	detector := &SSEBootstrapDetector{}
	if detector.Feed([]byte(": pending\n\n")) {
		t.Fatal("comment-only chunk committed bootstrap")
	}
	if detector.Feed([]byte(`data: {"type":"response.created"}`)) {
		t.Fatal("unterminated data frame committed bootstrap")
	}
	if !detector.Feed([]byte("\n\n")) {
		t.Fatal("semantic SSE chunk did not commit bootstrap")
	}
}

func TestSSEBootstrapDetectorIgnoresControlOnlyFrames(t *testing.T) {
	detector := &SSEBootstrapDetector{}
	for _, chunk := range [][]byte{
		[]byte("eve"),
		[]byte("nt: response.created\r"),
		[]byte("id: 1\r"),
		[]byte("retry: 1000\r\r"),
	} {
		if detector.Feed(chunk) {
			t.Fatalf("control-only chunk committed bootstrap: %q", chunk)
		}
	}
	if detector.Feed([]byte("data: {\"type\":\"response.created\"}\r")) {
		t.Fatal("unterminated CR data frame committed bootstrap")
	}
	if !detector.Feed([]byte("\r")) {
		t.Fatal("complete CR data frame did not commit bootstrap")
	}
}

func TestSSEFrameHelpersSupportAllLineEndings(t *testing.T) {
	tests := []struct {
		name  string
		frame string
	}{
		{name: "LF", frame: "event: item\ndata: {}\n\n"},
		{name: "CRLF", frame: "event: item\r\ndata: {}\r\n\r\n"},
		{name: "CR", frame: "event: item\rdata: {}\r\r"},
		{name: "mixed", frame: "event: item\r\ndata: {}\n\r"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			input := []byte(test.frame + "tail")
			if got := SSEFrameLen(input); got != len(test.frame) {
				t.Fatalf("SSEFrameLen() = %d, want %d", got, len(test.frame))
			}
			payload, ok := SSEDataPayload([]byte(test.frame))
			if !ok || string(payload) != "{}" {
				t.Fatalf("payload = %q, %t", payload, ok)
			}
		})
	}
}

func TestSSEDataJSONFramerAcceptsCROnlyFrame(t *testing.T) {
	framer := &sseDataJSONFramer{}
	frames, err := framer.Feed([]byte("event: item\rdata: {\"ok\":true}\r\r"))
	if err != nil {
		t.Fatalf("Feed() error: %v", err)
	}
	if len(frames) != 0 {
		t.Fatalf("trailing CR was committed before the next byte: %#v", frames)
	}
	frames, err = framer.Finish()
	if err != nil {
		t.Fatalf("Finish() error: %v", err)
	}
	if len(frames) != 1 || string(frames[0]) != "event: item\rdata: {\"ok\":true}\r\r" {
		t.Fatalf("frames = %#v", frames)
	}
}

func TestSSEDataJSONFramerPreservesSplitCRLFFrameBoundary(t *testing.T) {
	framer := &sseDataJSONFramer{}
	frames, err := framer.Feed([]byte("event: item\r\ndata: {\"ok\":true}\r\n\r"))
	if err != nil {
		t.Fatalf("first Feed() error: %v", err)
	}
	if len(frames) != 0 {
		t.Fatalf("split CRLF frame was committed early: %#v", frames)
	}
	frames, err = framer.Feed([]byte("\n"))
	if err != nil {
		t.Fatalf("second Feed() error: %v", err)
	}
	const want = "event: item\r\ndata: {\"ok\":true}\r\n\r\n"
	if len(frames) != 1 || string(frames[0]) != want {
		t.Fatalf("frames = %#v, want %q", frames, want)
	}
}

func TestSSEFrameLenDefersTrailingCR(t *testing.T) {
	if got := SSEFrameLen([]byte("data: {}\r\n\r")); got != 0 {
		t.Fatalf("SSEFrameLen() = %d, want 0 for a possible split CRLF", got)
	}
	const complete = "data: {}\r\n\r\n"
	if got := SSEFrameLen([]byte(complete)); got != len(complete) {
		t.Fatalf("SSEFrameLen() = %d, want %d", got, len(complete))
	}
}

func TestSSEDataJSONFramerReassemblesSplitFrameWithoutDelimiter(t *testing.T) {
	framer := &sseDataJSONFramer{}
	frames, err := framer.Feed([]byte(`data: {"type":"response.completed","response":{`))
	if err != nil || len(frames) != 0 {
		t.Fatalf("first Feed() = (%#v, %v)", frames, err)
	}
	frames, err = framer.Feed([]byte(`"output":[]}}`))
	if err != nil {
		t.Fatalf("second Feed() error: %v", err)
	}
	if len(frames) != 1 || string(frames[0]) != `data: {"type":"response.completed","response":{"output":[]}}` {
		t.Fatalf("frames = %#v", frames)
	}
}

func TestSSEDataJSONFrameSemanticClassification(t *testing.T) {
	for _, frame := range [][]byte{
		[]byte(": pending\n\n"),
		[]byte("event: response.created\nid: 1\nretry: 1000\n\n"),
		[]byte("data:\n\n"),
	} {
		if sseDataJSONFrameHasSemanticData(frame) {
			t.Fatalf("control frame was classified as semantic: %q", frame)
		}
	}
	for _, frame := range [][]byte{
		[]byte("data: {}\n\n"),
		[]byte("event: done\ndata: [DONE]\n\n"),
	} {
		if !sseDataJSONFrameHasSemanticData(frame) {
			t.Fatalf("data frame was not classified as semantic: %q", frame)
		}
	}
}

func TestSSECommentDetectorFlushesOversizedUnterminatedFrame(t *testing.T) {
	detector := &SSECommentDetector{}
	if !detector.Feed(bytes.Repeat([]byte("x"), (64<<10)+1)) {
		t.Fatal("oversized unterminated frame was not flushed")
	}
}

func TestSSECommentDetectorBoundsLargeTailAfterCompleteFrame(t *testing.T) {
	detector := &SSECommentDetector{}
	if detector.Feed([]byte("data: {}\n\n")) {
		t.Fatal("data frame was reported as comment-only")
	}
	if !detector.Feed(bytes.Repeat([]byte("x"), (64<<10)+1)) {
		t.Fatal("large tail was not flushed")
	}
	if detector.frameBytes != (64<<10)+1 || detector.lineBytes != (64<<10)+1 {
		t.Fatalf("detector state = frame:%d line:%d", detector.frameBytes, detector.lineBytes)
	}
}

func TestSSEDataJSONFramerReleasesCompleteFrameBeforePartialTail(t *testing.T) {
	framer := &sseDataJSONFramer{maxPendingBytes: 64}
	frames, err := framer.Feed([]byte("data: {\"a\":1}\n\ndata: {\"b\":"))
	if err != nil {
		t.Fatalf("Feed() error: %v", err)
	}
	if len(frames) != 1 || string(frames[0]) != "data: {\"a\":1}\n\n" {
		t.Fatalf("frames = %#v", frames)
	}
	if got := string(framer.pending); got != "data: {\"b\":" {
		t.Fatalf("pending = %q", got)
	}
}

func TestSSEDataJSONFramerDoesNotTreatChunkPrefixAsLineBoundary(t *testing.T) {
	for _, prefix := range []string{"data:", "event:", "id:", "retry:", ":"} {
		t.Run(prefix, func(t *testing.T) {
			framer := &sseDataJSONFramer{}
			if frames, err := framer.Feed([]byte(`data: {"value":"`)); err != nil || len(frames) != 0 {
				t.Fatalf("first Feed() = (%#v, %v)", frames, err)
			}
			frames, err := framer.Feed([]byte(prefix + "text\"}\n\n"))
			if err != nil {
				t.Fatalf("second Feed() error: %v", err)
			}
			if len(frames) != 1 || !bytes.Contains(frames[0], []byte(`"value":"`+prefix+`text"`)) {
				t.Fatalf("frames = %#v", frames)
			}
		})
	}
}

func TestSSEDataJSONFramerRejectsInvalidEvent(t *testing.T) {
	framer := &sseDataJSONFramer{}
	if _, err := framer.Feed([]byte("data: {invalid}\n\n")); err == nil {
		t.Fatal("invalid complete event was accepted")
	}

	framer = &sseDataJSONFramer{}
	if _, err := framer.Feed([]byte(`data: {"type"`)); err != nil {
		t.Fatalf("partial Feed() error: %v", err)
	}
	if _, err := framer.Finish(); err == nil {
		t.Fatal("invalid event at EOF was accepted")
	}
}

func TestSSEDataJSONFramerBoundsIncompleteEvent(t *testing.T) {
	framer := &sseDataJSONFramer{maxPendingBytes: 16}
	if _, err := framer.Feed([]byte("data: \"" + strings.Repeat("x", 32))); err == nil {
		t.Fatal("oversized incomplete event was accepted")
	}
}

func TestSSEDataJSONFramerEverySplit(t *testing.T) {
	const data = `{"type":"response.completed","response":{"output":[],"text":"event: }data: "}}`
	for _, newline := range []string{"\n", "\r\n", "\r"} {
		wire := []byte("event: response.completed" + newline + "data: " + data + newline + newline)
		for split := range len(wire) + 1 {
			var f sseDataJSONFramer
			var frames [][]byte
			for _, chunk := range [][]byte{wire[:split], wire[split:]} {
				got, err := f.Feed(chunk)
				if err != nil {
					t.Fatalf("split %d: %v", split, err)
				}
				frames = append(frames, got...)
			}
			tail, err := f.Finish()
			frames = append(frames, tail...)
			if err != nil || len(frames) != 1 || !bytes.HasPrefix(frames[0], []byte("event: response.completed"+newline+"data: "+data)) {
				t.Fatalf("newline=%q split=%d: %q, err=%v", newline, split, frames, err)
			}
		}
	}
}

func TestSSEDataPayloadDoesNotOverwriteFollowingFields(t *testing.T) {
	const frame = "event: sample\r\ndata: {\r\n: keepalive\rdata: \"ok\":true}\n\n"
	b := []byte(frame)
	payload, ok := SSEDataPayload(b)
	if !ok || string(payload) != "{\n\"ok\":true}" || string(b) != frame {
		t.Fatalf("payload=%q frame=%q", payload, b)
	}
}

func BenchmarkResponsesFrameDispatch(b *testing.B) {
	for _, size := range []struct {
		name string
		n    int
	}{{"delta", 96}, {"tool", 1 << 20}} {
		b.Run(size.name, func(b *testing.B) {
			wire := []byte("event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"" + strings.Repeat("x", size.n) + "\"}\n\n")
			var f sseDataJSONFramer
			b.SetBytes(int64(len(wire)))
			b.ReportAllocs()
			for b.Loop() {
				frames, err := f.Feed(wire)
				if err != nil || len(frames) != 1 || !sseDataJSONFrameHasSemanticData(frames[0]) {
					b.Fatal("invalid frame")
				}
			}
		})
	}
}

func TestTrustedSSEBoundaryPreservesRawFragments(t *testing.T) {
	const created = `data: {"type":"response.created"}`
	const done = `data: {"type":"response.completed"}`
	for _, tc := range []struct {
		chunks []string
		want   string
	}{
		{[]string{"event: response.created", created, "event: response.completed", done}, "event: response.created\n" + created + "\n\nevent: response.completed\n" + done + "\n\n"},
		{[]string{"event: response.created", created}, "event: response.created\n" + created + "\n\n"},
		{[]string{created, done}, created + "\n\n" + done},
		{[]string{created, "\r", "\n\r\n", done, "\n\n"}, created + "\r\n\r\n" + done + "\n\n"},
		{[]string{`data: {"delta":"`, "event: hello", "data: {}", "\"}\n\n"}, "data: {\"delta\":\"event: hellodata: {}\"}\n\n"},
	} {
		var boundary trustedSSEBoundary
		var out strings.Builder
		for _, chunk := range tc.chunks {
			boundary.forward([]byte(chunk), func(data []byte, _, _ bool) bool {
				out.Write(data)
				return true
			})
		}
		if out.String() != tc.want {
			t.Errorf("got %q, want %q", out.String(), tc.want)
		}
	}
}
