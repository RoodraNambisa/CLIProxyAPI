package middleware

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
)

type shortLogResponseWriter struct {
	gin.ResponseWriter
}

func (w shortLogResponseWriter) Write(p []byte) (int, error) {
	n, _ := w.ResponseWriter.Write(p[:2])
	return n, io.ErrShortWrite
}

func (w shortLogResponseWriter) WriteString(p string) (int, error) {
	n, _ := w.ResponseWriter.WriteString(p[:1])
	return n, io.ErrClosedPipe
}

func (w shortLogResponseWriter) FlushError() error { return io.ErrClosedPipe }

func TestResponseWriterPreservesPartialWrites(t *testing.T) {
	for _, stream := range []bool{false, true} {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		logger := &cacheLogCapture{testRequestLogger: testRequestLogger{enabled: true}}
		writer := NewResponseWriterWrapper(shortLogResponseWriter{c.Writer}, logger, &RequestInfo{})
		if stream {
			writer.Header().Set("Content-Type", "text/event-stream")
		}
		if n, err := writer.Write([]byte("ABdiscard")); n != 2 || !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("Write returned %d, %v", n, err)
		}
		if n, err := writer.WriteString("Cdiscard"); n != 1 || !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("WriteString returned %d, %v", n, err)
		}
		if err := http.NewResponseController(writer).Flush(); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("Flush returned %v", err)
		}
		if err := writer.Finalize(c); err != nil {
			t.Fatal(err)
		}
		logged := logger.response
		if stream {
			logged = logger.stream.chunks
		}
		if string(logged) != "ABC" || rec.Body.String() != "ABC" {
			t.Errorf("stream=%t, short write log=%q, response=%q", stream, logged, rec.Body.String())
		}
	}
}

type blockedStreamLogger struct {
	testRequestLogger
	start  chan struct{}
	resume chan struct{}
	stream cacheStreamCapture
	fail   bool
}

func (l *blockedStreamLogger) LogStreamingRequest(string, string, map[string][]string, []byte, string) (logging.StreamingLogWriter, error) {
	if l.fail {
		return nil, io.ErrClosedPipe
	}
	close(l.start)
	<-l.resume
	return &l.stream, nil
}

func TestResponseWriterDropsOnlyDiagnosticChunks(t *testing.T) {
	for _, protected := range []bool{false, true} {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		logger := &blockedStreamLogger{testRequestLogger: testRequestLogger{enabled: true}, start: make(chan struct{}), resume: make(chan struct{})}
		info := &RequestInfo{}
		if protected {
			info.cacheLogRedactor = util.NewPromptCacheLogRedactor("test-cache-key")
		}
		rec := httptest.NewRecorder()
		out, _ := gin.CreateTestContext(rec)
		w := newResponseWriterWrapper(out.Writer, logger, info)
		w.frozen = true
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeaderNow()
		<-logger.start
		for range cap(w.chunkChannel) - 1 {
			_, _ = w.WriteString("data: keep\n\n")
		}
		_, _ = w.Write([]byte("test-cache-"))
		_, _ = w.WriteString("key")
		_, _ = w.Write([]byte("!"))
		close(logger.resume)
		if err := w.Finalize(c); err != nil {
			t.Fatal(err)
		}
		if err := w.Finalize(c); err != nil {
			t.Fatal(err)
		}
		if !strings.HasSuffix(rec.Body.String(), "test-cache-key!") || strings.Contains(rec.Body.String(), "REQUEST LOG GAP") {
			t.Fatal("diagnostic backpressure changed the client payload")
		}
		logged := string(logger.stream.chunks)
		if !strings.Contains(logged, "REQUEST LOG GAP: dropped 2 chunks (4 bytes)") || !logger.stream.closed || (protected && strings.Contains(logged, "test-cache-")) {
			t.Fatal("missing drop marker or emitted an incomplete protected fragment")
		}
	}
}

func TestResponseWriterStreamFailureLeavesForwardingIntact(t *testing.T) {
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	logger := &blockedStreamLogger{testRequestLogger: testRequestLogger{enabled: true}, fail: true}
	w := newResponseWriterWrapper(c.Writer, logger, &RequestInfo{})
	w.frozen = true
	w.Header().Set("Content-Type", "text/event-stream")
	chunk := bytes.Repeat([]byte("x"), 1024)
	for range 256 {
		if n, err := w.Write(chunk); n != len(chunk) || err != nil {
			t.Fatalf("log error reached client: %d %v", n, err)
		}
	}
	if err := w.Finalize(c); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("lost logger error: %v", err)
	}
	if w.body != nil || logger.calls != 0 || rec.Body.Len() != 256*len(chunk) || w.chunkChannel != nil || w.streamDone != nil {
		t.Fatal("failed stream was buffered, leaked, or changed the response")
	}
}

func TestResponseWriterStreamPreservesOverridesAndErrors(t *testing.T) {
	dir := t.TempDir()
	logger := logging.NewFileRequestLogger(true, dir, "", 0)
	router := gin.New()
	router.Use(RequestLoggingMiddleware(logger))
	original := &interfaces.ErrorMessage{StatusCode: 503, Error: errors.New("fixture-cache-value")}
	router.POST("/v1/responses", func(c *gin.Context) {
		_, _ = io.ReadAll(c.Request.Body)
		c.Header("Content-Type", "text/event-stream")
		_, _ = c.Writer.WriteString("data: downstream response\n\n")
		c.Set("API_RESPONSE_ERROR", []*interfaces.ErrorMessage{original})
		c.Set(requestBodyOverrideContextKey, "public request")
		c.Set(responseBodyOverrideContextKey, "public response")
	})
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"prompt_cache_key":"fixture-cache-value","input":"original request"}`)))
	_, text := readRequestLogFixture(t, dir)
	if !strings.Contains(text, "public request") || !strings.HasSuffix(text, "public response") ||
		!strings.Contains(text, "=== API ERROR RESPONSE ===\nHTTP Status: 503\n"+util.PromptCacheLogMarker) ||
		strings.Contains(text, "fixture-cache-value") || strings.Contains(text, "downstream response") || strings.Contains(text, "original request") {
		t.Fatal("stream finalization lost an override or a projected error")
	}
	if response.Body.String() != "data: downstream response\n\n" || original.Error.Error() != "fixture-cache-value" {
		t.Fatal("file projection changed the response or original error")
	}
}

type failingRequestLog struct{ testRequestLogger }

func (l *failingRequestLog) LogStreamingRequest(string, string, map[string][]string, []byte, string) (logging.StreamingLogWriter, error) {
	panic("fixture stream failure")
}

func TestResponseWriterLoggingPanicIsolation(t *testing.T) {
	logger := &failingRequestLog{testRequestLogger: testRequestLogger{enabled: true}}
	router := gin.New()
	router.Use(RequestLoggingMiddleware(logger))
	router.POST("/v1/responses", func(c *gin.Context) {
		c.Header("Content-Type", "text/event-stream")
		_, _ = c.Writer.WriteString("data: keep\n\n")
		if c.GetHeader("X-Fail") != "" {
			panic("fixture handler failure")
		}
	})
	for _, fail := range []string{"", "yes"} {
		req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
		req.Header.Set("X-Fail", fail)
		response := httptest.NewRecorder()
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			router.ServeHTTP(response, req)
		}()
		if (fail == "" && recovered != nil) || (fail != "" && recovered != "fixture handler failure") || response.Body.String() != "data: keep\n\n" {
			t.Fatalf("logging error changed handler outcome: %v", recovered)
		}
	}
}
