package logging

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	log "github.com/sirupsen/logrus"
)

// FileStreamingLogWriter implements StreamingLogWriter for file-based streaming logs.
// It spools streaming response chunks to a temporary file to avoid retaining large responses in memory.
// The final log file is assembled when Close is called.
type FileStreamingLogWriter struct {
	// logFilePath is the final log file path.
	logFilePath string

	// url is the request URL (masked upstream in middleware).
	url string

	// method is the HTTP method.
	method string

	// timestamp is captured when the streaming log is initialized.
	timestamp time.Time

	// requestHeaders stores the request headers.
	requestHeaders map[string][]string

	// requestBodyPath is a temporary file path holding the request body.
	requestBodyPath string

	// responseBodyPath is a temporary file path holding the streaming response body.
	responseBodyPath string

	// responseBodyFile is the temp file where chunks are appended by the async writer.
	responseBodyFile *os.File

	// Middleware already owns a queue. Standalone SDK users get an async
	// writer only when they first call WriteChunkAsync.
	mu                          sync.Mutex
	spool                       *bufio.Writer
	chunkChan                   chan []byte
	closeChan                   chan struct{}
	closed                      bool
	droppedChunks, droppedBytes int64
	closeOnce                   sync.Once
	closeErr                    error

	// responseStatus stores the HTTP status code.
	responseStatus int

	// statusWritten indicates whether a non-zero status was recorded.
	statusWritten bool

	// responseHeaders stores the response headers.
	responseHeaders map[string][]string

	// apiRequest stores the upstream API request data.
	apiRequest []byte

	// apiResponse stores the upstream API response data.
	apiResponse []byte

	// apiWebsocketTimeline stores the upstream websocket event timeline.
	apiWebsocketTimeline []byte

	// apiResponseTimestamp captures when the API response was received.
	apiResponseTimestamp time.Time
}

// WriteChunk is used by the middleware worker. It avoids a second queue and
// copying an already private chunk. Do not mix it with SDK async writes.
func (w *FileStreamingLogWriter) WriteChunk(chunk []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.spool == nil || w.chunkChan != nil {
		return io.ErrClosedPipe
	}
	_, err := w.spool.Write(chunk)
	return err
}

// WriteChunkAsync retains the non-blocking SDK contract.
func (w *FileStreamingLogWriter) WriteChunkAsync(chunk []byte) {
	if len(chunk) == 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.spool == nil {
		return
	}
	if w.chunkChan == nil {
		w.chunkChan = make(chan []byte, 100)
		w.closeChan = make(chan struct{})
		go func() {
			defer close(w.closeChan)
			for data := range w.chunkChan {
				// bufio retains the first error for Flush in Close.
				_, _ = w.spool.Write(data)
			}
		}()
	}
	if len(w.chunkChan) == cap(w.chunkChan) {
		w.droppedChunks++
		w.droppedBytes += int64(len(chunk))
		return
	}
	w.chunkChan <- bytes.Clone(chunk)
}

// WriteStatus buffers the status and a private copy of the response headers.
func (w *FileStreamingLogWriter) WriteStatus(status int, headers map[string][]string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return io.ErrClosedPipe
	}
	if status != 0 {
		w.responseStatus = status
		w.responseHeaders = http.Header(headers).Clone()
		w.statusWritten = true
	}
	return nil
}

func (w *FileStreamingLogWriter) storeSection(dst *[]byte, src []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return io.ErrClosedPipe
	}
	if len(src) > 0 {
		*dst = bytes.Clone(src)
	}
	return nil
}

// WriteAPIRequest stores a snapshot for callers that reuse their buffers.
func (w *FileStreamingLogWriter) WriteAPIRequest(data []byte) error {
	return w.storeSection(&w.apiRequest, data)
}

// WriteAPIResponse stores a snapshot for callers that reuse their buffers.
func (w *FileStreamingLogWriter) WriteAPIResponse(data []byte) error {
	return w.storeSection(&w.apiResponse, data)
}

// WriteAPIWebsocketTimeline stores a snapshot for callers that reuse their buffers.
func (w *FileStreamingLogWriter) WriteAPIWebsocketTimeline(data []byte) error {
	return w.storeSection(&w.apiWebsocketTimeline, data)
}

func (w *FileStreamingLogWriter) SetFirstChunkTimestamp(timestamp time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.closed && !timestamp.IsZero() {
		w.apiResponseTimestamp = timestamp
	}
}

// FileStreamSections are borrowed only during final assembly. Resolve body
// overrides, error projections and release placeholders just before closing.
type FileStreamSections struct {
	FinalAuthIndex       string
	RequestBody          []byte
	ResponseOverride     []byte
	APIRequest           []byte
	APIResponse          []byte
	APIWebsocketTimeline []byte
	APIResponseErrors    []*interfaces.ErrorMessage
}

// Close drains all accepted chunks and publishes a complete file exactly once.
func (w *FileStreamingLogWriter) Close() error {
	w.closeOnce.Do(func() { w.closeErr = w.close(nil) })
	return w.closeErr
}

// CloseWithSections writes immutable middleware snapshots without cloning them.
func (w *FileStreamingLogWriter) CloseWithSections(sections FileStreamSections) error {
	w.closeOnce.Do(func() { w.closeErr = w.close(&sections) })
	return w.closeErr
}

func (w *FileStreamingLogWriter) close(sections *FileStreamSections) error {
	w.mu.Lock()
	w.closed = true
	if sections == nil {
		sections = &FileStreamSections{
			APIRequest: w.apiRequest, APIResponse: w.apiResponse, APIWebsocketTimeline: w.apiWebsocketTimeline,
		}
	}
	if w.chunkChan != nil {
		close(w.chunkChan)
	}
	w.mu.Unlock()
	defer w.cleanupTempFiles()
	if w.closeChan != nil {
		<-w.closeChan
	}
	if w.responseBodyFile == nil {
		return nil
	}
	if w.droppedChunks > 0 {
		_, _ = fmt.Fprintf(w.spool, "\n[REQUEST LOG GAP: dropped %d chunks (%d bytes) from the file queue]\n", w.droppedChunks, w.droppedBytes)
	}
	if err := errors.Join(w.spool.Flush(), w.responseBodyFile.Close()); err != nil {
		return fmt.Errorf("finish response spool: %w", err)
	}
	return publishRequestLog(w.logFilePath, func(out io.Writer) error {
		return w.writeFinalLog(out, sections)
	})
}

func (w *FileStreamingLogWriter) writeFinalLog(logFile io.Writer, sections *FileStreamSections) error {
	if errWrite := writeRequestInfoWithBody(logFile, w.url, w.method, w.requestHeaders, sections.RequestBody, w.requestBodyPath, w.timestamp, "http", inferUpstreamTransport(sections.APIRequest, sections.APIResponse, sections.APIWebsocketTimeline, nil), true, sections.FinalAuthIndex); errWrite != nil {
		return errWrite
	}
	if errWrite := writeAPISection(logFile, "=== API WEBSOCKET TIMELINE ===\n", "=== API WEBSOCKET TIMELINE", sections.APIWebsocketTimeline, time.Time{}); errWrite != nil {
		return errWrite
	}
	if errWrite := writeAPISection(logFile, "=== API REQUEST ===\n", "=== API REQUEST", sections.APIRequest, time.Time{}); errWrite != nil {
		return errWrite
	}
	if errWrite := writeAPIErrorResponses(logFile, sections.APIResponseErrors); errWrite != nil {
		return errWrite
	}
	if errWrite := writeAPISection(logFile, "=== API RESPONSE ===\n", "=== API RESPONSE", sections.APIResponse, w.apiResponseTimestamp); errWrite != nil {
		return errWrite
	}

	if len(sections.ResponseOverride) != 0 {
		return writeResponseSection(logFile, w.responseStatus, w.statusWritten, w.responseHeaders, bytes.NewReader(sections.ResponseOverride), nil, false)
	}
	responseBodyFile, errOpen := os.Open(w.responseBodyPath)
	if errOpen != nil {
		return errOpen
	}
	defer func() {
		if errClose := responseBodyFile.Close(); errClose != nil {
			log.WithError(errClose).Warn("failed to close response body temp file")
		}
	}()

	return writeResponseSection(logFile, w.responseStatus, w.statusWritten, w.responseHeaders, responseBodyFile, nil, false)
}

func (w *FileStreamingLogWriter) cleanupTempFiles() {
	w.apiRequest, w.apiResponse, w.apiWebsocketTimeline = nil, nil, nil
	if w.requestBodyPath != "" {
		if errRemove := os.Remove(w.requestBodyPath); errRemove != nil {
			log.WithError(errRemove).Warn("failed to remove request body temp file")
		}
		w.requestBodyPath = ""
	}

	if w.responseBodyPath != "" {
		if errRemove := os.Remove(w.responseBodyPath); errRemove != nil {
			log.WithError(errRemove).Warn("failed to remove response body temp file")
		}
		w.responseBodyPath = ""
	}
}

// NoOpStreamingLogWriter is a no-operation implementation for when logging is disabled.
// It implements the StreamingLogWriter interface but performs no actual logging operations.
type NoOpStreamingLogWriter struct{}

// WriteChunkAsync is a no-op implementation that does nothing.
//
// Parameters:
//   - chunk: The response chunk (ignored)
func (w *NoOpStreamingLogWriter) WriteChunkAsync(_ []byte) {}

// WriteStatus is a no-op implementation that does nothing and always returns nil.
//
// Parameters:
//   - status: The response status code (ignored)
//   - headers: The response headers (ignored)
//
// Returns:
//   - error: Always returns nil
func (w *NoOpStreamingLogWriter) WriteStatus(_ int, _ map[string][]string) error {
	return nil
}

// WriteAPIRequest is a no-op implementation that does nothing and always returns nil.
//
// Parameters:
//   - apiRequest: The API request data (ignored)
//
// Returns:
//   - error: Always returns nil
func (w *NoOpStreamingLogWriter) WriteAPIRequest(_ []byte) error {
	return nil
}

// WriteAPIResponse is a no-op implementation that does nothing and always returns nil.
//
// Parameters:
//   - apiResponse: The API response data (ignored)
//
// Returns:
//   - error: Always returns nil
func (w *NoOpStreamingLogWriter) WriteAPIResponse(_ []byte) error {
	return nil
}

// WriteAPIWebsocketTimeline is a no-op implementation that does nothing and always returns nil.
//
// Parameters:
//   - apiWebsocketTimeline: The upstream websocket event timeline (ignored)
//
// Returns:
//   - error: Always returns nil
func (w *NoOpStreamingLogWriter) WriteAPIWebsocketTimeline(_ []byte) error {
	return nil
}

func (w *NoOpStreamingLogWriter) SetFirstChunkTimestamp(_ time.Time) {}

// Close is a no-op implementation that does nothing and always returns nil.
//
// Returns:
//   - error: Always returns nil
func (w *NoOpStreamingLogWriter) Close() error { return nil }
