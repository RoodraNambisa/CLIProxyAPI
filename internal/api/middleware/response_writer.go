// Package middleware provides Gin HTTP middleware for the CLI Proxy API server.
// It includes a sophisticated response writer wrapper designed to capture and log request and response data,
// including support for streaming responses, without impacting latency.
package middleware

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

const requestBodyOverrideContextKey = "REQUEST_BODY_OVERRIDE"
const responseBodyOverrideContextKey = "RESPONSE_BODY_OVERRIDE"
const websocketTimelineOverrideContextKey = "WEBSOCKET_TIMELINE_OVERRIDE"
const requestLogContextMutexKey = "REQUEST_LOG_CONTEXT_MUTEX"

// RequestInfo holds essential details of an incoming HTTP request for logging purposes.
type RequestInfo struct {
	cacheLogRedactor  *util.PromptCacheLogRedactor
	mu                sync.RWMutex
	releaseMu         sync.Mutex
	releaseGeneration uint64
	unregister        func()
	URL               string              // URL is the request URL.
	Method            string              // Method is the HTTP method (e.g., GET, POST).
	Headers           map[string][]string // Headers contains the request headers.
	Body              []byte              // Body is the raw request body.
	RequestID         string              // RequestID is the unique identifier for the request.
	Timestamp         time.Time           // Timestamp is when the request was received.
	StreamHint        bool                // StreamHint records whether the original request body asked for streaming.
}

func (r *RequestInfo) BodyBytes() []byte {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.cacheLogRedactor != nil {
		return []byte(r.cacheLogRedactor.Redact(string(r.Body)))
	}
	return bytes.Clone(r.Body)
}

// The body is replaced, never mutated, by release callbacks. File writers
// may borrow a snapshot while writing a section without cloning it again.
func (r *RequestInfo) bodyView() []byte {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.Body
}

func (r *RequestInfo) logRedactor() *util.PromptCacheLogRedactor {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.cacheLogRedactor
}

func (w *ResponseWriterWrapper) SetPromptCacheLogRedactor(redactor *util.PromptCacheLogRedactor) {
	if w == nil || w.requestInfo == nil || redactor == nil {
		return
	}
	w.requestInfo.mu.Lock()
	defer w.requestInfo.mu.Unlock()
	if w.requestInfo.cacheLogRedactor == nil {
		w.requestInfo.cacheLogRedactor = redactor
	}
}

func (r *RequestInfo) SetBody(body []byte) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Body = bytes.Clone(body)
}

// BindRequestBodyReleaseController moves the request-log body callback to ctrl.
// ChatGPT Web may replace a disabled or log-only controller with a real one
// after provider selection.
func (r *RequestInfo) BindRequestBodyReleaseController(ctrl *cliproxyexecutor.RequestBodyReleaseController) {
	if r == nil {
		return
	}
	r.releaseMu.Lock()
	r.releaseGeneration++
	generation := r.releaseGeneration
	unregisterPrevious := r.unregister
	r.unregister = nil
	r.releaseMu.Unlock()

	if unregisterPrevious != nil {
		unregisterPrevious()
	}
	if ctrl == nil {
		return
	}
	unregister := ctrl.RegisterReleaseCallback(func(placeholder []byte) {
		r.releaseMu.Lock()
		defer r.releaseMu.Unlock()
		if r.releaseGeneration == generation {
			r.SetBody(placeholder)
		}
	})

	r.releaseMu.Lock()
	if r.releaseGeneration == generation {
		r.unregister = unregister
		r.releaseMu.Unlock()
		return
	}
	r.releaseMu.Unlock()
	unregister()
}

// ResponseWriterWrapper wraps the standard gin.ResponseWriter to intercept and log response data.
// It is designed to handle both standard and streaming responses, ensuring that logging operations do not block the client response.
type ResponseWriterWrapper struct {
	gin.ResponseWriter
	body                *bytes.Buffer              // body is a buffer to store the response body for non-streaming responses.
	isStreaming         bool                       // isStreaming indicates whether the response is a streaming type (e.g., text/event-stream).
	streamWriter        logging.StreamingLogWriter // streamWriter is a writer for handling streaming log entries.
	chunkChannel        chan []byte                // chunkChannel is a channel for asynchronously passing response chunks to the logger.
	streamDone          chan struct{}              // streamDone signals when the streaming goroutine completes.
	logger              logging.RequestLogger      // logger is the instance of the request logger service.
	requestInfo         *RequestInfo               // requestInfo holds the details of the original request.
	statusCode          int                        // statusCode stores the HTTP status code of the response.
	headers             map[string][]string        // headers stores the response headers.
	logOnErrorOnly      bool                       // logOnErrorOnly enables logging only when an error response is detected.
	firstChunkTimestamp time.Time
	frozen              bool
	committed           bool
	finished            bool
	streamErr           error
	droppedChunks       int64
	droppedBytes        int64
}

// NewResponseWriterWrapper creates and initializes a new ResponseWriterWrapper.
// It takes the original gin.ResponseWriter, a logger instance, and request information.
//
// Parameters:
//   - w: The original gin.ResponseWriter to wrap.
//   - logger: The logging service to use for recording requests.
//   - requestInfo: The pre-captured information about the incoming request.
//
// Returns:
//   - A pointer to a new ResponseWriterWrapper.
func NewResponseWriterWrapper(w gin.ResponseWriter, logger logging.RequestLogger, requestInfo *RequestInfo) *ResponseWriterWrapper {
	wrapper := newResponseWriterWrapper(w, snapshotRequestLogger(logger), requestInfo)
	if file, ok := wrapper.logger.(*logging.FileRequestLogger); ok {
		wrapper.frozen = true
		wrapper.logOnErrorOnly = !file.IsEnabled()
	}
	return wrapper
}

func newResponseWriterWrapper(w gin.ResponseWriter, logger logging.RequestLogger, info *RequestInfo) *ResponseWriterWrapper {
	return &ResponseWriterWrapper{ResponseWriter: w, logger: logger, requestInfo: info}
}

func (w *ResponseWriterWrapper) fullLogging() bool {
	if w.frozen {
		return !w.logOnErrorOnly
	}
	return w.logger != nil && w.logger.IsEnabled()
}

// BindRequestBodyReleaseController keeps the captured request-log body attached
// when a handler replaces the request's release controller.
func (w *ResponseWriterWrapper) BindRequestBodyReleaseController(ctrl *cliproxyexecutor.RequestBodyReleaseController) {
	if w == nil || w.requestInfo == nil {
		return
	}
	w.requestInfo.BindRequestBodyReleaseController(ctrl)
}

// Always forward first. Logging sees only bytes accepted by the wrapped writer.
func (w *ResponseWriterWrapper) Write(data []byte) (int, error) {
	n, err := w.ResponseWriter.Write(data)
	w.observeCommit()
	if n > 0 && !w.finished {
		data = data[:min(n, len(data))]
		if w.isStreaming {
			if w.reserveChunk(len(data)) {
				w.chunkChannel <- bytes.Clone(data)
			}
		} else if w.shouldBufferResponseBody() {
			w.responseBuffer().Write(data)
		}
	}
	return n, err
}

func (w *ResponseWriterWrapper) WriteString(data string) (int, error) {
	n, err := w.ResponseWriter.WriteString(data)
	w.observeCommit()
	if n > 0 && !w.finished {
		data = data[:min(n, len(data))]
		if w.isStreaming {
			if w.reserveChunk(len(data)) {
				w.chunkChannel <- []byte(data)
			}
		} else if w.shouldBufferResponseBody() {
			w.responseBuffer().WriteString(data)
		}
	}
	return n, err
}

func (w *ResponseWriterWrapper) responseBuffer() *bytes.Buffer {
	if w.body == nil {
		w.body = &bytes.Buffer{}
	}
	return w.body
}

func (w *ResponseWriterWrapper) shouldBufferResponseBody() bool {
	if w.fullLogging() {
		return true
	}
	if !w.logOnErrorOnly {
		return false
	}
	status := w.statusCode
	if status == 0 {
		status = w.ResponseWriter.Status()
	}
	return status >= http.StatusBadRequest && status != statusClientCanceled
}

func (w *ResponseWriterWrapper) WriteHeader(statusCode int) {
	w.ResponseWriter.WriteHeader(statusCode)
	if w.committed || w.finished {
		return
	}
	w.statusCode = w.ResponseWriter.Status()
	// Gin can stage a status before the final content type is known. Standalone
	// wrappers historically opened explicit SSE streams at WriteHeader.
	if !w.frozen {
		if contentType := w.ResponseWriter.Header().Get("Content-Type"); contentType != "" && w.detectStreaming(contentType) {
			w.observeCommit()
		}
	}
}

func (w *ResponseWriterWrapper) WriteHeaderNow() {
	w.ResponseWriter.WriteHeaderNow()
	w.observeCommit()
}

func (w *ResponseWriterWrapper) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *ResponseWriterWrapper) Flush() { _ = w.FlushError() }

func (w *ResponseWriterWrapper) FlushError() error {
	err := http.NewResponseController(w.ResponseWriter).Flush()
	w.observeCommit()
	return err
}

// Implicit 200, WriteString, Flush and WriteHeaderNow must all take the same
// path. Snapshot headers once; a long SSE stream must not clone them per frame.
func (w *ResponseWriterWrapper) observeCommit() {
	if w.committed || w.finished {
		return
	}
	w.committed = true
	w.statusCode = w.ResponseWriter.Status()
	if !w.fullLogging() || w.requestInfo == nil {
		return
	}
	headers := w.ResponseWriter.Header()
	if !w.detectStreaming(headers.Get("Content-Type")) {
		return
	}
	w.headers = headers.Clone()
	w.isStreaming = true
	w.chunkChannel = make(chan []byte, 100)
	w.streamDone = make(chan struct{})
	if !w.frozen {
		w.openStream()
	}
	go w.processStreamingChunks(w.streamDone)
}

func (w *ResponseWriterWrapper) openStream() {
	info := w.requestInfo
	redactor := info.logRedactor()
	var body []byte
	if _, file := w.logger.(*logging.FileRequestLogger); !file {
		body = info.BodyBytes()
	}
	w.streamWriter, w.streamErr = w.logger.LogStreamingRequest(info.URL, info.Method,
		redactor.Headers(info.Headers), body, info.RequestID)
	if w.streamErr != nil {
		return
	}
	if w.streamWriter == nil {
		w.streamErr = errors.New("request logger returned an empty stream")
		return
	}
	w.streamErr = w.streamWriter.WriteStatus(w.statusCode, redactor.Headers(w.headers))
}

// Gin has a single response producer. Once capacity is reserved only the
// consumer can change the queue length, so a rejected write allocates nothing.
func (w *ResponseWriterWrapper) reserveChunk(size int) bool {
	if w.firstChunkTimestamp.IsZero() {
		w.firstChunkTimestamp = time.Now()
	}
	select {
	case <-w.streamDone:
		// The sink failed. Do not retain data for a stopped worker.
		return false
	default:
	}
	if len(w.chunkChannel) == cap(w.chunkChannel) || (w.droppedChunks > 0 && w.requestInfo.logRedactor() != nil) {
		w.droppedChunks++
		w.droppedBytes += int64(size)
		return false
	}
	return true
}

// detectStreaming determines if a response should be treated as a streaming response.
// It checks for a "text/event-stream" Content-Type or a '"stream": true'
// field in the original request body.
func (w *ResponseWriterWrapper) detectStreaming(contentType string) bool {
	// Check Content-Type for Server-Sent Events
	mediaType, _, _ := strings.Cut(contentType, ";")
	if strings.EqualFold(strings.TrimSpace(mediaType), "text/event-stream") {
		return true
	}

	// If a concrete Content-Type is already set (e.g., application/json for error responses),
	// treat it as non-streaming instead of inferring from the request payload.
	if strings.TrimSpace(contentType) != "" {
		return false
	}

	// Only fall back to request payload hints when Content-Type is not set yet.
	if w.requestInfo != nil {
		return w.requestInfo.StreamHint
	}

	return false
}

// Both file creation and chunk redaction are off the forwarding path. The
// worker owns streamWriter and streamErr until streamDone is closed.
func (w *ResponseWriterWrapper) processStreamingChunks(done chan struct{}) {
	defer func() {
		if recover() != nil {
			w.streamErr = errors.New("request log stream writer panicked")
		}
		close(done)
	}()
	if w.frozen {
		w.openStream()
	}
	if w.streamErr != nil {
		return
	}
	redactor := w.requestInfo.logRedactor().Stream()
	write := func(data []byte) {
		if len(data) == 0 {
			return
		}
		if file, ok := w.streamWriter.(*logging.FileStreamingLogWriter); ok {
			w.streamErr = file.WriteChunk(data)
			return
		}
		w.streamWriter.WriteChunkAsync(data)
	}
	for chunk := range w.chunkChannel {
		write(redactor.Write(chunk, false))
		if w.streamErr != nil {
			return
		}
	}
	// Never emit an undecidable fragment of a protected key after a gap.
	if w.droppedChunks == 0 {
		write(redactor.Write(nil, true))
	} else {
		write(fmt.Appendf(nil, "\n[REQUEST LOG GAP: dropped %d chunks (%d bytes) from the response queue]\n", w.droppedChunks, w.droppedBytes))
	}
}

func redactLogBytes(redactor *util.PromptCacheLogRedactor, data []byte) []byte {
	if redactor == nil || len(data) == 0 {
		return data
	}
	return []byte(redactor.Redact(string(data)))
}

// Finalize drains a started stream even after a hot reload or downstream error.
func (w *ResponseWriterWrapper) Finalize(c *gin.Context) error {
	if w.finished || w.logger == nil {
		return nil
	}
	w.finished = true
	if w.isStreaming {
		if w.chunkChannel != nil {
			close(w.chunkChannel)
		}
		if w.streamDone != nil {
			<-w.streamDone
		}
		w.chunkChannel, w.streamDone = nil, nil
		writer := w.streamWriter
		w.streamWriter = nil
		if writer == nil {
			return w.streamErr
		}
		writer.SetFirstChunkTimestamp(w.firstChunkTimestamp)
		redactor := w.requestInfo.logRedactor()
		if file, ok := writer.(*logging.FileStreamingLogWriter); ok {
			raw, _ := c.Get("API_RESPONSE_ERROR")
			apiErrors, _ := raw.([]*interfaces.ErrorMessage)
			return errors.Join(w.streamErr, file.CloseWithSections(logging.FileStreamSections{
				FinalAuthIndex:       logging.FinalRequestAuthIndex(c.Request),
				RequestBody:          redactLogBytes(redactor, w.extractRequestBody(c)),
				ResponseOverride:     redactLogBytes(redactor, extractBodyOverride(c, responseBodyOverrideContextKey)),
				APIRequest:           redactLogBytes(redactor, w.extractAPIRequest(c)),
				APIResponse:          redactLogBytes(redactor, w.extractAPIResponse(c)),
				APIWebsocketTimeline: redactLogBytes(redactor, w.extractAPIWebsocketTimeline(c)),
				APIResponseErrors:    redactLogErrors(redactor, apiErrors),
			}))
		}
		if data := w.extractAPIRequest(c); len(data) > 0 {
			w.streamErr = errors.Join(w.streamErr, writer.WriteAPIRequest(redactLogBytes(redactor, data)))
		}
		if data := w.extractAPIResponse(c); len(data) > 0 {
			w.streamErr = errors.Join(w.streamErr, writer.WriteAPIResponse(redactLogBytes(redactor, data)))
		}
		if data := w.extractAPIWebsocketTimeline(c); len(data) > 0 {
			w.streamErr = errors.Join(w.streamErr, writer.WriteAPIWebsocketTimeline(redactLogBytes(redactor, data)))
		}
		return errors.Join(w.streamErr, writer.Close())
	}

	status := w.statusCode
	if status == 0 {
		status = w.ResponseWriter.Status()
	}
	raw, _ := c.Get("API_RESPONSE_ERROR")
	apiErrors, _ := raw.([]*interfaces.ErrorMessage)
	forceLog := !w.fullLogging()
	if forceLog && (!w.logOnErrorOnly || !hasActionableResponseError(status, apiErrors)) {
		return nil
	}
	if file, ok := w.logger.(*logging.FileRequestLogger); ok {
		w.logger = file.WithFinalAuthIndex(logging.FinalRequestAuthIndex(c.Request))
	}
	return w.logRequest(w.extractRequestBody(c), status, w.ResponseWriter.Header().Clone(),
		w.extractResponseBody(c), w.extractWebsocketTimeline(c), w.extractAPIRequest(c),
		w.extractAPIResponse(c), w.extractAPIWebsocketTimeline(c), w.extractAPIResponseTimestamp(c),
		apiErrors, forceLog)
}

func requestLogSection(c *gin.Context, key string) []byte {
	if c == nil {
		return nil
	}
	unlock := requestLogContextRLock(c)
	defer unlock()
	raw, _ := c.Get(key)
	data, _ := raw.([]byte)
	return data
}

func (w *ResponseWriterWrapper) extractAPIRequest(c *gin.Context) []byte {
	return requestLogSection(c, "API_REQUEST")
}

func (w *ResponseWriterWrapper) extractAPIResponse(c *gin.Context) []byte {
	return requestLogSection(c, "API_RESPONSE")
}

func (w *ResponseWriterWrapper) extractAPIWebsocketTimeline(c *gin.Context) []byte {
	data := requestLogSection(c, "API_WEBSOCKET_TIMELINE")
	if _, file := w.logger.(*logging.FileRequestLogger); file {
		return data
	}
	return bytes.Clone(data)
}

func (w *ResponseWriterWrapper) extractAPIResponseTimestamp(c *gin.Context) time.Time {
	unlock := requestLogContextRLock(c)
	defer unlock()
	ts, isExist := c.Get("API_RESPONSE_TIMESTAMP")
	if !isExist {
		return time.Time{}
	}
	if t, ok := ts.(time.Time); ok {
		return t
	}
	return time.Time{}
}

func (w *ResponseWriterWrapper) extractRequestBody(c *gin.Context) []byte {
	if body := extractBodyOverride(c, requestBodyOverrideContextKey); len(body) > 0 {
		return body
	}
	if w.requestInfo != nil {
		if _, file := w.logger.(*logging.FileRequestLogger); file {
			return w.requestInfo.bodyView()
		}
		return bytes.Clone(w.requestInfo.bodyView())
	}
	return nil
}

func (w *ResponseWriterWrapper) extractResponseBody(c *gin.Context) []byte {
	if body := extractBodyOverride(c, responseBodyOverrideContextKey); len(body) > 0 {
		return body
	}
	if w.body == nil || w.body.Len() == 0 {
		return nil
	}
	return w.body.Bytes()
}

func (w *ResponseWriterWrapper) extractWebsocketTimeline(c *gin.Context) []byte {
	// The handler publishes its finished timeline as immutable bytes. Borrow
	// those bytes during file assembly and keep the SDK's copy semantics.
	if _, file := w.logger.(*logging.FileRequestLogger); file {
		if data := requestLogSection(c, websocketTimelineOverrideContextKey); len(data) > 0 {
			return data
		}
	}
	return extractBodyOverride(c, websocketTimelineOverrideContextKey)
}

func extractBodyOverride(c *gin.Context, key string) []byte {
	if c == nil {
		return nil
	}
	unlock := requestLogContextRLock(c)
	defer unlock()
	bodyOverride, isExist := c.Get(key)
	if !isExist {
		return nil
	}
	switch value := bodyOverride.(type) {
	case []byte:
		if len(value) > 0 {
			return bytes.Clone(value)
		}
	case string:
		if strings.TrimSpace(value) != "" {
			return []byte(value)
		}
	}
	return nil
}

func ensureRequestLogContextMutex(c *gin.Context) *sync.RWMutex {
	if c == nil {
		return nil
	}
	if raw, exists := c.Get(requestLogContextMutexKey); exists {
		if mu, ok := raw.(*sync.RWMutex); ok && mu != nil {
			return mu
		}
	}
	mu := &sync.RWMutex{}
	c.Set(requestLogContextMutexKey, mu)
	return mu
}

func requestLogContextRLock(c *gin.Context) func() {
	mu := ensureRequestLogContextMutex(c)
	if mu == nil {
		return func() {}
	}
	mu.RLock()
	return mu.RUnlock
}

func redactLogErrors(redactor *util.PromptCacheLogRedactor, apiResponseErrors []*interfaces.ErrorMessage) []*interfaces.ErrorMessage {
	if redactor == nil || len(apiResponseErrors) == 0 {
		return apiResponseErrors
	}
	maskedErrors := make([]*interfaces.ErrorMessage, len(apiResponseErrors))
	for i, original := range apiResponseErrors {
		if original == nil {
			continue
		}
		copyError := *original
		if original.Error != nil {
			copyError.Error = errors.New(redactor.Redact(original.Error.Error()))
		}
		copyError.Addon = redactor.Headers(original.Addon)
		maskedErrors[i] = &copyError
	}
	return maskedErrors
}

func (w *ResponseWriterWrapper) logRequest(requestBody []byte, statusCode int, headers map[string][]string, body, websocketTimeline, apiRequestBody, apiResponseBody, apiWebsocketTimeline []byte, apiResponseTimestamp time.Time, apiResponseErrors []*interfaces.ErrorMessage, forceLog bool) error {
	if w.requestInfo == nil {
		return nil
	}
	redactor := w.requestInfo.logRedactor()
	requestHeaders := w.requestInfo.Headers
	if redactor != nil {
		requestHeaders = redactor.Headers(requestHeaders)
		headers = redactor.Headers(headers)
		for _, data := range []*[]byte{&requestBody, &body, &websocketTimeline, &apiRequestBody, &apiResponseBody, &apiWebsocketTimeline} {
			*data = redactLogBytes(redactor, *data)
		}
		apiResponseErrors = redactLogErrors(redactor, apiResponseErrors)
	}

	if loggerWithOptions, ok := w.logger.(interface {
		LogRequestWithOptions(string, string, map[string][]string, []byte, int, map[string][]string, []byte, []byte, []byte, []byte, []byte, []*interfaces.ErrorMessage, bool, string, time.Time, time.Time) error
	}); ok {
		return loggerWithOptions.LogRequestWithOptions(
			w.requestInfo.URL,
			w.requestInfo.Method,
			requestHeaders,
			requestBody,
			statusCode,
			headers,
			body,
			websocketTimeline,
			apiRequestBody,
			apiResponseBody,
			apiWebsocketTimeline,
			apiResponseErrors,
			forceLog,
			w.requestInfo.RequestID,
			w.requestInfo.Timestamp,
			apiResponseTimestamp,
		)
	}

	return w.logger.LogRequest(
		w.requestInfo.URL,
		w.requestInfo.Method,
		requestHeaders,
		requestBody,
		statusCode,
		headers,
		body,
		websocketTimeline,
		apiRequestBody,
		apiResponseBody,
		apiWebsocketTimeline,
		apiResponseErrors,
		w.requestInfo.RequestID,
		w.requestInfo.Timestamp,
		apiResponseTimestamp,
	)
}
