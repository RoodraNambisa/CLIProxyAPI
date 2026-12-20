// Package logging provides request logging functionality for the CLI Proxy API server.
// It handles capturing and storing detailed HTTP request and response data when enabled
// through configuration, supporting both regular and streaming responses.
package logging

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	log "github.com/sirupsen/logrus"
)

// RequestLogEnabledKey holds the full file logging decision for this Gin request.
// Standalone SDK callers without the middleware use their configuration instead.
const RequestLogEnabledKey = "REQUEST_LOG_ENABLED"

// UpstreamLogKey associates the upstream log and its release callbacks with Gin.
const UpstreamLogKey = "API_UPSTREAM_ATTEMPTS"

var (
	requestLogID            atomic.Uint64
	invalidLogFilenameChars = regexp.MustCompile(`[<>:"|?*\s\\]`)
	logFilenameHyphens      = regexp.MustCompile(`-+`)
)

// RequestLogger defines the interface for logging HTTP requests and responses.
// It provides methods for logging both regular and streaming HTTP request/response cycles.
type RequestLogger interface {
	// LogRequest logs a complete non-streaming request/response cycle.
	//
	// Parameters:
	//   - url: The request URL
	//   - method: The HTTP method
	//   - requestHeaders: The request headers
	//   - body: The request body
	//   - statusCode: The response status code
	//   - responseHeaders: The response headers
	//   - response: The raw response data
	//   - websocketTimeline: Optional downstream websocket event timeline
	//   - apiRequest: The API request data
	//   - apiResponse: The API response data
	//   - apiWebsocketTimeline: Optional upstream websocket event timeline
	//   - requestID: Optional request ID for log file naming
	//   - requestTimestamp: When the request was received
	//   - apiResponseTimestamp: When the API response was received
	//
	// Returns:
	//   - error: An error if logging fails, nil otherwise
	LogRequest(url, method string, requestHeaders map[string][]string, body []byte, statusCode int, responseHeaders map[string][]string, response, websocketTimeline, apiRequest, apiResponse, apiWebsocketTimeline []byte, apiResponseErrors []*interfaces.ErrorMessage, requestID string, requestTimestamp, apiResponseTimestamp time.Time) error

	// LogStreamingRequest initiates logging for a streaming request and returns a writer for chunks.
	//
	// Parameters:
	//   - url: The request URL
	//   - method: The HTTP method
	//   - headers: The request headers
	//   - body: The request body
	//   - requestID: Optional request ID for log file naming
	//
	// Returns:
	//   - StreamingLogWriter: A writer for streaming response chunks
	//   - error: An error if logging initialization fails, nil otherwise
	LogStreamingRequest(url, method string, headers map[string][]string, body []byte, requestID string) (StreamingLogWriter, error)

	// IsEnabled returns whether request logging is currently enabled.
	//
	// Returns:
	//   - bool: True if logging is enabled, false otherwise
	IsEnabled() bool
}

// StreamingLogWriter handles real-time logging of streaming response chunks.
// It provides methods for writing streaming response data asynchronously.
type StreamingLogWriter interface {
	// WriteChunkAsync writes a response chunk asynchronously (non-blocking).
	//
	// Parameters:
	//   - chunk: The response chunk to write
	WriteChunkAsync(chunk []byte)

	// WriteStatus writes the response status and headers to the log.
	//
	// Parameters:
	//   - status: The response status code
	//   - headers: The response headers
	//
	// Returns:
	//   - error: An error if writing fails, nil otherwise
	WriteStatus(status int, headers map[string][]string) error

	// WriteAPIRequest writes the upstream API request details to the log.
	// This should be called before WriteStatus to maintain proper log ordering.
	//
	// Parameters:
	//   - apiRequest: The API request data (typically includes URL, headers, body sent upstream)
	//
	// Returns:
	//   - error: An error if writing fails, nil otherwise
	WriteAPIRequest(apiRequest []byte) error

	// WriteAPIResponse writes the upstream API response details to the log.
	// This should be called after the streaming response is complete.
	//
	// Parameters:
	//   - apiResponse: The API response data
	//
	// Returns:
	//   - error: An error if writing fails, nil otherwise
	WriteAPIResponse(apiResponse []byte) error

	// WriteAPIWebsocketTimeline writes the upstream websocket timeline to the log.
	// This should be called when upstream communication happened over websocket.
	//
	// Parameters:
	//   - apiWebsocketTimeline: The upstream websocket event timeline
	//
	// Returns:
	//   - error: An error if writing fails, nil otherwise
	WriteAPIWebsocketTimeline(apiWebsocketTimeline []byte) error

	// SetFirstChunkTimestamp sets the TTFB timestamp captured when first chunk was received.
	//
	// Parameters:
	//   - timestamp: The time when first response chunk was received
	SetFirstChunkTimestamp(timestamp time.Time)

	// Close finalizes the log file and cleans up resources.
	//
	// Returns:
	//   - error: An error if closing fails, nil otherwise
	Close() error
}

// FileRequestLogger shares retention settings across frozen per-request views.
type FileRequestLogger struct {
	logsDir        string
	finalAuthIndex string
	flags          atomic.Uint32
	retention      *errorLogRetention
}

const (
	logFullRequests  uint32 = 1 << iota
	disableErrorLogs        // The legacy default is to retain errors.
)

type errorLogRetention struct {
	scheduled atomic.Bool
	dirty     atomic.Bool
	maxFiles  atomic.Int64
}

// NewFileRequestLogger creates a new file-based request logger.
//
// Parameters:
//   - enabled: Whether request logging should be enabled
//   - logsDir: The directory where log files should be stored (can be relative)
//   - configDir: The directory of the configuration file; when logsDir is
//     relative, it will be resolved relative to this directory
//   - errorLogsMaxFiles: Maximum number of error log files to retain (0 = no cleanup)
//
// Returns:
//   - *FileRequestLogger: A new file-based request logger instance
func NewFileRequestLogger(enabled bool, logsDir string, configDir string, errorLogsMaxFiles int) *FileRequestLogger {
	// Resolve logsDir relative to the configuration file directory when it's not absolute.
	if !filepath.IsAbs(logsDir) {
		// If configDir is provided, resolve logsDir relative to it.
		if configDir != "" {
			logsDir = filepath.Join(configDir, logsDir)
		}
	}
	l := &FileRequestLogger{logsDir: logsDir, retention: &errorLogRetention{}}
	l.SetLoggingPolicy(enabled, true)
	l.SetErrorLogsMaxFiles(errorLogsMaxFiles)
	return l
}

// ForRequest freezes the full/error policy together. A nil result requires no
// capture. Retention applies at publication time, even for long-lived streams.
func (l *FileRequestLogger) ForRequest() *FileRequestLogger {
	flags := l.flags.Load()
	if flags == disableErrorLogs {
		return nil
	}
	view := &FileRequestLogger{logsDir: l.logsDir, retention: l.retention}
	view.flags.Store(flags)
	return view
}

// WithFinalAuthIndex returns a private writer for one completed request.
// This is the final selected credential, not the identity of every retry.
func (l *FileRequestLogger) WithFinalAuthIndex(index string) *FileRequestLogger {
	if index == "" {
		return l
	}
	copy := &FileRequestLogger{logsDir: l.logsDir, retention: l.retention, finalAuthIndex: index}
	copy.flags.Store(l.flags.Load())
	return copy
}

// IsEnabled reports whether complete request logging is enabled.
func (l *FileRequestLogger) IsEnabled() bool {
	return l.flags.Load()&logFullRequests != 0
}

// SetLoggingPolicy publishes both switches at once when reloading configuration.
func (l *FileRequestLogger) SetLoggingPolicy(full, errorsEnabled bool) {
	var flags uint32
	if full {
		flags |= logFullRequests
	}
	if !errorsEnabled {
		flags |= disableErrorLogs
	}
	l.flags.Store(flags)
}

// SetEnabled changes full logging for new requests.
func (l *FileRequestLogger) SetEnabled(enabled bool) {
	if enabled {
		l.flags.Or(logFullRequests)
	} else {
		l.flags.And(^logFullRequests)
	}
}

// SetErrorLogging controls the dedicated error fallback when full logging is off.
func (l *FileRequestLogger) SetErrorLogging(enabled bool) {
	if enabled {
		l.flags.And(^disableErrorLogs)
	} else {
		l.flags.Or(disableErrorLogs)
	}
}

// SetErrorLogsMaxFiles updates the maximum number of error log files to retain.
func (l *FileRequestLogger) SetErrorLogsMaxFiles(maxFiles int) {
	if l.retention != nil {
		l.retention.maxFiles.Store(int64(maxFiles))
	}
}

// LogRequest logs a complete non-streaming request/response cycle to a file.
//
// Parameters:
//   - url: The request URL
//   - method: The HTTP method
//   - requestHeaders: The request headers
//   - body: The request body
//   - statusCode: The response status code
//   - responseHeaders: The response headers
//   - response: The raw response data
//   - apiRequest: The API request data
//   - apiResponse: The API response data
//   - requestID: Optional request ID for log file naming
//   - requestTimestamp: When the request was received
//   - apiResponseTimestamp: When the API response was received
//
// Returns:
//   - error: An error if logging fails, nil otherwise
func (l *FileRequestLogger) LogRequest(url, method string, requestHeaders map[string][]string, body []byte, statusCode int, responseHeaders map[string][]string, response, websocketTimeline, apiRequest, apiResponse, apiWebsocketTimeline []byte, apiResponseErrors []*interfaces.ErrorMessage, requestID string, requestTimestamp, apiResponseTimestamp time.Time) error {
	return l.logRequest(url, method, requestHeaders, body, statusCode, responseHeaders, response, websocketTimeline, apiRequest, apiResponse, apiWebsocketTimeline, apiResponseErrors, false, requestID, requestTimestamp, apiResponseTimestamp)
}

// LogRequestWithOptions logs a request with optional forced logging behavior.
// The force flag allows writing error logs even when regular request logging is disabled.
func (l *FileRequestLogger) LogRequestWithOptions(url, method string, requestHeaders map[string][]string, body []byte, statusCode int, responseHeaders map[string][]string, response, websocketTimeline, apiRequest, apiResponse, apiWebsocketTimeline []byte, apiResponseErrors []*interfaces.ErrorMessage, force bool, requestID string, requestTimestamp, apiResponseTimestamp time.Time) error {
	return l.logRequest(url, method, requestHeaders, body, statusCode, responseHeaders, response, websocketTimeline, apiRequest, apiResponse, apiWebsocketTimeline, apiResponseErrors, force, requestID, requestTimestamp, apiResponseTimestamp)
}

func (l *FileRequestLogger) logRequest(url, method string, requestHeaders map[string][]string, body []byte, statusCode int, responseHeaders map[string][]string, response, websocketTimeline, apiRequest, apiResponse, apiWebsocketTimeline []byte, apiResponseErrors []*interfaces.ErrorMessage, force bool, requestID string, requestTimestamp, apiResponseTimestamp time.Time) error {
	flags := l.flags.Load()
	errorOnly := flags&logFullRequests == 0
	if errorOnly && (!force || flags&disableErrorLogs != 0) {
		return nil
	}
	if errEnsure := l.ensureLogsDir(); errEnsure != nil {
		return fmt.Errorf("failed to create logs directory: %w", errEnsure)
	}
	filename := l.generateFilename(url, requestID)
	if errorOnly {
		filename = "error-" + filename
	}

	responseToWrite, decompressErr := l.decompressResponse(responseHeaders, response)
	if decompressErr != nil {
		responseToWrite = response
	}
	// The synchronous writer already owns a stable view of both bodies.
	errWrite := publishRequestLog(filepath.Join(l.logsDir, filename), func(w io.Writer) error {
		return l.writeNonStreamingLog(w, url, method, requestHeaders, body, "",
			websocketTimeline, apiRequest, apiResponse, apiWebsocketTimeline, apiResponseErrors,
			statusCode, responseHeaders, responseToWrite, decompressErr, requestTimestamp, apiResponseTimestamp)
	})
	if errWrite != nil {
		return errWrite
	}
	if errorOnly {
		l.retention.schedule(l.logsDir)
	}
	return nil
}

// LogStreamingRequest initiates logging for a streaming request.
//
// Parameters:
//   - url: The request URL
//   - method: The HTTP method
//   - headers: The request headers
//   - body: The request body
//   - requestID: Optional request ID for log file naming
//
// Returns:
//   - StreamingLogWriter: A writer for streaming response chunks
//   - error: An error if logging initialization fails, nil otherwise
func (l *FileRequestLogger) LogStreamingRequest(url, method string, headers map[string][]string, body []byte, requestID string) (StreamingLogWriter, error) {
	if !l.IsEnabled() {
		return &NoOpStreamingLogWriter{}, nil
	}

	// Ensure logs directory exists
	if err := l.ensureLogsDir(); err != nil {
		return nil, fmt.Errorf("failed to create logs directory: %w", err)
	}

	// Generate filename with request ID
	filename := l.generateFilename(url, requestID)
	filePath := filepath.Join(l.logsDir, filename)

	requestHeaders := http.Header(headers).Clone()

	requestBodyPath, errTemp := l.writeRequestBodyTempFile(body)
	if errTemp != nil {
		return nil, fmt.Errorf("failed to create request body temp file: %w", errTemp)
	}

	responseBodyFile, errCreate := os.CreateTemp(l.logsDir, "response-body-*.tmp")
	if errCreate != nil {
		if requestBodyPath != "" {
			_ = os.Remove(requestBodyPath)
		}
		return nil, fmt.Errorf("failed to create response body temp file: %w", errCreate)
	}
	responseBodyPath := responseBodyFile.Name()

	// Create streaming writer
	writer := &FileStreamingLogWriter{
		logFilePath:      filePath,
		url:              url,
		method:           method,
		timestamp:        time.Now(),
		requestHeaders:   requestHeaders,
		requestBodyPath:  requestBodyPath,
		responseBodyPath: responseBodyPath,
		responseBodyFile: responseBodyFile,
		spool:            bufio.NewWriter(responseBodyFile),
	}

	return writer, nil
}

// generateErrorFilename creates a filename with an error prefix to differentiate forced error logs.
func (l *FileRequestLogger) generateErrorFilename(url string, requestID ...string) string {
	return fmt.Sprintf("error-%s", l.generateFilename(url, requestID...))
}

// ensureLogsDir creates the logs directory if it doesn't exist.
//
// Returns:
//   - error: An error if directory creation fails, nil otherwise
func (l *FileRequestLogger) ensureLogsDir() error {
	return os.MkdirAll(l.logsDir, 0755)
}

// generateFilename creates a sanitized filename from the URL path and current timestamp.
// Format: v1-responses-2025-12-23T195811-a1b2c3d4.log
//
// Parameters:
//   - url: The request URL
//   - requestID: Optional request ID to include in filename
//
// Returns:
//   - string: A sanitized filename for the log file
func (l *FileRequestLogger) generateFilename(url string, requestID ...string) string {
	// Extract path from URL
	path, _, _ := strings.Cut(url, "?")

	// Remove leading slash
	if strings.HasPrefix(path, "/") {
		path = path[1:]
	}

	// Sanitize path for filename
	sanitized := l.sanitizeForFilename(path)

	// Add timestamp
	timestamp := time.Now().Format("2006-01-02T150405")

	// Use request ID if provided, otherwise use sequential ID
	var idPart string
	if len(requestID) > 0 && requestID[0] != "" {
		idPart = requestID[0]
	} else {
		id := requestLogID.Add(1)
		idPart = fmt.Sprintf("%d", id)
	}

	// Retain the whole ID for download by suffix, even on long model paths.
	// Reserve the error prefix so regular and error logs use the same stem.
	const maxComponent = 255
	limit := maxComponent - len("error---.log") - len(timestamp) - len(idPart)
	if limit > 0 && len(sanitized) > limit {
		for limit > 0 && !utf8.RuneStart(sanitized[limit]) {
			limit--
		}
		sanitized = sanitized[:limit]
	}
	return fmt.Sprintf("%s-%s-%s.log", sanitized, timestamp, idPart)
}

// sanitizeForFilename replaces characters that are not safe for filenames.
//
// Parameters:
//   - path: The path to sanitize
//
// Returns:
//   - string: A sanitized filename
func (l *FileRequestLogger) sanitizeForFilename(path string) string {
	// Replace slashes with hyphens
	sanitized := strings.ReplaceAll(path, "/", "-")

	// Replace colons with hyphens
	sanitized = strings.ReplaceAll(sanitized, ":", "-")

	// Replace other problematic characters with hyphens
	sanitized = invalidLogFilenameChars.ReplaceAllString(sanitized, "-")

	// Remove multiple consecutive hyphens
	sanitized = logFilenameHyphens.ReplaceAllString(sanitized, "-")

	// Remove leading/trailing hyphens
	sanitized = strings.Trim(sanitized, "-")

	// Handle empty result
	if sanitized == "" {
		sanitized = "root"
	}

	return sanitized
}

// Coalesce bursts of failed requests. No directory enumeration, cleanup mutex
// or blocking enqueue is allowed on the request path. Only one cleanup timer
// per recorder can be active, including while a previous walk is in progress.
func (p *errorLogRetention) schedule(dir string) {
	if p == nil || p.maxFiles.Load() <= 0 {
		return
	}
	p.dirty.Store(true)
	if !p.scheduled.CompareAndSwap(false, true) {
		return
	}
	time.AfterFunc(200*time.Millisecond, func() {
		p.dirty.Store(false)
		if limit := p.maxFiles.Load(); limit > 0 {
			_, err := pruneLogs(context.Background(), dir, "", []LogPrunePolicy{{Kind: LogError, maxFiles: int(limit)}}, time.Now(), false, "")
			if err != nil && !os.IsNotExist(err) {
				log.WithError(err).Warn("failed to clean up old error logs")
			}
		}
		p.scheduled.Store(false)
		if p.dirty.Load() {
			p.schedule(dir)
		}
	})
}

func (l *FileRequestLogger) writeRequestBodyTempFile(body []byte) (string, error) {
	if len(body) == 0 {
		return "", nil
	}
	tmpFile, errCreate := os.CreateTemp(l.logsDir, "request-body-*.tmp")
	if errCreate != nil {
		return "", errCreate
	}
	tmpPath := tmpFile.Name()

	if _, errCopy := io.Copy(tmpFile, bytes.NewReader(body)); errCopy != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return "", errCopy
	}
	if errClose := tmpFile.Close(); errClose != nil {
		_ = os.Remove(tmpPath)
		return "", errClose
	}
	return tmpPath, nil
}
