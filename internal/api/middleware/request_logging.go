// Package middleware provides HTTP middleware components for the CLI Proxy API server.
// This file contains the request logging middleware that captures comprehensive
// request and response data when enabled through configuration.
package middleware

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

const maxErrorOnlyCapturedRequestBodyBytes int64 = 1 << 20 // 1 MiB

// RequestBodyReleaseConfigProvider returns the current request body release configuration.
type RequestBodyReleaseConfigProvider func() config.RequestBodyReleaseConfig

// RequestLoggingMiddleware creates a Gin middleware that logs HTTP requests and responses.
// It captures detailed information about the request and response, including headers and body,
// and uses the provided RequestLogger to record this data. When full request logging is disabled,
// body capture is limited to small known-size payloads to avoid large per-request memory spikes.
func RequestLoggingMiddleware(logger logging.RequestLogger, releaseProviders ...RequestBodyReleaseConfigProvider) gin.HandlerFunc {
	return func(c *gin.Context) {
		if logger == nil {
			c.Next()
			return
		}

		if shouldSkipMethodForRequestLogging(c.Request) {
			c.Next()
			return
		}

		path := c.Request.URL.Path
		if (util.IsRetiredAmpPath(path) || util.IsRetiredGeminiCLIPath(path)) && c.FullPath() == "" {
			c.Next()
			return
		}
		if !shouldLogRequest(path) || (path == "/v1/realtime/client_secrets" || path == "/v1/audio/speech") && (c.Request.Header.Get("X-CPA-Media-Channel") != "" || c.Request.URL.Query().Has("cpa_channel")) {
			c.Next()
			return
		}
		// Do not mutate the logger captured by the shared Gin handler.
		requestLogger := snapshotRequestLogger(logger)
		enabled := requestLogger != nil && requestLogger.IsEnabled()
		c.Set(logging.RequestLogEnabledKey, enabled)
		if requestLogger == nil {
			c.Next()
			return
		}
		mu := ensureRequestLogContextMutex(c)
		releaseCfg := config.RequestBodyReleaseConfig{}
		if len(releaseProviders) > 0 && releaseProviders[0] != nil {
			releaseCfg = config.NormalizeRequestBodyRelease(releaseProviders[0]())
		}
		info, err := captureRequestInfo(c, shouldCaptureRequestBody(enabled, c.Request), releaseCfg)
		if err != nil {
			c.Set(logging.RequestLogEnabledKey, false)
			c.Next()
			return
		}
		wrapper := newResponseWriterWrapper(c.Writer, requestLogger, info)
		wrapper.frozen = true
		wrapper.logOnErrorOnly = !enabled
		c.Writer = wrapper
		defer func() {
			info.BindRequestBodyReleaseController(nil)
			mu.Lock()
			defer mu.Unlock()
			if raw, ok := c.Get(logging.UpstreamLogKey); ok {
				if entry, ok := raw.(interface{ DetachRequestLog() }); ok {
					entry.DetachRequestLog()
				}
			}
		}()
		defer finalizeRequestLog(wrapper, c)
		c.Next()
	}
}

// Isolate a failing custom sink without intercepting panics from the handler.
func finalizeRequestLog(wrapper *ResponseWriterWrapper, c *gin.Context) {
	defer func() {
		if recover() != nil {
			log.Warn("request logger panicked during finalization")
		}
	}()
	if err := wrapper.Finalize(c); err != nil {
		log.WithError(err).Warn("failed to finalize request log")
	}
}

func snapshotRequestLogger(logger logging.RequestLogger) logging.RequestLogger {
	if file, ok := logger.(*logging.FileRequestLogger); ok {
		if file != nil {
			if snapshot := file.ForRequest(); snapshot != nil {
				return snapshot
			}
		}
		return nil
	}
	return logger
}

func shouldSkipMethodForRequestLogging(req *http.Request) bool {
	if req == nil {
		return true
	}
	if req.Method != http.MethodGet {
		return false
	}
	return !isResponsesWebsocketUpgrade(req)
}

func isResponsesWebsocketUpgrade(req *http.Request) bool {
	if req == nil || req.URL == nil {
		return false
	}
	if req.URL.Path != "/v1/responses" && req.URL.Path != "/backend-api/codex/responses" {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(req.Header.Get("Upgrade")), "websocket")
}

func shouldCaptureRequestBody(loggerEnabled bool, req *http.Request) bool {
	if loggerEnabled {
		return true
	}
	if req == nil || req.Body == nil {
		return false
	}
	contentType := strings.ToLower(strings.TrimSpace(req.Header.Get("Content-Type")))
	if strings.HasPrefix(contentType, "multipart/form-data") {
		return false
	}
	if req.ContentLength <= 0 {
		return false
	}
	return req.ContentLength <= maxErrorOnlyCapturedRequestBodyBytes
}

// captureRequestInfo extracts relevant information from the incoming HTTP request.
// It captures the URL, method, headers, and body. The request body is read and then
// restored so that it can be processed by subsequent handlers.
func captureRequestInfo(c *gin.Context, captureBody bool, releaseCfg config.RequestBodyReleaseConfig) (*RequestInfo, error) {
	// Capture URL with sensitive query parameters masked
	maskedQuery := util.MaskSensitiveQuery(c.Request.URL.RawQuery)
	url := c.Request.URL.Path
	if maskedQuery != "" {
		url += "?" + maskedQuery
	}

	// Capture method
	method := c.Request.Method

	// Capture headers
	headers := c.Request.Header.Clone()
	if headers == nil {
		headers = make(http.Header)
	}

	// Capture request body
	var body []byte
	if captureBody && c.Request.Body != nil {
		bodyBytes, err := readRequestLogBody(c.Request)
		if err != nil {
			return nil, err
		}

		// The log owns this snapshot. Downstream readers must receive a copy
		// so mutations cannot change the wire log or race its release.
		c.Request.Body = cliproxyexecutor.NewReleasableReadCloser(bodyBytes, nil)
		body = bodyBytes
	}

	requestInfo := &RequestInfo{
		cacheLogRedactor: util.RegisterRequestBodyLogPolicy(c, body),
		URL:              url,
		Method:           method,
		Headers:          headers,
		Body:             body,
		RequestID:        logging.GetGinRequestID(c),
		Timestamp:        time.Now(),
		StreamHint: bytes.Contains(body, []byte(`"stream": true`)) ||
			bytes.Contains(body, []byte(`"stream":true`)),
	}
	if ctrl := ensureRequestBodyReleaseController(c, releaseCfg, int64(len(body))); ctrl != nil && len(body) > 0 {
		requestInfo.BindRequestBodyReleaseController(ctrl)
	}
	return requestInfo, nil
}

// A failed diagnostic read must not silently consume part of the request.
// The shared reader drops partial data on error, so preserve its prefix as a
// normal EOF, then hand the prefix, original error and remaining reader back.
func readRequestLogBody(req *http.Request) ([]byte, error) {
	if _, buffered := req.Body.(*util.BufferedRequestBody); buffered {
		return util.ReadRequestBody(req.Body, req.ContentLength)
	}
	probe := &requestLogReader{ReadCloser: req.Body}
	body, err := util.ReadRequestBody(probe, req.ContentLength)
	if probe.failure != nil {
		probe.prefix = body
		req.Body = probe
		return nil, probe.failure
	}
	return body, err
}

type requestLogReader struct {
	io.ReadCloser
	prefix   []byte
	failure  error
	replayed bool
}

func (r *requestLogReader) Read(p []byte) (int, error) {
	if r.replayed {
		return r.ReadCloser.Read(p)
	}
	if r.failure != nil {
		n := copy(p, r.prefix)
		r.prefix = r.prefix[n:]
		if len(r.prefix) != 0 {
			return n, nil
		}
		r.prefix = nil
		r.replayed = true
		return n, r.failure
	}
	n, err := r.ReadCloser.Read(p)
	if err != nil && err != io.EOF {
		r.failure = err
		return n, io.EOF
	}
	return n, err
}

func ensureRequestBodyReleaseController(c *gin.Context, cfg config.RequestBodyReleaseConfig, bodySize int64) *cliproxyexecutor.RequestBodyReleaseController {
	if c == nil || c.Request == nil {
		return nil
	}
	cfg = config.NormalizeRequestBodyRelease(cfg)
	if !cfg.Enable {
		return nil
	}
	if bodySize <= 0 && c.Request.ContentLength > 0 {
		bodySize = c.Request.ContentLength
	}
	if bodySize <= 0 {
		return nil
	}
	if cfg.MinBodyBytes > 0 && bodySize < cfg.MinBodyBytes {
		return nil
	}
	if raw, exists := c.Get(cliproxyexecutor.BodyReleaseControllerMetadataKey); exists {
		if ctrl, ok := raw.(*cliproxyexecutor.RequestBodyReleaseController); ok && ctrl != nil {
			if cfg.AfterSeconds > 0 {
				ctrl.StartTimer(time.Duration(cfg.AfterSeconds)*time.Second, c.Request.Context().Done())
			}
			return ctrl
		}
	}
	placeholder := cliproxyexecutor.RequestBodyReleaseTimerPlaceholder(bodySize, cfg.AfterSeconds, cfg.LogOnly)
	ctrl := cliproxyexecutor.NewRequestBodyReleaseControllerWithMode(bodySize, placeholder, cfg.LogOnly)
	c.Set(cliproxyexecutor.BodyReleaseControllerMetadataKey, ctrl)
	if cfg.AfterSeconds > 0 {
		ctrl.StartTimer(time.Duration(cfg.AfterSeconds)*time.Second, c.Request.Context().Done())
	}
	return ctrl
}

// shouldLogRequest determines whether the request should be logged.
// It skips management and retired control-plane endpoints to avoid leaking secrets.
func shouldLogRequest(path string) bool {
	// Do not spool audio uploads, session descriptions, provider grants or connection tickets.
	if path == "/v1/audio/transcriptions" || path == "/v1/audio/translations" || strings.HasPrefix(path, "/v1/live/connections") ||
		path == "/v1/realtime/translations/client_secrets" || path == "/v1/realtime/calls" || path == "/v1/realtime/translations/calls" {
		return false
	}
	if path == "/v1/files" || strings.HasPrefix(path, "/v1/files/") || path == "/v1/live/sessions" || strings.HasPrefix(path, "/v1/live/sessions/") {
		return false
	}
	if isManagementAPIPath(path) || strings.HasPrefix(path, "/management") {
		return false
	}
	return true
}

func isManagementAPIPath(path string) bool {
	const marker = "/v0/management"
	for {
		idx := strings.Index(path, marker)
		if idx < 0 {
			return false
		}
		end := idx + len(marker)
		if end == len(path) || path[end] == '/' || path[end] == '?' {
			return true
		}
		path = path[idx+1:]
	}
}
