package helps

import (
	"bytes"
	"context"
	"fmt"
	"html"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
)

const (
	apiAttemptsKey            = logging.UpstreamLogKey
	apiRequestKey             = "API_REQUEST"
	apiResponseKey            = "API_RESPONSE"
	apiWebsocketTimelineKey   = "API_WEBSOCKET_TIMELINE"
	requestLogContextMutexKey = "REQUEST_LOG_CONTEXT_MUTEX"
)

// UpstreamRequestLog captures the outbound upstream request details for logging.
type UpstreamRequestLog struct {
	URL       string
	Method    string
	Headers   http.Header
	Body      []byte
	Provider  string
	AuthID    string
	AuthLabel string
	AuthType  string
	AuthValue string
}

// Only the active attempt needs formatting state. Published byte slices are
// immutable prefixes, so SDK readers can keep them while the next block arrives.
type upstreamLog struct {
	attempt                      upstreamAttempt
	request, response, websocket bytes.Buffer
	releases                     map[*cliproxyexecutor.RequestBodyReleaseController]*bodyRelease
}

type upstreamAttempt struct {
	index           int
	responseStarted bool
	statusWritten   bool
	headersWritten  bool
	bodyStarted     bool
	prevWasSSEEvent bool
	errorWritten    bool
}

type bodyRelease struct {
	spans      []bodySpan
	unregister func()
}

type bodySpan struct {
	buffer     *bytes.Buffer
	start, end int
}

// File logging is fixed at middleware entry. SDK calls without a middleware
// snapshot retain their config behavior. Commercial mode never has a file sink.
func requestLogContext(ctx context.Context, cfg *config.Config) *gin.Context {
	if cfg == nil || cfg.CommercialMode || ctx == nil {
		return nil
	}
	c := ginContextFrom(ctx)
	if c == nil {
		return nil
	}
	if enabled, exists := c.Get(logging.RequestLogEnabledKey); exists {
		if enabled != true {
			return nil
		}
	} else if !cfg.RequestLog {
		return nil
	}
	return c
}

// RecordAPIRequest stores the upstream request metadata in Gin context for request logging.
func RecordAPIRequest(ctx context.Context, cfg *config.Config, info UpstreamRequestLog) {
	requestcapture.ObserveModel(ctx, info.Body)
	traceRequest(ctx, info.URL, info.Body)
	c := requestLogContext(ctx, cfg)
	if c == nil {
		return
	}
	recordUpstreamRequest(ctx, c, info, false)
}

func recordUpstreamRequest(ctx context.Context, c *gin.Context, info UpstreamRequestLog, websocket bool) {
	redactor := CodexPromptCacheLogRedactor(ctx)
	info.Headers = redactor.Headers(info.Headers)
	ctrl := requestBodyReleaseControllerFromGin(c)
	mu := requestLogContextMutex(c)
	mu.Lock()
	entry := getUpstreamLog(c)
	buf := &entry.request
	key := apiRequestKey
	var prefix string
	if websocket {
		key = apiWebsocketTimelineKey
		buf = &entry.websocket
		startWebsocketEvent(buf)
		prefix = formatAPIWebsocketRequestPrefix(info)
	} else {
		entry.attempt = upstreamAttempt{index: entry.attempt.index + 1}
		prefix = formatAPIRequestPrefix(entry.attempt.index, info)
	}
	buf.WriteString(redactor.Redact(prefix))
	start := buf.Len()
	if len(info.Body) == 0 {
		buf.WriteString("<empty>")
	} else if ctrl.Released() {
		buf.Write(ctrl.Placeholder())
		ctrl = nil
	} else {
		writeLogPayload(buf, redactor, info.Body)
	}
	end := buf.Len()
	if websocket {
		end = start + len(bytes.TrimRight(buf.Bytes()[start:], " \t\r\n"))
		buf.Truncate(end)
	} else {
		buf.WriteString("\n\n")
	}
	publishLogBytes(c, key, buf)
	var register *bodyRelease
	if ctrl != nil && end > start && len(info.Body) > 0 {
		if entry.releases == nil {
			entry.releases = make(map[*cliproxyexecutor.RequestBodyReleaseController]*bodyRelease)
		}
		group := entry.releases[ctrl]
		if group == nil {
			group = &bodyRelease{}
			entry.releases[ctrl] = group
			register = group
		}
		group.spans = append(group.spans, bodySpan{buf, start, end})
	}
	mu.Unlock()
	if register == nil {
		return
	}
	// Registration can invoke the callback immediately for an already released body.
	unregister := ctrl.RegisterReleaseCallback(func(placeholder []byte) {
		mu.Lock()
		defer mu.Unlock()
		if entry.releases[ctrl] != register {
			return
		}
		delete(entry.releases, ctrl)
		entry.releaseBodies(c, register.spans, placeholder)
	})
	mu.Lock()
	if entry.releases[ctrl] == register {
		register.unregister = unregister
	} else {
		unregister()
	}
	mu.Unlock()
}

// A controller can own multiple HTTP attempts and WS turns. Replace their
// exact ranges once per section, without retaining a second copy of a body.
func (entry *upstreamLog) releaseBodies(c *gin.Context, spans []bodySpan, placeholder []byte) {
	for _, section := range []struct {
		buf *bytes.Buffer
		key string
	}{{&entry.request, apiRequestKey}, {&entry.websocket, apiWebsocketTimelineKey}} {
		buf := section.buf
		src := buf.Bytes()
		var dst bytes.Buffer
		pos := 0
		for _, span := range spans {
			if span.buffer != buf {
				continue
			}
			dst.Write(src[pos:span.start])
			dst.Write(placeholder)
			pos = span.end
		}
		if pos == 0 {
			continue
		}
		dst.Write(src[pos:])
		// A later turn may already have its own pending release.
		for _, pending := range entry.releases {
			for i := range pending.spans {
				next := &pending.spans[i]
				if next.buffer != buf {
					continue
				}
				shift := 0
				for _, span := range spans {
					if span.buffer == buf && span.end <= next.start {
						shift += len(placeholder) - (span.end - span.start)
					}
				}
				next.start += shift
				next.end += shift
			}
		}
		*buf = dst
		publishLogBytes(c, section.key, buf)
	}
}

// DetachRequestLog is called under the request log lock before Gin reuses
// the context. A release callback already in flight will see an empty map.
func (entry *upstreamLog) DetachRequestLog() {
	for _, group := range entry.releases {
		if group.unregister != nil {
			group.unregister()
		}
	}
	entry.releases = nil
}

// RecordAPIResponseMetadata captures upstream response status/header information for the latest attempt.
func RecordAPIResponseMetadata(ctx context.Context, cfg *config.Config, status int, headers http.Header) {
	traceResponse(ctx, status, headers)
	c := requestLogContext(ctx, cfg)
	if c == nil {
		return
	}
	mu := requestLogContextMutex(c)
	mu.Lock()
	defer mu.Unlock()
	entry := ensureAttempt(c)
	attempt := &entry.attempt
	if status > 0 && !attempt.statusWritten {
		fmt.Fprintf(&entry.response, "Status: %d\n", status)
		attempt.statusWritten = true
	}
	if !attempt.headersWritten {
		var formatted strings.Builder
		writeHeadersWithCodexCacheRedaction(ctx, &formatted, headers)
		entry.response.WriteString("Headers:\n")
		entry.response.WriteString(formatted.String())
		entry.response.WriteByte('\n')
		attempt.headersWritten = true
	}
	publishLogBytes(c, apiResponseKey, &entry.response)
}

// RecordAPIResponseError adds an error entry for the latest attempt when no HTTP response is available.
func RecordAPIResponseError(ctx context.Context, cfg *config.Config, err error) {
	c := requestLogContext(ctx, cfg)
	if c == nil || err == nil {
		return
	}
	mu := requestLogContextMutex(c)
	mu.Lock()
	defer mu.Unlock()
	entry := ensureAttempt(c)
	if entry.attempt.errorWritten {
		entry.response.WriteByte('\n')
	}
	fmt.Fprintf(&entry.response, "Error: %s\n", redactCodexPromptCacheLog(ctx, err.Error()))
	entry.attempt.errorWritten = true
	publishLogBytes(c, apiResponseKey, &entry.response)
}

// AppendAPIResponseChunk preserves the legacy SSE diagnostic separators.
func AppendAPIResponseChunk(ctx context.Context, cfg *config.Config, chunk []byte) {
	c := requestLogContext(ctx, cfg)
	if c == nil {
		return
	}
	data := bytes.TrimSpace(chunk)
	if len(data) == 0 {
		return
	}
	mu := requestLogContextMutex(c)
	mu.Lock()
	defer mu.Unlock()
	entry := ensureAttempt(c)
	attempt := &entry.attempt
	buf := &entry.response
	if !attempt.headersWritten {
		buf.WriteString("Headers:\n<none>\n\n")
		attempt.headersWritten = true
	}
	if !attempt.bodyStarted {
		buf.WriteString("Body:\n")
		attempt.bodyStarted = true
	} else if !(attempt.prevWasSSEEvent && bytes.HasPrefix(data, []byte("data:"))) {
		buf.WriteByte('\n')
	}
	writeLogPayload(buf, CodexPromptCacheLogRedactor(ctx), data)
	buf.WriteByte('\n')
	attempt.prevWasSSEEvent = bytes.HasPrefix(data, []byte("event:"))
	publishLogBytes(c, apiResponseKey, buf)
}

// RecordAPIWebsocketRequest stores an upstream websocket request event in Gin context.
func RecordAPIWebsocketRequest(ctx context.Context, cfg *config.Config, info UpstreamRequestLog) {
	requestcapture.ObserveModel(ctx, info.Body)
	if c := requestLogContext(ctx, cfg); c != nil {
		recordUpstreamRequest(ctx, c, info, true)
	}
}

// RecordAPIWebsocketHandshake stores the upstream websocket handshake response metadata.
func RecordAPIWebsocketHandshake(ctx context.Context, cfg *config.Config, status int, headers http.Header) {
	c := requestLogContext(ctx, cfg)
	if c == nil {
		return
	}
	var builder strings.Builder
	fmt.Fprintf(&builder, "Timestamp: %s\nEvent: api.websocket.handshake\n", time.Now().Format(time.RFC3339Nano))
	if status > 0 {
		fmt.Fprintf(&builder, "Status: %d\n", status)
	}
	builder.WriteString("Headers:\n")
	writeHeadersWithCodexCacheRedaction(ctx, &builder, headers)
	appendAPIWebsocketTimeline(c, strings.TrimSpace(builder.String()), nil, nil, false)
}

// RecordAPIWebsocketUpgradeRejection stores a rejected websocket upgrade as an HTTP attempt.
func RecordAPIWebsocketUpgradeRejection(ctx context.Context, cfg *config.Config, info UpstreamRequestLog, status int, headers http.Header, body []byte) {
	// Keep the SDK trace behavior for an upgrade logged as an HTTP attempt.
	if cfg == nil || ctx == nil || ginContextFrom(ctx) == nil || (!cfg.RequestLog && requestLogContext(ctx, cfg) == nil) {
		return
	}
	RecordAPIRequest(ctx, cfg, info)
	RecordAPIResponseMetadata(ctx, cfg, status, headers)
	AppendAPIResponseChunk(ctx, cfg, body)
}

// WebsocketUpgradeRequestURL converts a websocket URL back to its HTTP handshake URL for logging.
func WebsocketUpgradeRequestURL(rawURL string) string {
	trimmedURL := strings.TrimSpace(rawURL)
	if trimmedURL == "" {
		return ""
	}
	parsed, err := url.Parse(trimmedURL)
	if err != nil {
		return trimmedURL
	}
	switch strings.ToLower(parsed.Scheme) {
	case "ws":
		parsed.Scheme = "http"
	case "wss":
		parsed.Scheme = "https"
	}
	return parsed.String()
}

// AppendAPIWebsocketResponse stores an upstream websocket response frame in Gin context.
func AppendAPIWebsocketResponse(ctx context.Context, cfg *config.Config, payload []byte) {
	c := requestLogContext(ctx, cfg)
	if c == nil {
		return
	}
	data := bytes.TrimSpace(payload)
	if len(data) == 0 {
		return
	}
	prefix := "Timestamp: " + time.Now().Format(time.RFC3339Nano) + "\nEvent: api.websocket.response\n"
	appendAPIWebsocketTimeline(c, prefix, CodexPromptCacheLogRedactor(ctx), data, true)
}

// RecordAPIWebsocketError stores an upstream websocket error event in Gin context.
func RecordAPIWebsocketError(ctx context.Context, cfg *config.Config, stage string, err error) {
	c := requestLogContext(ctx, cfg)
	if c == nil || err == nil {
		return
	}
	var builder strings.Builder
	fmt.Fprintf(&builder, "Timestamp: %s\nEvent: api.websocket.error\n", time.Now().Format(time.RFC3339Nano))
	if trimmed := strings.TrimSpace(stage); trimmed != "" {
		fmt.Fprintf(&builder, "Stage: %s\n", trimmed)
	}
	fmt.Fprintf(&builder, "Error: %s", redactCodexPromptCacheLog(ctx, err.Error()))
	appendAPIWebsocketTimeline(c, strings.TrimSpace(builder.String()), nil, nil, true)
}

func ginContextFrom(ctx context.Context) *gin.Context {
	ginCtx, _ := ctx.Value("gin").(*gin.Context)
	return ginCtx
}

func requestBodyReleaseControllerFromGin(ginCtx *gin.Context) *cliproxyexecutor.RequestBodyReleaseController {
	if ginCtx == nil {
		return nil
	}
	raw, exists := ginCtx.Get(cliproxyexecutor.BodyReleaseControllerMetadataKey)
	if !exists {
		return nil
	}
	ctrl, _ := raw.(*cliproxyexecutor.RequestBodyReleaseController)
	return ctrl
}

// SDK users may start concurrent attempts without the middleware's preinstalled lock.
var requestLogInit sync.Mutex

func requestLogContextMutex(ginCtx *gin.Context) *sync.RWMutex {
	if ginCtx == nil {
		return &sync.RWMutex{}
	}
	if raw, exists := ginCtx.Get(requestLogContextMutexKey); exists {
		if mu, ok := raw.(*sync.RWMutex); ok && mu != nil {
			return mu
		}
	}
	requestLogInit.Lock()
	defer requestLogInit.Unlock()
	if raw, exists := ginCtx.Get(requestLogContextMutexKey); exists {
		if mu, ok := raw.(*sync.RWMutex); ok && mu != nil {
			return mu
		}
	}
	mu := &sync.RWMutex{}
	ginCtx.Set(requestLogContextMutexKey, mu)
	return mu
}

func formatAPIRequestPrefix(index int, info UpstreamRequestLog) string {
	builder := &strings.Builder{}
	builder.WriteString(fmt.Sprintf("=== API REQUEST %d ===\n", index))
	builder.WriteString(fmt.Sprintf("Timestamp: %s\n", time.Now().Format(time.RFC3339Nano)))
	if info.URL != "" {
		builder.WriteString(fmt.Sprintf("Upstream URL: %s\n", info.URL))
	} else {
		builder.WriteString("Upstream URL: <unknown>\n")
	}
	if info.Method != "" {
		builder.WriteString(fmt.Sprintf("HTTP Method: %s\n", info.Method))
	}
	if auth := formatAuthInfo(info); auth != "" {
		builder.WriteString(fmt.Sprintf("Auth: %s\n", auth))
	}
	builder.WriteString("\nHeaders:\n")
	writeHeaders(builder, info.Headers)
	builder.WriteString("\nBody:\n")
	return builder.String()
}

func formatAPIWebsocketRequestPrefix(info UpstreamRequestLog) string {
	builder := &strings.Builder{}
	builder.WriteString(fmt.Sprintf("Timestamp: %s\n", time.Now().Format(time.RFC3339Nano)))
	builder.WriteString("Event: api.websocket.request\n")
	if info.URL != "" {
		builder.WriteString(fmt.Sprintf("Upstream URL: %s\n", info.URL))
	}
	if auth := formatAuthInfo(info); auth != "" {
		builder.WriteString(fmt.Sprintf("Auth: %s\n", auth))
	}
	builder.WriteString("Headers:\n")
	writeHeaders(builder, info.Headers)
	builder.WriteString("\nBody:\n")
	return builder.String()
}

func getUpstreamLog(c *gin.Context) *upstreamLog {
	if raw, exists := c.Get(apiAttemptsKey); exists {
		if entry, ok := raw.(*upstreamLog); ok && entry != nil {
			return entry
		}
	}
	entry := &upstreamLog{}
	c.Set(apiAttemptsKey, entry)
	return entry
}

func ensureAttempt(c *gin.Context) *upstreamLog {
	entry := getUpstreamLog(c)
	if entry.attempt.index == 0 {
		entry.attempt.index = 1
		entry.request.WriteString("=== API REQUEST 1 ===\n<missing>\n\n")
		publishLogBytes(c, apiRequestKey, &entry.request)
	}
	if !entry.attempt.responseStarted {
		if entry.response.Len() != 0 {
			entry.response.WriteByte('\n')
		}
		fmt.Fprintf(&entry.response, "=== API RESPONSE %d ===\nTimestamp: %s\n\n", entry.attempt.index, time.Now().Format(time.RFC3339Nano))
		entry.attempt.responseStarted = true
	}
	return entry
}

func writeLogPayload(buf *bytes.Buffer, redactor *util.PromptCacheLogRedactor, data []byte) {
	if redactor != nil {
		buf.WriteString(redactor.Redact(string(data)))
	} else {
		buf.Write(data)
	}
}

func publishLogBytes(c *gin.Context, key string, buf *bytes.Buffer) {
	data := buf.Bytes()
	c.Set(key, data[:len(data):len(data)])
}

func startWebsocketEvent(buf *bytes.Buffer) {
	if buf.Len() > 0 {
		buf.WriteString("\n\n")
	}
}

func appendAPIWebsocketTimeline(c *gin.Context, prefix string, redactor *util.PromptCacheLogRedactor, data []byte, response bool) {
	mu := requestLogContextMutex(c)
	mu.Lock()
	defer mu.Unlock()
	if response {
		if _, exists := c.Get("API_RESPONSE_TIMESTAMP"); !exists {
			c.Set("API_RESPONSE_TIMESTAMP", time.Now())
		}
	}
	buf := &getUpstreamLog(c).websocket
	startWebsocketEvent(buf)
	buf.WriteString(prefix)
	if len(data) != 0 {
		writeLogPayload(buf, redactor, data)
	}
	publishLogBytes(c, apiWebsocketTimelineKey, buf)
}

func writeHeaders(builder *strings.Builder, headers http.Header) {
	if builder == nil {
		return
	}
	if len(headers) == 0 {
		builder.WriteString("<none>\n")
		return
	}
	keys := make([]string, 0, len(headers))
	for key := range headers {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		values := headers[key]
		if len(values) == 0 {
			builder.WriteString(fmt.Sprintf("%s:\n", key))
			continue
		}
		for _, value := range values {
			masked := util.MaskSensitiveHeaderValue(key, value)
			builder.WriteString(fmt.Sprintf("%s: %s\n", key, masked))
		}
	}
}

func formatAuthInfo(info UpstreamRequestLog) string {
	var parts []string
	if trimmed := strings.TrimSpace(info.Provider); trimmed != "" {
		parts = append(parts, fmt.Sprintf("provider=%s", trimmed))
	}
	if trimmed := strings.TrimSpace(info.AuthID); trimmed != "" {
		parts = append(parts, fmt.Sprintf("auth_id=%s", trimmed))
	}
	if trimmed := strings.TrimSpace(info.AuthLabel); trimmed != "" {
		parts = append(parts, fmt.Sprintf("label=%s", trimmed))
	}

	authType := strings.ToLower(strings.TrimSpace(info.AuthType))
	authValue := strings.TrimSpace(info.AuthValue)
	switch authType {
	case "api_key":
		if authValue != "" {
			parts = append(parts, fmt.Sprintf("type=api_key value=%s", util.HideAPIKey(authValue)))
		} else {
			parts = append(parts, "type=api_key")
		}
	case "oauth":
		parts = append(parts, "type=oauth")
	default:
		if authType != "" {
			if authValue != "" {
				parts = append(parts, fmt.Sprintf("type=%s value=%s", authType, authValue))
			} else {
				parts = append(parts, fmt.Sprintf("type=%s", authType))
			}
		}
	}

	return strings.Join(parts, ", ")
}

func SummarizeErrorBody(contentType string, body []byte) string {
	isHTML := strings.Contains(strings.ToLower(contentType), "text/html")
	if !isHTML {
		trimmed := bytes.TrimSpace(bytes.ToLower(body))
		if bytes.HasPrefix(trimmed, []byte("<!doctype html")) || bytes.HasPrefix(trimmed, []byte("<html")) {
			isHTML = true
		}
	}
	if isHTML {
		if title := extractHTMLTitle(body); title != "" {
			return title
		}
		return "[html body omitted]"
	}

	// Try to extract error message from JSON response
	if message := extractJSONErrorMessage(body); message != "" {
		return message
	}

	return string(body)
}

func extractHTMLTitle(body []byte) string {
	lower := bytes.ToLower(body)
	start := bytes.Index(lower, []byte("<title"))
	if start == -1 {
		return ""
	}
	gt := bytes.IndexByte(lower[start:], '>')
	if gt == -1 {
		return ""
	}
	start += gt + 1
	end := bytes.Index(lower[start:], []byte("</title>"))
	if end == -1 {
		return ""
	}
	title := string(body[start : start+end])
	title = html.UnescapeString(title)
	title = strings.TrimSpace(title)
	if title == "" {
		return ""
	}
	return strings.Join(strings.Fields(title), " ")
}

// extractJSONErrorMessage attempts to extract error.message from JSON error responses
func extractJSONErrorMessage(body []byte) string {
	result := gjson.GetBytes(body, "error.message")
	if result.Exists() && result.String() != "" {
		return result.String()
	}
	return ""
}

// logWithRequestID returns a logrus Entry with request_id field populated from context.
// If no request ID is found in context, it returns the standard logger.
func LogWithRequestID(ctx context.Context) *log.Entry {
	if ctx == nil {
		return log.NewEntry(log.StandardLogger())
	}
	requestID := logging.GetRequestID(ctx)
	if requestID == "" {
		return log.NewEntry(log.StandardLogger())
	}
	return log.WithField("request_id", requestID)
}
