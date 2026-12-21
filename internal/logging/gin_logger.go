// Package logging provides Gin middleware for HTTP request logging and panic recovery.
// It integrates Gin web framework with logrus for structured logging of HTTP requests,
// responses, and error handling with panic recovery capabilities.
package logging

import (
	"errors"
	"fmt"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/managementdiag"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	log "github.com/sirupsen/logrus"
)

// aiAPIPrefixes defines path prefixes for AI API requests that should have request ID tracking.
var aiAPIPrefixes = []string{
	"/v1/chat/completions",
	"/v1/completions",
	"/v1/messages",
	"/v1/responses",
	"/openai/v1/videos",
	"/v1/images/generations",
	"/v1/images/edits",
	"/v1/alpha/search",
	"/backend-api/codex/alpha/search",
	"/v1beta/models/",
	"/v1/interactions",
	"/v1beta/interactions",
	"/v1/decisions",
	"/v1/audio/speech",
	"/v1/tts",
	"/v1/videos",
	"/v1/realtime",
	"/v1/live",
	"/backend-api/codex/responses",
	"/muse-code/search",
	"/muse-code/browser_open",
}

// GinLogrusLogger returns a Gin middleware handler that logs HTTP requests and responses
// using logrus. It captures request details including method, path, status code, latency,
// client IP, and any error messages. Request ID is only added for AI API requests.
//
// Output format (AI API): [2025-12-23 20:14:10] [info ] | 4a68d62d-adc3-4dec-9768-8673e0b7f533 | 200 |       23.559s | ...
// Output format (others): [2025-12-23 20:14:10] [info ] | -------- | 200 |       23.559s | ...
//
// Returns:
//   - gin.HandlerFunc: A middleware handler for request logging
func GinLogrusLogger() gin.HandlerFunc { return ginLogger(log.StandardLogger()) }

func ginLogger(logger *log.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		path := c.Request.URL.Path
		raw := util.MaskSensitiveQuery(c.Request.URL.RawQuery)

		// Only generate request ID for AI API paths
		var requestID string
		if isAIAPIPath(path) {
			requestID = GenerateRequestID()
			SetGinRequestID(c, requestID)
			ctx := WithRequestID(c.Request.Context(), requestID)
			c.Request = c.Request.WithContext(ctx)
		}

		response := &errorResponseWriter{ResponseWriter: c.Writer}
		clientIP := resolveInboundIP(c)
		c.Request = c.Request.WithContext(withRequestCredential(c.Request.Context(), clientIP))
		c.Writer = response
		c.Next()
		if (util.IsRetiredAmpPath(path) || util.IsRetiredGeminiCLIPath(path)) && c.FullPath() == "" {
			return
		}

		if raw != "" {
			path = path + "?" + raw
		}

		latency := time.Since(start)
		if latency > time.Minute {
			latency = latency.Truncate(time.Second)
		} else {
			latency = latency.Truncate(time.Millisecond)
		}

		statusCode := c.Writer.Status()
		method := c.Request.Method
		errorMessage, _ := safeResponseErrorText(c, c.Errors.ByType(gin.ErrorTypePrivate).String(), 1024)

		if requestID == "" {
			requestID = "--------"
		}
		logLine := fmt.Sprintf("%3d | %13v | %15s | %-7s \"%s\"", statusCode, latency, clientIP, method, path)
		if errorMessage != "" {
			logLine = logLine + " | " + errorMessage
		}

		fields := log.Fields{"request_id": requestID, "status": statusCode, "method": method, "path": path}
		identity := requestCredentialIdentity(c.Request.Context())
		if identity.Index != "" {
			fields["provider"] = identity.Provider
			fields["auth_index"] = identity.Index
			fields["auth_name"] = identity.Name
		}
		levelStatus := statusCode
		var diagnostic responseErrorDiagnostic
		if value, exists := c.Get(responseErrorContextKey); exists {
			diagnostic, _ = value.(responseErrorDiagnostic)
		}
		if statusCode >= http.StatusBadRequest && (len(response.body) > 0 || diagnostic.status == 0) {
			localPolicy := diagnostic.localPolicy
			original := diagnostic.original
			diagnostic = buildResponseErrorDiagnostic(c, statusCode, response.body)
			diagnostic.localPolicy = localPolicy
			diagnostic.original = original
			diagnostic.truncated = diagnostic.truncated || response.truncated
		}
		if diagnostic.status != 0 {
			var upstream log.Fields
			if diagnostic.localPolicy == "" {
				upstream = requestUpstreamDiagnostic(c.Request.Context())
			}
			logLine += fmt.Sprintf(" | error_status=%d code=%q", diagnostic.status, diagnostic.code)
			if diagnostic.message == "<redacted-non-json-response-body>" && (upstream["response_text"] != nil || upstream["response_body"] != nil) {
				logLine += " client_error_redacted=true"
			} else {
				logLine += fmt.Sprintf(" error=%q", diagnostic.message)
			}
			fields["code"] = diagnostic.code
			fields["stage"] = "response"
			if original := diagnostic.original; original != nil {
				fields["original_status"] = original.status
				fields["original_code"] = original.code
				fields["original_error"] = original.message
				fields["response_rewritten"] = true
				logLine += fmt.Sprintf(" original_status=%d original_code=%q", original.status, original.code)
				if original.message == "<redacted-non-json-response-body>" && (upstream["response_text"] != nil || upstream["response_body"] != nil) {
					logLine += " original_error_redacted=true"
				} else {
					logLine += fmt.Sprintf(" original_error=%q", original.message)
				}
				logLine += " response_rewritten=true"
				if original.truncated {
					logLine += " original_error_truncated=true"
				}
			}
			if diagnostic.localPolicy != "" {
				fields["stage"] = "local_policy"
				fields["error_origin"] = "local"
				fields["policy"] = diagnostic.localPolicy
				logLine += " | local policy rejection"
			}
			fields["response_body"] = managementdiag.NewManagementOnlyValue(diagnostic.body)
			fields["response_body_truncated"] = diagnostic.truncated
			if diagnostic.status > levelStatus {
				levelStatus = diagnostic.status
			}
			for key, value := range upstream {
				switch key {
				case "stage", "code", "status":
					fields["upstream_"+key] = value
				default:
					fields[key] = value
				}
			}
		}
		entry := logger.WithFields(fields)

		switch {
		case levelStatus >= http.StatusInternalServerError:
			entry.Error(logLine)
		case levelStatus >= http.StatusBadRequest:
			entry.Warn(logLine)
		default:
			entry.Info(logLine)
		}
	}
}

// isAIAPIPath checks if the given path is an AI API endpoint that should have request ID tracking.
func isAIAPIPath(path string) bool {
	for _, prefix := range aiAPIPrefixes {
		if strings.HasPrefix(path, prefix) {
			return true
		}
	}
	return false
}

// GinLogrusRecovery returns a Gin middleware handler that recovers from panics and logs
// them using logrus. When a panic occurs, it captures the panic value, stack trace,
// and request path, then returns a 500 Internal Server Error response to the client.
//
// Returns:
//   - gin.HandlerFunc: A middleware handler for panic recovery
func GinLogrusRecovery() gin.HandlerFunc { return ginRecovery(log.StandardLogger()) }

func ginRecovery(logger *log.Logger) gin.HandlerFunc {
	return gin.CustomRecovery(func(c *gin.Context, recovered interface{}) {
		if err, ok := recovered.(error); ok && errors.Is(err, http.ErrAbortHandler) {
			// Let net/http handle ErrAbortHandler so the connection is aborted without noisy stack logs.
			panic(http.ErrAbortHandler)
		}

		logger.WithFields(log.Fields{
			"panic": recovered,
			"stack": string(debug.Stack()),
			"path":  c.Request.URL.Path,
		}).Error("recovered from panic")

		c.AbortWithStatus(http.StatusInternalServerError)
	})
}
