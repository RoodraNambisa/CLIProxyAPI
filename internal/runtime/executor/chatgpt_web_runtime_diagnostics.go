package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
)

func chatGPTWebUpstreamProtocolError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	var status interface{ StatusCode() int }
	if errors.As(err, &status) {
		return err
	}
	return statusErr{
		code:           http.StatusBadGateway,
		msg:            err.Error(),
		skipAuthResult: true,
		retryOtherAuth: true,
	}
}

func (e *ChatGPTWebExecutor) chatGPTWebHeaders(credential *chatgptwebauth.Credential, path string, extra map[string]string) map[string]string {
	// A top-level document must not inherit API routing/identity headers, Origin,
	// Referer, or caller-supplied authorization. Cookies stay in the client's jar.
	if path == "/" {
		return map[string]string{
			"accept":                    "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
			"sec-fetch-dest":            "document",
			"sec-fetch-mode":            "navigate",
			"sec-fetch-site":            "none",
			"sec-fetch-user":            "?1",
			"upgrade-insecure-requests": "1",
			"priority":                  "u=0, i",
		}
	}
	headers := map[string]string{
		"authorization":           "Bearer " + strings.TrimSpace(credential.AccessToken),
		"origin":                  e.chatGPTWebBaseURL(),
		"referer":                 e.chatGPTWebBaseURL() + "/",
		"oai-device-id":           strings.TrimSpace(credential.DeviceID),
		"oai-session-id":          strings.TrimSpace(credential.SessionID),
		"oai-language":            credential.Persona.Language,
		"oai-client-version":      chatGPTWebClientVersion,
		"oai-client-build-number": chatGPTWebClientBuildNumber,
		"x-openai-target-path":    path,
		"x-openai-target-route":   path,
		"priority":                "u=1, i",
		"pragma":                  "no-cache",
		"sec-fetch-dest":          "empty",
		"sec-fetch-mode":          "cors",
		"sec-fetch-site":          "same-origin",
	}
	for key, value := range extra {
		if strings.TrimSpace(value) != "" {
			headers[key] = value
		}
	}
	return headers
}

func (e *ChatGPTWebExecutor) chatGPTWebBaseURL() string {
	if e != nil && strings.TrimSpace(e.runtimeBaseURL) != "" {
		return strings.TrimRight(strings.TrimSpace(e.runtimeBaseURL), "/")
	}
	return "https://chatgpt.com"
}

func (e *ChatGPTWebExecutor) recordChatGPTWebRequest(ctx context.Context, credential *chatgptwebauth.Credential, method, path string, headers map[string]string, body []byte) {
	httpHeaders := chatGPTWebRequestLogHeaders(headers)
	authValue := ""
	if credential != nil {
		authValue = chatGPTWebLogEmail(credential.Email)
	}
	requestURL := path
	if !strings.HasPrefix(requestURL, "http://") && !strings.HasPrefix(requestURL, "https://") {
		requestURL = e.chatGPTWebBaseURL() + path
	}
	requestURL = chatGPTWebRequestLogURL(requestURL)
	helps.RecordAPIRequest(ctx, e.configSnapshot(), helps.UpstreamRequestLog{
		URL:       requestURL,
		Method:    method,
		Headers:   httpHeaders,
		Body:      chatGPTWebRequestLogBody(path, body),
		Provider:  e.Identifier(),
		AuthType:  "email",
		AuthValue: authValue,
	})
}

func chatGPTWebRequestLogHeaders(headers map[string]string) http.Header {
	httpHeaders := make(http.Header, len(headers))
	for key, value := range headers {
		switch strings.ToLower(strings.TrimSpace(key)) {
		case "authorization",
			"oai-device-id",
			"oai-session-id",
			"openai-sentinel-chat-requirements-token",
			"openai-sentinel-proof-token",
			"openai-sentinel-turnstile-token",
			"openai-sentinel-so-token",
			"x-conduit-token":
			value = "<redacted>"
		}
		httpHeaders.Set(key, value)
	}
	return httpHeaders
}

func chatGPTWebLogEmail(value string) string {
	value = strings.TrimSpace(value)
	local, domain, found := strings.Cut(value, "@")
	if !found || local == "" || domain == "" {
		return "<redacted-email>"
	}
	prefix := local[:1]
	if len(local) > 1 {
		prefix = local[:2]
	}
	return prefix + "***@" + domain
}

func chatGPTWebRequestLogBody(path string, body []byte) []byte {
	if len(body) == 0 {
		return body
	}
	var root any
	if err := json.Unmarshal(body, &root); err != nil {
		return []byte("<redacted-non-json-body>")
	}
	redactPreparePayload := strings.Contains(strings.ToLower(path), "/chat-requirements/prepare")
	redactFinalizePayload := strings.Contains(strings.ToLower(path), "/chat-requirements/finalize")
	var redact func(any)
	redact = func(value any) {
		switch typed := value.(type) {
		case map[string]any:
			for key, item := range typed {
				normalized := strings.ToLower(strings.TrimSpace(key))
				switch normalized {
				case "access_token", "refresh_token", "id_token", "session_token",
					"prepare_token", "proof_token", "turnstile_token", "so_token",
					"conduit_token", "token", "password", "totp_secret", "cookie", "cookies":
					typed[key] = "<redacted>"
					continue
				case "email", "login_hint":
					typed[key] = chatGPTWebLogEmail(chatGPTWebAnyString(item))
					continue
				case "p":
					if redactPreparePayload {
						typed[key] = "<redacted>"
						continue
					}
				case "proofofwork", "turnstile":
					if redactFinalizePayload {
						typed[key] = "<redacted>"
						continue
					}
				}
				if redacted, ok := chatGPTWebRedactSignedURL(item); ok {
					typed[key] = redacted
					continue
				}
				redact(item)
			}
		case []any:
			for index, item := range typed {
				if redacted, ok := chatGPTWebRedactSignedURL(item); ok {
					typed[index] = redacted
					continue
				}
				redact(item)
			}
		}
	}
	if redacted, ok := chatGPTWebRedactSignedURL(root); ok {
		root = redacted
	} else {
		redact(root)
	}
	sanitized, err := json.Marshal(root)
	if err != nil {
		return []byte("<redacted-json-body>")
	}
	return sanitized
}

func chatGPTWebRequestLogURL(rawURL string) string {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return "<redacted-invalid-url>"
	}
	parsed.User = nil
	parsed.RawQuery = ""
	parsed.ForceQuery = false
	parsed.Fragment = ""
	return parsed.String()
}

func chatGPTWebResponseLogBody(path string, body []byte) []byte {
	if len(body) == 0 {
		return body
	}
	if bytes.Equal(body, []byte("<upstream-error-body-truncated>")) {
		return body
	}
	var root any
	if err := json.Unmarshal(body, &root); err != nil {
		return []byte("<redacted-non-json-response-body>")
	}
	redactGenericURL := strings.Contains(strings.ToLower(path), "/download")
	redactPreparePayload := strings.Contains(strings.ToLower(path), "/chat-requirements/prepare")
	var redact func(any, bool)
	redact = func(value any, insideSentinelChallenge bool) {
		switch typed := value.(type) {
		case map[string]any:
			for key, item := range typed {
				normalized := strings.ToLower(strings.TrimSpace(key))
				switch normalized {
				case "access_token", "refresh_token", "id_token", "session_token",
					"prepare_token", "proof_token", "turnstile_token", "so_token",
					"conduit_token", "token", "password", "totp_secret", "cookie", "cookies":
					typed[key] = "<redacted>"
					continue
				}
				if insideSentinelChallenge && (normalized == "collector_dx" || normalized == "snapshot_dx" || redactPreparePayload && normalized == "dx") {
					typed[key] = "<redacted>"
					continue
				}
				if normalized == "upload_url" || normalized == "download_url" || (redactGenericURL && normalized == "url") {
					typed[key] = "<redacted-signed-url>"
					continue
				}
				if redacted, ok := chatGPTWebRedactSignedURL(item); ok {
					typed[key] = redacted
					continue
				}
				redact(item, insideSentinelChallenge || normalized == "turnstile" || normalized == "so")
			}
		case []any:
			for index, item := range typed {
				if redacted, ok := chatGPTWebRedactSignedURL(item); ok {
					typed[index] = redacted
					continue
				}
				redact(item, insideSentinelChallenge)
			}
		}
	}
	if redacted, ok := chatGPTWebRedactSignedURL(root); ok {
		root = redacted
	} else {
		redact(root, false)
	}
	sanitized, err := json.Marshal(root)
	if err != nil {
		return []byte("<redacted-json-response-body>")
	}
	return sanitized
}

func chatGPTWebRedactSignedURL(value any) (string, bool) {
	rawURL, ok := value.(string)
	if !ok {
		return "", false
	}
	trimmed := strings.TrimSpace(rawURL)
	if (strings.Contains(trimmed, "https://") || strings.Contains(trimmed, "http://")) &&
		strings.Contains(trimmed, "?") {
		return "<redacted-signed-url>", true
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return "", false
	}
	if parsed.User == nil && parsed.RawQuery == "" && parsed.Fragment == "" {
		return "", false
	}
	return "<redacted-signed-url>", true
}

func chatGPTWebStatusErrorBody(path string, body []byte) []byte {
	if bytes.Equal(body, []byte("<upstream-error-body-truncated>")) {
		return body
	}
	if len(body) == 0 || json.Valid(body) {
		return chatGPTWebResponseLogBody(path, body)
	}
	return []byte("<redacted-non-json-response-body>")
}
