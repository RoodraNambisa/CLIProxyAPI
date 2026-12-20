package executor

import (
	"bytes"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

type statusErrWithHeaders struct {
	statusErr
	headers http.Header
}

func codexWebsocketErrorWithSanitizedMessage(original error, payload []byte) error {
	switch typed := original.(type) {
	case statusErrWithHeaders:
		typed.statusErr.msg = string(payload)
		typed.statusErr.responseBody = ""
		return typed
	case statusErr:
		typed.msg = string(payload)
		typed.responseBody = ""
		return typed
	default:
		return fmt.Errorf("codex websocket upstream error: %s", payload)
	}
}

func newCodexWebsocketStatusErr(status int, body []byte, headers ...http.Header) statusErr {
	err := statusErr{code: status, msg: string(body), skipAuthResult: isCodexContextTooLargeRequestError(status, body)}
	err.applyCodexFailure(body, headers...)
	return err
}

func newCodexWebsocketHandshakeStatusErr(status int, body []byte, headers http.Header) statusErrWithHeaders {
	return statusErrWithHeaders{statusErr: newCodexWebsocketStatusErr(status, body, headers), headers: headers.Clone()}
}

func (e statusErrWithHeaders) Headers() http.Header {
	headers := e.headers.Clone()
	// Public retry timing must agree with a more specific quota reset.
	quota := e.codexLimit == helps.CodexAccountQuota || e.codexLimit == helps.CodexModelQuota
	if e.retryAfter != nil && (quota || headers.Get("Retry-After") == "") {
		if headers == nil {
			return e.statusErr.Headers()
		}
		headers.Set("Retry-After", e.statusErr.Headers().Get("Retry-After"))
	}
	return headers
}

func parseCodexWebsocketError(payload []byte) (error, bool) {
	if len(payload) == 0 {
		return nil, false
	}
	if helps.CodexResponseEventType(payload) != "error" {
		return nil, false
	}
	status := helps.CodexTerminalHTTPStatus(payload)
	headers := parseCodexWebsocketErrorHeaders(payload)
	if status == 0 && (len(headers) != 0 || bytes.Contains(payload, []byte(`"headers"`))) {
		status = helps.CodexBootstrapOverloadStatus(payload)
		if status == 0 && isCodexWebsocketConnectionLimitError(payload) {
			status = http.StatusTooManyRequests
		}
	}
	statusError := newCodexWebsocketStatusErr(status, payload, headers)
	if statusError.code == 0 {
		return nil, false
	}
	statusError.msg = string(buildCodexWebsocketErrorPayload(payload, statusError.code))
	statusError.responseBody = string(payload)
	if isCodexWebsocketConnectionLimitError(payload) && parseCodexRetryAfter(statusError.code, payload, time.Now()) == nil {
		retryAfter := time.Duration(0)
		statusError.retryAfter = &retryAfter
	}
	return statusErrWithHeaders{
		statusErr: statusError,
		headers:   headers,
	}, true
}

func buildCodexWebsocketErrorPayload(payload []byte, status int) []byte {
	out := []byte(`{}`)
	out, _ = sjson.SetBytes(out, "status", status)

	if failure := helps.CodexTerminalErrorNode(payload); failure.Type == gjson.String {
		out, _ = sjson.SetBytes(out, "error.message", failure.Str)
		for _, key := range []string{"code", "param"} {
			if value := gjson.GetBytes(payload, key); value.Type == gjson.String {
				out, _ = sjson.SetBytes(out, "error."+key, value.Str)
			}
		}
		return out
	}
	if bodyNode := gjson.GetBytes(payload, "body"); bodyNode.Exists() {
		out, _ = sjson.SetRawBytes(out, "body", []byte(bodyNode.Raw))
		if bodyErrorNode := bodyNode.Get("error"); bodyErrorNode.Exists() {
			out, _ = sjson.SetRawBytes(out, "error", []byte(bodyErrorNode.Raw))
			return out
		}
	}

	if errNode := gjson.GetBytes(payload, "error"); errNode.Exists() {
		out, _ = sjson.SetRawBytes(out, "error", []byte(errNode.Raw))
		return out
	}
	if node := gjson.GetBytes(payload, "response.error"); node.IsObject() {
		out, _ = sjson.SetRawBytes(out, "error", []byte(node.Raw))
		return out
	}
	if helps.ClassifyCodexLimit(payload) != helps.CodexNoLimit {
		out, _ = sjson.SetBytes(out, "error.code", gjson.GetBytes(payload, "code").String())
		kind := "rate_limit_error"
		if helps.IsCodexUsageLimitError(payload) {
			kind = "usage_limit_reached"
		}
		out, _ = sjson.SetBytes(out, "error.type", kind)
		out, _ = sjson.SetBytes(out, "error.message", gjson.GetBytes(payload, "message").String())
		return out
	}

	if message := gjson.GetBytes(payload, "message").Str; message != "" {
		out, _ = sjson.SetBytes(out, "error.message", message)
		out, _ = sjson.SetBytes(out, "error.code", gjson.GetBytes(payload, "code").String())
		return out
	}
	out, _ = sjson.SetBytes(out, "error.type", "server_error")
	out, _ = sjson.SetBytes(out, "error.message", http.StatusText(status))
	return out
}

func isCodexWebsocketConnectionLimitError(payload []byte) bool {
	if len(payload) == 0 {
		return false
	}
	for _, path := range []string{"error.code", "error.type", "body.error.code", "body.error.type", "code", "error"} {
		if strings.TrimSpace(gjson.GetBytes(payload, path).String()) == "websocket_connection_limit_reached" {
			return true
		}
	}
	return false
}

func parseCodexWebsocketErrorHeaders(payload []byte) http.Header {
	headersNode := gjson.GetBytes(payload, "headers")
	mapped := make(http.Header)
	headersNode.ForEach(func(key, value gjson.Result) bool {
		name := strings.TrimSpace(key.String())
		if name == "" {
			return true
		}
		switch value.Type {
		case gjson.String:
			if v := strings.TrimSpace(value.String()); v != "" {
				mapped.Set(name, v)
			}
		case gjson.Number, gjson.True, gjson.False:
			if v := strings.TrimSpace(value.Raw); v != "" {
				mapped.Set(name, v)
			}
		default:
		}
		return true
	})
	// Nested headers are untrusted body data. Only retry hints are
	// meaningful, and explicit transport headers take precedence.
	for _, path := range []string{"error.headers", "response.error.headers", "body.error.headers"} {
		gjson.GetBytes(payload, path).ForEach(func(k, v gjson.Result) bool {
			key := http.CanonicalHeaderKey(k.Str)
			if (key == "Retry-After" || key == "Retry-After-Ms") && mapped.Get(key) == "" && (v.Type == gjson.String || v.Type == gjson.Number) {
				value := strings.TrimSpace(v.String())
				if len(value) <= 64 && !strings.ContainsAny(value, "\r\n") {
					mapped.Set(key, value)
				}
			}
			return true
		})
	}
	if len(mapped) == 0 {
		return nil
	}
	return mapped
}
