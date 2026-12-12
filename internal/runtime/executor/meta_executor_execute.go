package executor

import (
	"bytes"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// applyMetaClientIdentity stamps the headers Muse Code 1.4.14 sends on
// /v1/responses. Tool-bearing subscription requests also need the canonical
// tool namespace. Session ids are a fresh UUID-7 per request so
// proxy traffic does not reuse one Muse session across unrelated clients.
func applyMetaClientIdentity(req *http.Request) {
	if req == nil {
		return
	}
	req.Header.Set("User-Agent", metaUserAgent())
	req.Header.Set("X-Client-Id", metaClientSurface)
	if strings.TrimSpace(req.Header.Get("X-Tbh-Session-Id")) != "" {
		return
	}
	id, err := uuid.NewV7()
	if err != nil {
		id = uuid.New()
	}
	sessionID := id.String()
	req.Header.Set("X-Tbh-Session-Id", sessionID)
	req.Header.Set("X-Meta-Ai-Gateway-Session-Id", sessionID)
	req.Header.Set("X-Tbh-Thread-Id", sessionID)
	req.Header.Set("X-Tbh-Root-Session-Id", sessionID)
	req.Header.Set("X-Tbh-Agent-Role", "main")
}

func isMetaContributorModel(model string) bool {
	base := strings.TrimSpace(thinking.ParseSuffix(strings.TrimSpace(model)).ModelName)
	return strings.HasSuffix(strings.ToLower(base), "-contributor")
}

func applyMetaAPIHeaders(req *http.Request, auth *cliproxyauth.Auth, token string, stream bool, clientHeaders http.Header, model ...string) {
	req.Header.Set("Content-Type", "application/json")
	if strings.TrimSpace(token) != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	} else {
		req.Header.Del("Authorization")
	}
	applyMetaClientIdentity(req)
	for _, m := range model {
		if isMetaContributorModel(m) {
			req.Header.Set("X-Tbh-Contributor-Mode", "1")
			break
		}
	}
	if stream {
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set("Cache-Control", "no-cache")
	} else {
		req.Header.Set("Accept", "application/json")
	}
	var attrs map[string]string
	if auth != nil {
		attrs = auth.Attributes
	}
	util.ApplyCustomHeadersFromAttrs(req, attrs)
}

const (
	metaNotFoundCooldown           = 5 * time.Minute
	metaSubscriptionUsageEventType = "response.subscription_usage"
)

var metaEventTag = []byte("event:")

func isMetaSubscriptionUsageEvent(eventType string, eventData []byte) bool {
	if eventType == metaSubscriptionUsageEventType {
		return true
	}
	if eventType == "" && len(eventData) > 0 && gjson.GetBytes(eventData, "subscription").IsObject() {
		return true
	}
	return false
}

func wrapMetaUpstreamError(statusCode int, body []byte) error {
	se := statusErr{code: statusCode, msg: string(body)}
	if statusCode == http.StatusTooManyRequests {
		if retryAfter := parseMetaRetryAfter(statusCode, body, time.Now()); retryAfter != nil {
			se.retryAfter = retryAfter
		}
		if isMetaSubscriptionQuota(statusCode, body) {
			return metaRateLimitError{statusErr: se, credentialScoped: true}
		}
	}
	if statusCode == http.StatusNotFound {
		if retryAfter := parseMetaRetryAfter(statusCode, body, time.Now()); retryAfter != nil {
			se.retryAfter = retryAfter
		} else {
			retry := metaNotFoundCooldown
			se.retryAfter = &retry
		}
	}
	return se
}

func metaStreamEventError(eventData []byte) error {
	eventType := gjson.GetBytes(eventData, "type").String()
	if eventType != "error" && eventType != "response.failed" {
		return nil
	}
	statusCode := http.StatusBadGateway
	if code := int(gjson.GetBytes(eventData, "error.code").Int()); code >= 400 && code <= 599 {
		statusCode = code
	}
	return wrapMetaUpstreamError(statusCode, eventData)
}

func isMetaTerminalResponseEvent(eventType string) bool {
	return eventType == "response.completed" || eventType == "response.incomplete" || eventType == "response.done"
}

func normalizeMetaTerminalEventForTranslation(eventData []byte, eventType string) (string, []byte) {
	if eventType != "response.done" {
		return eventType, eventData
	}
	targetType := "response.completed"
	if strings.EqualFold(strings.TrimSpace(gjson.GetBytes(eventData, "response.status").String()), "incomplete") {
		targetType = "response.incomplete"
	}
	updated, err := sjson.SetBytes(eventData, "type", targetType)
	if err != nil {
		return eventType, eventData
	}
	return targetType, updated
}

func metaAsCompletedEvent(data []byte) ([]byte, bool) {
	trimmed := bytes.TrimSpace(data)
	if !gjson.ValidBytes(trimmed) {
		return nil, false
	}
	root := gjson.ParseBytes(trimmed)
	eventType := root.Get("type").String()
	switch eventType {
	case "response.completed", "response.incomplete", "response.done":
		_, normalized := normalizeMetaTerminalEventForTranslation(trimmed, eventType)
		return normalized, true
	}
	if root.Get("object").String() == "response" || root.Get("output").Exists() {
		wrapped, errSet := sjson.SetRawBytes([]byte(`{"type":"response.completed"}`), "response", trimmed)
		if errSet != nil {
			return nil, false
		}
		return wrapped, true
	}
	return nil, false
}
