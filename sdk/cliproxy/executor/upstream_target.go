package executor

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// Record only known API suffixes. Gateway prefixes, deployment names,
// resource keys, request paths, queries and fragments can all contain secrets.
var targetRoutes = [...]string{
	"/backend-api/codex/responses/compact", "/backend-api/codex/responses",
	"/backend-api/codex/realtime/calls", "/backend-api/codex/images/generations", "/backend-api/codex/images/edits",
	"/live/sessions/{id}/attach", "/live/sessions/{id}/fork", "/live/sessions/{id}/content",
	"/live/connections/{id}", "/live/connections", "/live/sessions",
	"/realtime/translations/client_secrets", "/realtime/translations/calls", "/realtime/translations",
	"/realtime/client_secrets", "/realtime/calls/{id}/hangup", "/realtime/calls", "/realtime",
	"/audio/transcriptions", "/audio/translations", "/audio/speech", "/messages/count_tokens",
	"/responses/compact", "/responses", "/chat/completions", "/completions", "/messages", "/decisions",
	"/images/generations", "/images/edits", "/interactions", "/embeddings", "/videos", "/files",
	"/models/{model}:generateContent", "/models/{model}:streamGenerateContent", "/models/{model}:countTokens",
}

func targetPath(path string) string {
	path = strings.TrimRight(path, "/")
	for _, pattern := range targetRoutes {
		if strings.HasSuffix(path, pattern) {
			if strings.HasSuffix(strings.TrimSuffix(path, pattern), "/v1") {
				return "/v1" + pattern
			}
			return pattern
		}
	}
	// Match an opaque resource ID only in these operation positions.
	if before, after, ok := strings.Cut(path, "/live/sessions/"); ok {
		if _, op, ok := strings.Cut(after, "/"); ok && (op == "attach" || op == "fork" || op == "content") {
			return targetPath(before + "/live/sessions/{id}/" + op)
		}
	}
	if strings.Contains(path, "/live/connections/") {
		return "/live/connections/{id}"
	}
	if strings.Contains(path, "/realtime/calls/") && strings.HasSuffix(path, "/hangup") {
		return "/realtime/calls/{id}/hangup"
	}
	for _, op := range []string{"generateContent", "streamGenerateContent", "countTokens"} {
		if strings.HasSuffix(path, ":"+op) {
			return "/models/{model}:" + op
		}
	}
	return ""
}

// SafeUpstreamTarget builds an ASCII origin and a public path template. Use
// the parsed transport URL rather than an incoming Host or configured alias.
func SafeUpstreamTarget(u *url.URL) string {
	if u == nil {
		return ""
	}
	switch u.Scheme {
	case "http", "https", "ws", "wss":
	default:
		return ""
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if host == "" || len(host) > 140 {
		return ""
	}
	if ip := net.ParseIP(host); ip != nil {
		host = ip.String()
		if strings.Contains(host, ":") {
			host = "[" + host + "]"
		}
	} else {
		for _, part := range strings.Split(host, ".") {
			if len(part) == 0 || len(part) > 48 || strings.HasPrefix(part, "sk-") || strings.HasPrefix(part, "ghp-") {
				return ""
			}
			for _, c := range part {
				if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
					return ""
				}
			}
		}
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if n == 0 || err != nil {
			return ""
		}
		host += ":" + strconv.FormatUint(n, 10)
	}
	return u.Scheme + "://" + host + targetPath(u.Path)
}

func UpstreamTarget(raw string) string {
	if len(raw) == 0 || len(raw) > 8192 {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return SafeUpstreamTarget(u)
}

// The dispatch mark still decides whether an attempt counts. Bind transport
// metadata to the same reservation, never to a subsequently selected sibling.
func SetUpstreamTarget(ctx context.Context, u *url.URL) {
	if ctx == nil {
		return
	}
	a, _ := executionBinding(ctx)
	if a == nil || a.diagnostics == nil {
		return
	}
	target := SafeUpstreamTarget(u)
	d := a.diagnostics
	d.mu.Lock()
	a.target = target
	a.sse = false
	if u != nil {
		switch u.Scheme {
		case "http", "https":
			a.ws.UpstreamTransport = WSTransportHTTP
		case "ws", "wss":
			a.ws.UpstreamTransport = WSTransportWebSocket
		}
	}
	d.mu.Unlock()
}

func SetWebsocketTarget(ctx context.Context, raw string) {
	if u, err := url.Parse(raw); err == nil {
		SetUpstreamTarget(ctx, u)
	}
}

// MarkHTTPResponse distinguishes an actual event stream from an HTTP
// request that merely advertised an SSE preference.
func MarkHTTPResponse(ctx context.Context, resp *http.Response) {
	if ctx == nil || resp == nil {
		return
	}
	kind, _, _ := strings.Cut(resp.Header.Get("Content-Type"), ";")
	if !strings.EqualFold(strings.TrimSpace(kind), "text/event-stream") {
		return
	}
	a, _ := executionBinding(ctx)
	if a == nil || a.diagnostics == nil {
		return
	}
	a.diagnostics.mu.Lock()
	a.sse = a.ws.UpstreamTransport == WSTransportHTTP
	a.diagnostics.mu.Unlock()
}

func DispatchedTarget(ctx context.Context) string {
	target, _ := DispatchedEndpoint(ctx)
	return target
}

// DispatchedEndpoint returns the observed destination and protocol for this attempt.
func DispatchedEndpoint(ctx context.Context) (string, string) {
	if ctx == nil {
		return "", ""
	}
	a, _ := executionBinding(ctx)
	if a == nil || a.diagnostics == nil || !a.dispatched.Load() {
		return "", ""
	}
	if owner, ok := ctx.Value(requestExecutionDiagnosticsContextKey{}).(*RequestExecutionDiagnostics); ok && owner != a.diagnostics {
		return "", ""
	}
	a.diagnostics.mu.Lock()
	defer a.diagnostics.mu.Unlock()
	if a.sse {
		return a.target, "sse"
	}
	return a.target, a.ws.UpstreamTransport.String()
}
