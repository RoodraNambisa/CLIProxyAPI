package helps

import (
	"context"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// ClaudeRequest carries caller headers and the final payload after body betas
// have been lifted. It is never retained between requests.
type ClaudeRequest struct {
	MinimumPatch int
	Headers      http.Header
	Body         []byte
	Betas        []string
}

// ClaudeRequestHeaders also supports SDK callers without a Gin request.
func ClaudeRequestHeaders(ctx context.Context, fallback ...http.Header) http.Header {
	if incoming := originalHeaders(ctx); len(incoming) != 0 {
		return incoming
	}
	if len(fallback) == 0 {
		return nil
	}
	// SDK requests can carry raw lowercase keys. Canonicalize a copy only
	// when needed so Header.Get and Header.Values see all declared fields.
	headers := fallback[0]
	for name := range headers {
		if http.CanonicalHeaderKey(name) != name {
			canonical := make(http.Header, len(headers))
			for key, values := range headers {
				for _, value := range values {
					canonical.Add(key, value)
				}
			}
			return canonical
		}
	}
	return headers
}

var claudeCodeClientPattern = regexp.MustCompile(`^claude-cli/2\.1\.([1-9][0-9]*) \(external, *(cli|sdk-cli|sdk-ts|claude-vscode)(?:, *[a-zA-Z0-9_-]+/[^\s,()]+)*\)$`)

// The 2.1 protocol keeps native metadata local to the current request.
func claudeCodeClient(ua string, minimum int) (entrypoint string, patch int, ok bool) {
	match := claudeCodeClientPattern.FindStringSubmatch(ua)
	if match == nil {
		return "", 0, false
	}
	patch, err := strconv.Atoi(match[1])
	if minimum <= 0 {
		minimum = 321
	}
	return match[2], patch, err == nil && patch >= minimum
}

// Check the optional entrypoint in the JSON-encoded user_id without changing
// caller-owned metadata, including parent_session_id on forked sessions.
func (r ClaudeRequest) matchesClientMetadata(entrypoint string) bool {
	userID := gjson.GetBytes(r.Body, "metadata.user_id")
	if userID.Type != gjson.String || !gjson.Valid(userID.Str) {
		return false
	}
	fields := gjson.Parse(userID.Str)
	if !fields.IsObject() {
		return false
	}
	seen := make(map[string]bool, 5)
	valid := true
	fields.ForEach(func(key, value gjson.Result) bool {
		if seen[key.Str] || value.Type != gjson.String {
			valid = false
			return false
		}
		seen[key.Str] = true
		switch key.Str {
		case "device_id", "parent_session_id":
			valid = value.Str != ""
		case "account_uuid":
		case "session_id":
			valid = value.Str != "" && value.Str == r.Headers.Get("X-Claude-Code-Session-Id")
		case "cc_entrypoint":
			valid = value.Str == entrypoint
		default:
			valid = false
		}
		return valid
	})
	return valid && seen["device_id"] && seen["account_uuid"] && seen["session_id"]
}

// ForwardRequestClass only forwards classes declared by the caller. A default
// or overridden User-Agent must never enable a newer client's request fields.
func (r ClaudeRequest) ForwardRequestClass(dst http.Header) {
	const legacy = "X-Claude-Code-Request-Class"
	const current = "X-Claude-1P-Request-Class"
	if r.Headers.Get(legacy) == "" && r.Headers.Get(current) == "" {
		return
	}
	ua := r.Headers.Get("User-Agent")
	entrypoint, patch, ok := claudeCodeClient(ua, r.MinimumPatch)
	if !ok || ua != dst.Get("User-Agent") || !r.matchesClientMetadata(entrypoint) {
		return
	}
	if app := r.Headers.Get("X-App"); app != "cli" && app != "cli-bg" {
		return
	}
	if !hasClaudeCodeBeta(r.Headers.Values("Anthropic-Beta")) {
		return
	}
	for _, key := range []string{legacy, current} {
		if key == current && patch < 345 {
			continue
		}
		if values := r.Headers.Values(key); len(values) == 1 && dst.Get(key) == "" {
			dst.Set(key, values[0])
		}
	}
}

// NormalizeClaudeCountRequest removes generation-only options from direct
// token counts. Custom gateways may support additional counting fields.
func NormalizeClaudeCountRequest(body []byte, baseURL string, fromResponses bool) []byte {
	direct := strings.EqualFold(strings.TrimRight(baseURL, "/"), "https://api.anthropic.com")
	if direct || fromResponses {
		body, _ = sjson.DeleteBytes(body, "speed")
	}
	if direct {
		for _, key := range []string{"metadata", "context_management", "diagnostics"} {
			body, _ = sjson.DeleteBytes(body, key)
		}
	}
	return body
}
