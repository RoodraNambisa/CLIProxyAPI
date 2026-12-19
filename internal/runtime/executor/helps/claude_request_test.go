package helps

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/tidwall/sjson"
)

func TestClaude351MetadataEntrypoint(t *testing.T) {
	const identity = `{"device_id":"fixture","account_uuid":"","session_id":"session"`
	for _, tc := range []struct {
		name, suffix string
		want         bool
	}{
		{"omitted", `}`, true},
		{"matching", `,"cc_entrypoint":"sdk-cli"}`, true},
		{"fork", `,"parent_session_id":"parent","cc_entrypoint":"sdk-cli"}`, true},
		{"wrong entrypoint", `,"cc_entrypoint":"cli"}`, false},
		{"empty", `,"cc_entrypoint":""}`, false},
		{"wrong type", `,"cc_entrypoint":7}`, false},
		{"null", `,"cc_entrypoint":null}`, false},
		{"unknown", `,"other":true}`, false},
		{"duplicate", `,"cc_entrypoint":"cli","cc_entrypoint":"sdk-cli"}`, false},
		{"malformed", `,,}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, err := sjson.SetBytes([]byte(`{}`), "metadata.user_id", identity+tc.suffix)
			if err != nil {
				t.Fatal(err)
			}
			r := ClaudeRequest{Headers: http.Header{"X-Claude-Code-Session-Id": {"session"}}, Body: body}
			if got := r.matchesClientMetadata("sdk-cli"); got != tc.want {
				t.Errorf("metadata match = %t, want %t", got, tc.want)
			}
			r.Headers.Set("X-Claude-Code-Session-Id", "other")
			if r.matchesClientMetadata("sdk-cli") {
				t.Error("accepted a mismatched session")
			}
		})
	}
}

func TestClaude351BetaGates(t *testing.T) {
	const features = `{"speed":"fast","thinking":{"type":"adaptive","display":"updates","block_binding":{}},"output_config":{"effort":"high","format":{"type":"json_schema"}},"thread":{},"diagnostics":{},"tools":[{"type":"tool_search_tool_regex_20251119"},{"type":"advisor_20260301"}],"fallbacks":[]}`
	cli := "claude-cli/2.1.351 (external, cli)"
	r := ClaudeRequest{Headers: http.Header{"User-Agent": {cli}}, Body: []byte(features)}
	all := strings.Split(r.BetaHeader(true, false), ",")
	count := strings.Split(r.BetaHeader(false, true), ",")
	plain := strings.Split((ClaudeRequest{Body: []byte(`{"speed":"standard","tools":[{"name":"plain"}],"thinking":{"type":"disabled","display":"updates"},"output_config":{"effort":"low"}}`)}).BetaHeader(false, false), ",")
	for _, beta := range []string{
		claudeOAuthBeta, "fast-mode-2026-02-01", "thinking-display-updates-2026-08-18", "thinking-binding-controls-2026-08-01",
		"structured-outputs-2025-12-15", "effort-2025-11-24", "message-threads-2026-08-12", "cache-diagnosis-2026-04-07",
		"advanced-tool-use-2025-11-20", "server-side-fallback-2026-06-01", "fallback-credit-2026-06-01",
	} {
		if !slices.Contains(all, beta) || slices.Contains(count, beta) || slices.Contains(plain, beta) {
			t.Errorf("incorrect gate for %s", beta)
		}
	}
	if !slices.Contains(count, "token-counting-2024-11-01") || slices.Contains(all, "token-counting-2024-11-01") {
		t.Error("token counting beta did not follow the operation")
	}
	if !slices.Contains(all, "advisor-tool-2026-03-01") || !slices.Contains(count, "advisor-tool-2026-03-01") {
		t.Error("missing advisor capability")
	}
	if slices.Contains(plain, claudeCodeBeta) {
		t.Error("non-CLI caller gained a CLI beta")
	}
	r.Body = nil
	if !strings.Contains(r.BetaHeader(false, false), "redact-thinking-") {
		t.Error("missing CLI redaction default")
	}
	r.Headers.Set("User-Agent", "claude-cli/2.1.351 (external, sdk-cli)")
	if strings.Contains(r.BetaHeader(false, false), "redact-thinking-") {
		t.Error("SDK inherited CLI redaction")
	}
}

func TestClaude351BetaHeaderAndBodyMerge(t *testing.T) {
	r := ClaudeRequest{
		Headers: http.Header{"Anthropic-Beta": {"future-1, future-1,not-oauth", "future-2,interleaved-thinking-new"}},
		Betas:   []string{"future-2, future-3", "bad\r\nvalue", "future-3", claudeOAuthBeta},
	}
	want := "future-1,not-oauth,future-2,interleaved-thinking-new,interleaved-thinking-2025-05-14,future-3"
	if got := r.BetaHeader(false, false); got != want {
		t.Errorf("beta = %q, want %q", got, want)
	}
	if got := r.BetaHeader(true, false); strings.Count(got, claudeOAuthBeta) != 1 {
		t.Errorf("OAuth beta missing or duplicated: %q", got)
	}
}

func TestClaude351TurnAndCacheBetas(t *testing.T) {
	const request = `{
		"system":[{"type":"text","text":"guide","cache_control":{"type":"ephemeral","ttl":"1h"}}],
		"messages":[{"role":"system","clear_at":"next_user_message","content":[{"type":"tool_addition","tool":{"definition":{"name":"example"}}}]},
		{"role":"user","content":[{"type":"text","text":"hi","cache_control":{"type":"ephemeral","evict_on_complete":true}}],"output_config":{"timing":{},"effort":"low"}}]
	}`
	r := ClaudeRequest{Body: []byte(request)}
	enabled := strings.Split(r.BetaHeader(false, false), ",")
	plain := strings.Split((ClaudeRequest{Body: []byte(`{"messages":[{"role":"user","content":"{\"type\":\"tool_addition\",\"cache_control\":{\"ttl\":\"1h\",\"evict_on_complete\":true}}"}]}`)}).BetaHeader(false, false), ",")
	for _, beta := range []string{"extended-cache-ttl-2025-04-11", "prompt-caching-evict-2026-05-12", "per-turn-control-2026-07-01", "timing-2026-09-09", "mid-conversation-system-clear-at-2026-08-21", "mid-conversation-tool-changes-2026-07-01", "inline-tools-2026-09-15"} {
		if !slices.Contains(enabled, beta) || slices.Contains(plain, beta) {
			t.Errorf("incorrect turn gate for %s", beta)
		}
	}
}

func TestClaude351CountNormalization(t *testing.T) {
	const original = `{"system":"caller","messages":[],"speed":"fast","metadata":{"user_id":"fixture"},"context_management":{},"diagnostics":{}}`
	for _, tc := range []struct {
		url       string
		responses bool
		want      string
	}{
		{"https://api.anthropic.com/", false, `{"system":"caller","messages":[]}`},
		{"https://api.anthropic.com.example.invalid", false, original},
		{"https://example.invalid", true, strings.Replace(original, `,"speed":"fast"`, "", 1)},
	} {
		before := []byte(original)
		got := NormalizeClaudeCountRequest(before, tc.url, tc.responses)
		if string(got) != tc.want || string(before) != original {
			t.Errorf("count normalization for %q = %s", tc.url, got)
		}
	}
}
