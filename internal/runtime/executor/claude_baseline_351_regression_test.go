package executor

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestClaudeBaselineAndClientVersions(t *testing.T) {
	resetClaudeDeviceProfileCache()
	t.Cleanup(resetClaudeDeviceProfileCache)
	stabilize := true
	cfg := &config.Config{ClaudeHeaderDefaults: config.ClaudeHeaderDefaults{StabilizeDeviceProfile: &stabilize}}
	auth := &coreauth.Auth{ID: t.Name()}
	for _, ua := range []string{
		"claude-cli/2.1.352 (external, sdk-ts, agent-sdk/0.3.220)",
		"claude-cli/2.1.351 (external, claude-vscode, agent-sdk/0.3.220)",
		"claude-cli/2.1.321 (external, sdk-cli)",
	} {
		h := http.Header{"User-Agent": {ua}, "X-Stainless-Package-Version": {"0.127.0"}, "X-Stainless-Runtime-Version": {"v26.12.0"}}
		req := newClaudeHeaderTestRequest(t, h)
		applyClaudeHeaders(req, auth, "fixture", false, nil, cfg)
		assertClaudeFingerprint(t, req.Header, ua, "0.127.0", "v26.12.0", "MacOS", "arm64")
	}
	req := newClaudeHeaderTestRequest(t, nil)
	applyClaudeHeaders(req, auth, "fixture", false, nil, cfg)
	assertClaudeFingerprint(t, req.Header, "claude-cli/2.1.354 (external, cli)", "0.128.0", "v26.12.1", "MacOS", "arm64")
	if got := helps.DefaultClaudeVersion(cfg); got != "2.1.354" {
		t.Errorf("default version = %q", got)
	}
	cfg.ClaudeHeaderDefaults.UserAgent = "claude-cli/2.1.330 (external, sdk-cli)"
	if got := helps.DefaultClaudeVersion(cfg); got != "2.1.330" {
		t.Errorf("configured version = %q", got)
	}
	if req.Header.Get("X-Claude-1P-Request-Class") != "" || req.Header.Get("X-Claude-Code-Request-Class") != "" {
		t.Error("default headers introduced an undeclared request class")
	}
}

func TestClaude351RequestClass(t *testing.T) {
	const legacy, current = "X-Claude-Code-Request-Class", "X-Claude-1P-Request-Class"
	const payload = `{"metadata":{"user_id":"{\"device_id\":\"fixture\",\"account_uuid\":\"\",\"session_id\":\"session\",\"cc_entrypoint\":\"cli\"}"}}`
	for _, tc := range []struct {
		name, version, wantLegacy, wantCurrent string
	}{
		{"before floor", "2.1.320", "", ""},
		{"floor", "2.1.321", "main", ""},
		{"prior", "2.1.344", "main", ""},
		{"boundary", "2.1.345", "main", "main"},
		{"baseline", "2.1.351", "main", "main"},
		{"newer patch", "2.1.352", "main", "main"},
		{"malformed", "2.1.351x", "", ""},
		{"different release", "2.2.351", "", ""},
		{"missing declaration", "2.1.351", "main", ""},
		{"wrong entrypoint", "2.1.351", "", ""},
		{"different host", "2.1.351", "", ""},
		{"count", "2.1.351", "", ""},
		{"custom UA", "2.1.351", "", ""},
		{"custom class", "2.1.351", "main", "configured"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := http.Header{"User-Agent": {"claude-cli/" + tc.version + " (external, cli)"}, "X-App": {"cli"}, "X-Claude-Code-Session-Id": {"session"}, "Anthropic-Beta": {"other", "claude-code-20250219"}}
			h.Set(legacy, "main")
			h.Set(current, "main")
			req := newClaudeHeaderTestRequest(t, h)
			auth := &coreauth.Auth{ID: t.Name(), Attributes: map[string]string{"api_key": "fixture"}}
			r := &helps.ClaudeRequest{Headers: h, Body: []byte(payload)}
			switch tc.name {
			case "missing declaration":
				h.Del(current)
			case "wrong entrypoint":
				h.Set("User-Agent", "claude-cli/2.1.351 (external, sdk-cli)")
			case "different host":
				req.URL.Host = "example.invalid"
			case "count":
				req.URL.Path += "/count_tokens"
			case "custom UA":
				auth.Attributes["header:User-Agent"] = "client/1"
			case "custom class":
				auth.Attributes["header:"+current] = "configured"
			}
			applyClaudeHeaders(req, auth, "fixture", false, r, nil)
			if got, got1P := req.Header.Get(legacy), req.Header.Get(current); got != tc.wantLegacy || got1P != tc.wantCurrent {
				t.Errorf("classes = (%q, %q), want (%q, %q)", got, got1P, tc.wantLegacy, tc.wantCurrent)
			}
			if string(r.Body) != payload {
				t.Error("client metadata changed")
			}
		})
	}
}

func TestClaude351AcrossOperations(t *testing.T) {
	const ua = "claude-cli/2.1.345 (external, sdk-cli, agent-sdk/0.3.220)"
	for _, op := range []string{"execute", "stream", "count"} {
		t.Run(op, func(t *testing.T) {
			captured := make(chan bool, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				payload, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					return
				}
				betas := strings.Split(r.Header.Get("Anthropic-Beta"), ",")
				if slices.Contains(betas, "1") || slices.Contains(betas, "{}") || !slices.Contains(betas, "custom-body") || !slices.Contains(betas, "custom-header") || slices.Contains(betas, "oauth-2025-04-20") ||
					slices.Contains(betas, "fast-mode-2026-02-01") != (op != "count") || slices.Contains(betas, "token-counting-2024-11-01") != (op == "count") ||
					slices.Contains(betas, "thinking-display-updates-2026-08-18") != (op != "count") || slices.Contains(betas, "redact-thinking-2026-02-12") {
					t.Errorf("unexpected betas %v", betas)
				}
				if r.UserAgent() != ua || gjson.GetBytes(payload, "betas").Exists() || gjson.GetBytes(payload, "metadata.user_id").String() != "fixture" || gjson.GetBytes(payload, "system.0.text").String() != "caller system" {
					t.Error("client version, metadata, system or beta normalization changed")
				}
				captured <- true
				writeClaudeCompatibilityFixture(w, op)
			}))
			t.Cleanup(server.Close)
			exec := NewClaudeExecutor(&config.Config{SDKConfig: sdkconfig.SDKConfig{ProxyURL: "direct"}})
			auth := &coreauth.Auth{ID: t.Name(), Provider: "claude", Attributes: map[string]string{"api_key": "fixture", "base_url": server.URL}}
			payload := []byte(`{"messages":[{"role":"user","content":"test"}],"system":[{"type":"text","text":"caller system"}],"metadata":{"user_id":"fixture"},"thinking":{"type":"adaptive","display":"updates"},"speed":"fast","betas":["custom-body","custom-header",null,1,{}]}`)
			before := bytes.Clone(payload)
			req := core.Request{Model: "claude-fixture", Payload: payload}
			opts := core.Options{SourceFormat: translator.FormatClaude, Headers: http.Header{"user-agent": {ua}, "anthropic-beta": {"custom-header,redact-thinking-2026-02-12"}}}
			var err error
			switch op {
			case "execute":
				_, err = exec.Execute(t.Context(), auth, req, opts)
			case "stream":
				var result *core.StreamResult
				result, err = exec.ExecuteStream(t.Context(), auth, req, opts)
				if err == nil {
					for chunk := range result.Chunks {
						if chunk.Err != nil {
							err = chunk.Err
						}
					}
				}
			case "count":
				_, err = exec.CountTokens(t.Context(), auth, req, opts)
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(captured) != 1 || !bytes.Equal(before, payload) {
				t.Fatalf("expected one %s request and an unmodified caller body", op)
			}
		})
	}
}

func TestClaudeNativeVersionFloor(t *testing.T) {
	const userAgent = "claude-cli/2.1.351 (external, cli)"
	headers := http.Header{"User-Agent": {userAgent}}
	for _, stable := range []bool{true, false} {
		cfg := &config.Config{ClaudeHeaderDefaults: config.ClaudeHeaderDefaults{StabilizeDeviceProfile: &stable, UserAgent: "claude-cli/2.1.354 (external, cli)"}}
		for _, floor := range []string{"2.1.351", "2.1.352", "2.1.354-dev", "2.2.1", "2.1.321", ""} {
			cfg.ClaudeHeaderDefaults.MinNativeVersion = floor
			req := newClaudeHeaderTestRequest(t, headers)
			applyClaudeHeaders(req, &coreauth.Auth{ID: t.Name()}, "fixture", false, nil, cfg)
			want := userAgent
			if floor == "2.1.352" {
				want = cfg.ClaudeHeaderDefaults.UserAgent
			}
			if req.Header.Get("User-Agent") != want {
				t.Errorf("%t %s: %s", stable, floor, req.Header.Get("User-Agent"))
			}
		}
	}
}
