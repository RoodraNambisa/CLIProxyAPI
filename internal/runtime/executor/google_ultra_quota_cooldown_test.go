package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/constant"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

const (
	ultraMonthlyErrorBody = `{"error":{"message":"You've reached your monthly Google AI Ultra allowance in third-party apps. Switch to a Gemini API key or wait for it to reset.","code":"RESOURCE_EXHAUSTED"}}`
	ultraDailyErrorBody   = `{"error":{"message":"You have reached today's AI Ultra limit for gemini-4-neon. It refreshes in 2 hours, 15 minutes and 30 seconds.","code":"RESOURCE_EXHAUSTED"}}`
)

func ultraQuotaFixture() (*config.Config, *auth.Auth) {
	cfg := &config.Config{GoogleUltra: config.GoogleUltraConfig{ClientID: "client", ClientSecret: "fixture", ClientVersion: "test/1"}}
	a := &auth.Auth{
		ID: "ultra-test", Provider: constant.GoogleUltra,
		Attributes: map[string]string{
			"base_url":        "https://fixture.invalid/gemini/v1beta/",
			"header:X-Static": "ok", "header:X-Client": "$X-Secret",
			"header:DPoP": "bad", "header:X-Goog-Api-Key": "bad", "header:X-Goog-User-Project": "bad",
		},
		Metadata: map[string]any{"access_token": "fixture", "refresh_token": "refresh"},
	}
	return cfg, a
}

func ultraQuotaRequest(model string) core.Request {
	return core.Request{Model: model, Payload: []byte(fmt.Sprintf(`{"model":%q,"input":"test"}`, model))}
}

func ultraQuotaResponse(r *http.Request, status int, body string) *http.Response {
	if r.Body != nil {
		_ = r.Body.Close()
	}
	contentType := "application/json"
	if strings.HasPrefix(body, "data:") {
		contentType = "text/event-stream"
	}
	return &http.Response{Request: r, StatusCode: status, Header: http.Header{"Content-Type": {contentType}}, Body: io.NopCloser(strings.NewReader(body))}
}

func runUltraQuotaRequest(ctx context.Context, e *GoogleUltraExecutor, a *auth.Auth, stream bool) error {
	req := ultraQuotaRequest("gemini-4-neon")
	opts := core.Options{SourceFormat: translator.FormatInteractions, Stream: stream, Headers: http.Header{"X-Secret": {"private"}}}
	if !stream {
		_, err := e.Execute(ctx, a, req, opts)
		return err
	}
	result, err := e.ExecuteStream(ctx, a, req, opts)
	if err != nil {
		return err
	}
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			err = chunk.Err
		}
	}
	return err
}

func TestGoogleUltraMonthlyQuotaScopeAndProbe(t *testing.T) {
	sse := "data: " + strings.Replace(ultraMonthlyErrorBody, "{", `{"event_type":"error",`, 1) + "\n\n"
	dailySSE := "data: " + strings.Replace(ultraDailyErrorBody, "{", `{"type":"error",`, 1) + "\n\n"
	nested := "data: " + `{"type":"interaction.completed","interaction":{"status":"failed","error":{"code":429,"message":"Monthly Google AI Ultra allowance exhausted."}}}` + "\n\n"
	const daily = 2*time.Hour + 15*time.Minute + 30*time.Second
	const monthly = 16 * 24 * time.Hour
	for _, tc := range []struct {
		name                  string
		status                int
		body, header          string
		stream, scoped, probe bool
		delay                 time.Duration
	}{
		{"http", 429, ultraMonthlyErrorBody, "", false, true, true, monthly},
		{"stream HTTP", 429, ultraMonthlyErrorBody, "", true, true, true, monthly},
		{"json", 200, ultraMonthlyErrorBody, "", false, true, true, monthly},
		{"json in stream", 200, ultraMonthlyErrorBody, "", true, true, true, monthly},
		{"non-stream SSE", 200, sse, "", false, true, true, monthly},
		{"SSE", 200, sse, "", true, true, true, monthly},
		{"nested terminal", 200, nested, "", true, true, true, monthly},
		{"explicit", 429, ultraMonthlyErrorBody, "172800", false, true, false, 48 * time.Hour},
		{"SSE header", 200, sse, "42", true, true, false, 42 * time.Second},
		{"excessive header", 429, ultraMonthlyErrorBody, "315360000", false, true, true, monthly},
		{"excessive SSE header", 200, sse, "315360000", true, true, true, monthly},
		{"RPC retry", 200, `{"error":{"status":"RESOURCE_EXHAUSTED","message":"Monthly allowance exhausted","details":[{"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"3.5s"}]}}`, "", false, true, false, 3500 * time.Millisecond},
		{"daily", 429, ultraDailyErrorBody, "", false, false, false, daily},
		{"daily SSE", 200, dailySSE, "", true, false, false, daily},
		{"forbidden", 403, ultraMonthlyErrorBody, "", false, false, false, 0},
		{"capacity", 429, `{"error":{"message":"Resource has been exhausted","code":"RESOURCE_EXHAUSTED"}}`, "", true, false, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, a := ultraQuotaFixture()
			e := NewGoogleUltraExecutor(cfg)
			var probes atomic.Int32
			resetAt := time.Now().Add(monthly)
			ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", autoCookieExecutorTransport(func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodPost && r.URL.Path == "/gemini/v1beta/interactions:createPerUserQuota" {
					resp := ultraQuotaResponse(r, tc.status, tc.body)
					if tc.header != "" {
						resp.Header.Set("Retry-After", tc.header)
					}
					return resp, nil
				}
				probes.Add(1)
				if r.Method != http.MethodGet || r.URL.String() != "https://fixture.invalid/gemini/v1alpha:getUsagePerUserQuota" ||
					r.Header.Get("Authorization") != "Bearer fixture" || r.Header.Get("Accept") != "application/json" ||
					r.Header.Get("User-Agent") != "test/1" || r.Header.Get("X-Goog-Api-Client") != "test/1" || r.Header.Get("X-Static") != "ok" {
					t.Error("invalid usage probe")
				}
				for _, k := range []string{"DPoP", "X-Goog-Api-Key", "X-Goog-User-Project", "X-Secret", "X-Client", "Api-Revision"} {
					if r.Header.Get(k) != "" {
						t.Errorf("usage probe leaked %s", k)
					}
				}
				if _, ok := r.Context().Deadline(); ok {
					t.Error("unexpected usage deadline")
				}
				return ultraQuotaResponse(r, 200, fmt.Sprintf(`{"resetTime":%q}`, resetAt.Format(time.RFC3339Nano))), nil
			}))
			err := runUltraQuotaRequest(ctx, e, a, tc.stream)
			var issue interface {
				StatusCode() int
				IsCredentialScoped() bool
				IsTransientRateLimit() bool
				RetryAfter() *time.Duration
			}
			expectedStatus := tc.status
			if expectedStatus == http.StatusOK {
				expectedStatus = http.StatusTooManyRequests
			}
			if !errors.As(err, &issue) || issue.StatusCode() != expectedStatus || issue.IsCredentialScoped() != tc.scoped || issue.IsTransientRateLimit() {
				t.Fatalf("unexpected scope/status: %T %v", err, err)
			}
			if d := issue.RetryAfter(); (d == nil) != (tc.delay == 0) || d != nil && (*d-tc.delay).Abs() > time.Second {
				t.Fatalf("retry %v, want %v", d, tc.delay)
			}
			if (probes.Load() == 1) != tc.probe || probes.Load() > 1 {
				t.Fatalf("usage calls = %d, probe = %t", probes.Load(), tc.probe)
			}
		})
	}
}

func TestGoogleUltraMonthlyUsageFallback(t *testing.T) {
	reset := time.Now().Add(7 * 24 * time.Hour).Format(time.RFC3339Nano)
	for _, tc := range []struct {
		name          string
		status        int
		body          string
		signal, delay bool
		calls         int32
	}{
		{"positive supersedes old signals", 200, fmt.Sprintf(`{"remainingPercentage":0.1,"resetTime":%q}`, reset), true, false, 1},
		{"old format", 200, fmt.Sprintf(`{"remaining_percentage":0,"reset_time":%q}`, reset), false, true, 1},
		{"distant", 200, `{"resetTime":"2099-01-01T00:00:00Z"}`, false, false, 1},
		{"empty", 200, "{}", false, false, 1},
		{"unavailable", 503, "", true, true, 2},
		{"forbidden", 403, "", false, false, 1},
		{"missing", 404, "", false, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, a := ultraQuotaFixture()
			if tc.signal {
				a.Metadata["quota_signals"] = map[string]any{"monthly_quota_reset_at": reset, "monthly_quota_remaining_percent": "0%"}
			}
			e := NewGoogleUltraExecutor(cfg)
			var probes atomic.Int32
			ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", autoCookieExecutorTransport(func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodPost {
					return ultraQuotaResponse(r, 429, ultraMonthlyErrorBody), nil
				}
				probes.Add(1)
				return ultraQuotaResponse(r, tc.status, tc.body), nil
			}))
			for range 2 {
				err := runUltraQuotaRequest(ctx, e, a, false)
				monthly, ok := errors.AsType[googleUltraMonthlyError](err)
				if !ok || (monthly.retryAfter != nil) != tc.delay || tc.delay && (*monthly.retryAfter-7*24*time.Hour).Abs() > time.Second {
					t.Fatalf("unexpected monthly error: %T %v", err, err)
				}
			}
			if probes.Load() != tc.calls {
				t.Fatalf("got %d usage probes, want %d", probes.Load(), tc.calls)
			}
		})
	}
}

func TestGoogleUltraManagerQuotaScope(t *testing.T) {
	for _, tc := range []struct {
		name, body      string
		monthly, stream bool
	}{
		{"monthly", ultraMonthlyErrorBody, true, false},
		{"monthly SSE", "data: " + strings.Replace(ultraMonthlyErrorBody, "{", `{"event_type":"error",`, 1) + "\n\n", true, true},
		{"daily", ultraDailyErrorBody, false, false},
		{"generic", `{"error":{"code":"RESOURCE_EXHAUSTED","message":"Resource has been exhausted"}}`, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, a := ultraQuotaFixture()
			a.ID = t.Name()
			manager := auth.NewManager(nil, nil, nil)
			manager.SetConfig(cfg)
			manager.SetRetryConfig(0, 0, 0)
			manager.RegisterExecutor(NewGoogleUltraExecutor(cfg))
			reg := registry.GetGlobalRegistry()
			models := []*registry.ModelInfo{{ID: "gemini-4-neon"}, {ID: "gemini-4-hydrogen"}}
			register := func(item *auth.Auth) {
				t.Helper()
				reg.RegisterClient(item.ID, item.Provider, models)
				t.Cleanup(func() { reg.UnregisterClient(item.ID) })
				if _, err := manager.Register(t.Context(), item); err != nil {
					t.Fatal(err)
				}
			}
			register(a)
			var first, healthy, probes atomic.Int32
			resetAt := time.Now().Add(16 * 24 * time.Hour)
			ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", autoCookieExecutorTransport(func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodGet {
					probes.Add(1)
					return ultraQuotaResponse(r, 200, fmt.Sprintf(`{"remainingPercentage":0,"resetTime":%q}`, resetAt.Format(time.RFC3339Nano))), nil
				}
				if r.Header.Get("Authorization") == "Bearer fixture" {
					if first.Add(1) == 1 || tc.monthly {
						if tc.stream {
							return ultraQuotaResponse(r, 200, tc.body), nil
						}
						return ultraQuotaResponse(r, 429, tc.body), nil
					}
				} else {
					healthy.Add(1)
				}
				return ultraQuotaResponse(r, 200, `{"id":"ok","status":"completed","model":"gemini-4-hydrogen","steps":[]}`), nil
			}))
			request := func(model string) error {
				if tc.stream && model == "gemini-4-neon" {
					stream, err := manager.ExecuteStream(ctx, []string{constant.GoogleUltra}, ultraQuotaRequest(model), core.Options{SourceFormat: translator.FormatInteractions, Stream: true})
					if err != nil {
						return err
					}
					for chunk := range stream.Chunks {
						if chunk.Err != nil {
							err = chunk.Err
						}
					}
					return err
				}
				_, err := manager.Execute(ctx, []string{constant.GoogleUltra}, ultraQuotaRequest(model), core.Options{SourceFormat: translator.FormatInteractions})
				return err
			}
			if err := request("gemini-4-neon"); err == nil || first.Load() != 1 {
				t.Fatalf("expected failure from first credential, got %v (%d calls)", err, first.Load())
			}
			stored, ok := manager.GetByID(a.ID)
			if !ok || stored == nil {
				t.Fatal("missing credential")
			}
			if (stored.CooldownScope == "auth") != tc.monthly || (probes.Load() == 1) != tc.monthly {
				t.Fatalf("unexpected cooldown %q, probes %d", stored.CooldownScope, probes.Load())
			}
			if tc.monthly {
				if !stored.Quota.Exceeded || stored.LastError == nil || stored.LastError.Code != "credential_quota" || stored.Quota.NextRecoverAt.Sub(resetAt).Abs() > time.Second {
					t.Fatalf("unexpected quota %+v / last error %+v", stored.Quota, stored.LastError)
				}
				if err := request("gemini-4-hydrogen"); err == nil || first.Load() != 1 {
					t.Fatal("sibling was sent to exhausted credential")
				}
				other := a.Clone()
				other.ID += "-healthy"
				other.Metadata["access_token"] = "healthy"
				register(other)
			}
			if err := request("gemini-4-hydrogen"); err != nil {
				t.Fatal(err)
			}
			if tc.monthly && (first.Load() != 1 || healthy.Load() != 1) || !tc.monthly && first.Load() != 2 {
				t.Fatalf("wrong credential selected, first=%d healthy=%d", first.Load(), healthy.Load())
			}
		})
	}
}

func TestGoogleUltraProbeIsolation(t *testing.T) {
	cfg, a := ultraQuotaFixture()
	e := NewGoogleUltraExecutor(cfg)
	var calls atomic.Int32
	ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", autoCookieExecutorTransport(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPost {
			return ultraQuotaResponse(r, 429, ultraMonthlyErrorBody), nil
		}
		calls.Add(1)
		if r.URL.Host != "fixture.invalid" {
			t.Error("usage request followed a redirect")
		}
		switch r.Header.Get("Authorization") {
		case "Bearer fixture":
			return ultraQuotaResponse(r, 200, fmt.Sprintf(`{"resetTime":%q}`, time.Now().Add(time.Hour).Format(time.RFC3339Nano))), nil
		case "Bearer replacement":
			return ultraQuotaResponse(r, 200, `{"remainingPercentage":90}`), nil
		default:
			resp := ultraQuotaResponse(r, http.StatusFound, "")
			resp.Header.Set("Location", "https://other.invalid/usage")
			return resp, nil
		}
	}))
	for _, tc := range []struct {
		token, refresh string
		delayed        bool
	}{
		{"fixture", "r1", true},
		{"renewed", "r1", true},
		{"replacement", "r2", false},
		{"redirect", "r3", false},
	} {
		a.Metadata["access_token"], a.Metadata["refresh_token"] = tc.token, tc.refresh
		err := runUltraQuotaRequest(ctx, e, a, false)
		monthly, ok := errors.AsType[googleUltraMonthlyError](err)
		if !ok || (monthly.retryAfter != nil) != tc.delayed {
			t.Fatal("wrong usage snapshot after credential rotation")
		}
	}
	if calls.Load() != 3 {
		t.Fatalf("expected three isolated usage requests, got %d", calls.Load())
	}
}
