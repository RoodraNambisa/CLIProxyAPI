package codex

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestNewCodexAuthDoesNotSetRequestTimeout(t *testing.T) {
	if got := NewCodexAuth(nil).httpClient.Timeout; got != 0 {
		t.Fatalf("HTTP client timeout = %s, want zero", got)
	}
}

func TestCodexAuthAppliesConfiguredSoftwareIdentityWithoutVersion(t *testing.T) {
	auth := NewCodexAuth(&config.Config{
		CodexHeaderDefaults: config.CodexHeaderDefaults{UserAgent: "codex-tui/0.150.0 (Linux; arm64)"},
	})
	req, err := http.NewRequest(http.MethodPost, TokenURL, nil)
	if err != nil {
		t.Fatalf("NewRequest() error = %v", err)
	}
	auth.applySoftwareIdentityHeaders(req)
	if got := req.Header.Get("User-Agent"); got != "codex-tui/0.150.0 (Linux; arm64)" {
		t.Fatalf("User-Agent = %q, want configured identity", got)
	}
	if got := req.Header.Get("Originator"); got != "codex-tui" {
		t.Fatalf("Originator = %q, want codex-tui", got)
	}
	if got := req.Header.Get("Version"); got != "" {
		t.Fatalf("Version = %q, want empty on OAuth requests", got)
	}
}

func TestCodexAuthSkipsSoftwareIdentityWhenDisabled(t *testing.T) {
	disabled := false
	auth := NewCodexAuth(&config.Config{Codex: config.CodexConfig{EnforceSoftwareIdentity: &disabled}})
	auth.SetSoftwareIdentityUserAgent("credential-client/0.153.0 (Linux; arm64)")
	req, err := http.NewRequest(http.MethodPost, TokenURL, nil)
	if err != nil {
		t.Fatalf("NewRequest() error = %v", err)
	}
	auth.applySoftwareIdentityHeaders(req)
	if got := req.Header.Get("User-Agent"); got != "" {
		t.Fatalf("User-Agent = %q, want empty", got)
	}
	if got := req.Header.Get("Originator"); got != "" {
		t.Fatalf("Originator = %q, want empty", got)
	}
}

func TestCodexAuthOverridesSoftwareIdentityForCredentialRefresh(t *testing.T) {
	auth := NewCodexAuth(&config.Config{})
	auth.SetSoftwareIdentityUserAgent("credential-client/0.153.0 (Linux; arm64)")
	req, err := http.NewRequest(http.MethodPost, TokenURL, nil)
	if err != nil {
		t.Fatalf("NewRequest() error = %v", err)
	}
	auth.applySoftwareIdentityHeaders(req)
	if got := req.Header.Get("User-Agent"); got != "credential-client/0.153.0 (Linux; arm64)" {
		t.Fatalf("User-Agent = %q, want credential identity", got)
	}
	if got := req.Header.Get("Originator"); got != "credential-client" {
		t.Fatalf("Originator = %q, want credential-client", got)
	}
	if got := req.Header.Get("Version"); got != "" {
		t.Fatalf("Version = %q, want empty on OAuth requests", got)
	}
}

func TestRefreshTokensUsesIndependentTimeout(t *testing.T) {
	callerCtx, cancelCaller := context.WithCancel(context.Background())
	cancelCaller()

	var requestDeadline time.Time
	auth := &CodexAuth{
		refreshJournal: &memoryRefreshJournal{},
		httpClient: &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				var ok bool
				requestDeadline, ok = req.Context().Deadline()
				if !ok {
					t.Fatal("refresh request has no deadline")
				}
				if errContext := req.Context().Err(); errContext != nil {
					t.Fatalf("refresh request context is already done: %v", errContext)
				}
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Body:       io.NopCloser(strings.NewReader(`{"error":"probe"}`)),
					Header:     make(http.Header),
					Request:    req,
				}, nil
			}),
		},
	}

	startedAt := time.Now()
	_, err := auth.RefreshTokens(callerCtx, "independent-timeout-token")
	if err == nil {
		t.Fatal("expected refresh error")
	}
	remaining := requestDeadline.Sub(startedAt)
	if remaining < codexRefreshTimeout-time.Second || remaining > codexRefreshTimeout+time.Second {
		t.Fatalf("refresh deadline remaining = %s, want approximately %s", remaining, codexRefreshTimeout)
	}
}

func TestRefreshTokensWithRetry_NonRetryableOnlyAttemptsOnce(t *testing.T) {
	var calls int32
	auth := &CodexAuth{
		refreshJournal: &memoryRefreshJournal{},
		httpClient: &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				atomic.AddInt32(&calls, 1)
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Body:       io.NopCloser(strings.NewReader(`{"error":"invalid_grant","code":"refresh_token_reused"}`)),
					Header:     make(http.Header),
					Request:    req,
				}, nil
			}),
		},
	}

	_, err := auth.RefreshTokensWithRetry(context.Background(), "dummy_refresh_token", 3)
	if err == nil {
		t.Fatalf("expected error for non-retryable refresh failure")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "refresh_token_reused") {
		t.Fatalf("expected refresh_token_reused in error, got: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("expected 1 refresh attempt, got %d", got)
	}
}

func TestNewCodexAuthWithProxyURL_OverrideDirectDisablesProxy(t *testing.T) {
	cfg := &config.Config{SDKConfig: config.SDKConfig{ProxyURL: "http://proxy.example.com:8080"}}
	auth := NewCodexAuthWithProxyURL(cfg, "direct")

	transport, ok := auth.httpClient.Transport.(*http.Transport)
	if !ok || transport == nil {
		t.Fatalf("expected http.Transport, got %T", auth.httpClient.Transport)
	}
	if transport.Proxy != nil {
		t.Fatal("expected direct transport to disable proxy function")
	}
}

func TestNewCodexAuthWithProxyURL_OverrideProxyTakesPrecedence(t *testing.T) {
	cfg := &config.Config{SDKConfig: config.SDKConfig{ProxyURL: "http://global.example.com:8080"}}
	auth := NewCodexAuthWithProxyURL(cfg, "http://override.example.com:8081")

	transport, ok := auth.httpClient.Transport.(*http.Transport)
	if !ok || transport == nil {
		t.Fatalf("expected http.Transport, got %T", auth.httpClient.Transport)
	}
	req, errReq := http.NewRequest(http.MethodGet, "https://example.com", nil)
	if errReq != nil {
		t.Fatalf("new request: %v", errReq)
	}
	proxyURL, errProxy := transport.Proxy(req)
	if errProxy != nil {
		t.Fatalf("proxy func: %v", errProxy)
	}
	if proxyURL == nil || proxyURL.String() != "http://override.example.com:8081" {
		t.Fatalf("proxy URL = %v, want http://override.example.com:8081", proxyURL)
	}
}
