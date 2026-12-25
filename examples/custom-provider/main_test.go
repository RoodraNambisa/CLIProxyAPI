package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	clipexec "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func demoAuth(endpoint string) *coreauth.Auth {
	return &coreauth.Auth{Provider: providerKey, Attributes: map[string]string{"endpoint": endpoint, "api_key": "demonstration"}}
}

func TestPrepareRequestRejectsUnconfiguredTargets(t *testing.T) {
	for _, endpoint := range []string{"", "http://api.example.com", "https://other.example.com", "https://api.example.com:123", "https://api.example.com/other", "https://user@api.example.com/data", "https://api.example.com/data#fragment"} {
		req := httptest.NewRequest(http.MethodGet, "https://api.example.com/data", nil)
		if err := (MyExecutor{}).PrepareRequest(req, demoAuth(endpoint)); err == nil || req.Header.Get("Authorization") != "" {
			t.Errorf("credentials accepted for configuration %q", endpoint)
		}
	}
}

func TestRawRequestKeepsCallerHeadersPrivate(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer demonstration" {
			t.Error("credential missing")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	req, _ := http.NewRequest(http.MethodGet, server.URL, nil)
	auth := demoAuth(server.URL)
	resp, err := (MyExecutor{}).HttpRequest(t.Context(), auth, req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if req.Header.Get("Authorization") != "" {
		t.Fatal("modified caller's request")
	}
	if resp.StatusCode != http.StatusNoContent {
		t.Fatal(resp.StatusCode)
	}
}

func TestExecuteReportsProviderErrors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, "/unexpected", http.StatusTemporaryRedirect)
		case "/upstream":
			http.Error(w, "private provider error", http.StatusTooManyRequests)
		case "/partial":
			w.Header().Set("Content-Length", "100")
			_, _ = io.WriteString(w, "partial")
		default:
			t.Error("unexpected redirect")
		}
	}))
	defer server.Close()
	for _, path := range []string{"/redirect", "/upstream", "/partial"} {
		resp, err := (MyExecutor{}).Execute(t.Context(), demoAuth(server.URL+path), clipexec.Request{}, clipexec.Options{})
		if err == nil || len(resp.Payload) != 0 {
			t.Errorf("invalid response returned as success for %s", path)
			continue
		}
		if strings.Contains(err.Error(), "private provider error") {
			t.Fatal("provider content in error")
		}
		var failure *coreauth.Error
		if path == "/upstream" && (!errors.As(err, &failure) || failure.StatusCode() != 429) {
			t.Fatal("missing status code")
		}
	}
}

func TestExecuteWithFileCredentialAndCancellation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer demonstration" {
			t.Error("unexpected request")
		}
		_, _ = io.WriteString(w, "ok")
	}))
	defer server.Close()
	dir := t.TempDir()
	data, err := json.Marshal(map[string]string{"type": providerKey, "endpoint": server.URL, "api_key": "demonstration"})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, "sample.json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	store := sdkAuth.NewFileTokenStore()
	store.SetBaseDir(dir)
	records, err := store.List(t.Context())
	if err != nil || len(records) != 1 || records[0].Provider != providerKey {
		t.Fatalf("cannot load example credential: %v", err)
	}
	auth := records[0]
	run := func(ctx context.Context) (clipexec.Response, error) {
		return (MyExecutor{}).Execute(ctx, auth, clipexec.Request{}, clipexec.Options{})
	}
	resp, err := run(t.Context())
	if err != nil || string(resp.Payload) != "ok" {
		t.Fatalf("request failed: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = run(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("cancellation lost: %v", err)
	}
	auth.ProxyURL = "invalid"
	if _, err = run(t.Context()); err == nil {
		t.Error("incorrect proxy ignored")
	}
}
