package helps

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestCodexRequestCompressionScopeAndReplay(t *testing.T) {
	body := []byte(`{"input":"` + strings.Repeat("compress this prompt ", 512) + `"}`)
	for _, tc := range []struct {
		name, url, host, mode string
		apiKey                bool
		want                  bool
	}{
		{"enabled", "https://chatgpt.com/backend-api/codex/responses", "", "zstd", false, true},
		{"compact", "https://chatgpt.com/backend-api/codex/responses/compact", "", "zstd", false, true},
		{"off", "https://chatgpt.com/backend-api/codex/responses", "", "", false, false},
		{"api-key", "https://chatgpt.com/backend-api/codex/responses", "", "zstd", true, false},
		{"custom", "https://relay.example/responses", "", "zstd", false, false},
		{"insecure", "http://chatgpt.com/backend-api/codex/responses", "", "zstd", false, false},
		{"lookalike", "https://chatgpt.com.example/backend-api/codex/responses", "", "zstd", false, false},
		{"port", "https://chatgpt.com:8443/backend-api/codex/responses", "", "zstd", false, false},
		{"host-override", "https://chatgpt.com/backend-api/codex/responses", "relay.example", "zstd", false, false},
		{"wrong-path", "https://chatgpt.com/v1/images/generations", "", "zstd", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPost, tc.url, bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			if tc.host != "" {
				req.Host = tc.host
			}
			auth := &coreauth.Auth{Provider: "codex"}
			if tc.apiKey {
				auth.Attributes = map[string]string{"api_key": "fixture"}
			}
			cfg := &config.Config{Codex: config.CodexConfig{UpstreamRequestCompression: tc.mode}}
			if got := PrepareCodexRequestCompression(req, body, auth, cfg); got != tc.want {
				t.Fatalf("compressed=%t, want %t", got, tc.want)
			}
			wire, err := io.ReadAll(req.Body)
			if err != nil {
				t.Fatal(err)
			}
			if errClose := req.Body.Close(); errClose != nil {
				t.Fatal(errClose)
			}
			if tc.want {
				decoder, err := zstd.NewReader(nil)
				if err != nil {
					t.Fatal(err)
				}
				defer decoder.Close()
				decoded, err := decoder.DecodeAll(wire, nil)
				if err != nil || !bytes.Equal(decoded, body) {
					t.Fatal("compressed payload differs from projected request")
				}
				if req.Header.Get("Content-Encoding") != "zstd" || req.ContentLength != int64(len(wire)) {
					t.Fatal("wire headers disagree with body")
				}
				replay, err := req.GetBody()
				if err != nil {
					t.Fatal(err)
				}
				replayed, err := io.ReadAll(replay)
				_ = replay.Close()
				if err != nil || !bytes.Equal(wire, replayed) {
					t.Fatal("redirect/replay body changed")
				}
			} else if !bytes.Equal(wire, body) || req.Header.Get("Content-Encoding") != "" {
				t.Fatal("ineligible request changed")
			}
		})
	}
}

func TestCodexCompressedRedirectCannotEscapeOfficialTarget(t *testing.T) {
	client := &http.Client{}
	owned := CodexCompressedHTTPClient(client, true)
	for _, target := range []string{"https://relay.example/responses", "https://chatgpt.com/other"} {
		req := httptest.NewRequest(http.MethodPost, target, nil)
		if owned.CheckRedirect(req, nil) != http.ErrUseLastResponse {
			t.Fatal("unverified redirect accepted")
		}
	}
	if client.CheckRedirect != nil || CodexCompressedHTTPClient(client, false) != client {
		t.Fatal("shared HTTP client changed")
	}
}

func TestCodexCompressionReleasesNativeBodyAfterUpload(t *testing.T) {
	body := []byte(strings.Repeat("compressible payload ", 1024))
	request, err := http.NewRequest(http.MethodPost, "https://chatgpt.com/backend-api/codex/responses", coreexecutor.NewReleasableReadCloser(body, nil))
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Codex: config.CodexConfig{UpstreamRequestCompression: "zstd"}}
	if !PrepareCodexRequestCompression(request, body, &coreauth.Auth{Provider: "codex"}, cfg) {
		t.Fatal("request was not compressed")
	}
	if request.GetBody != nil {
		t.Fatal("compression introduced implicit replay retention")
	}
	if _, err := io.Copy(io.Discard, request.Body); err != nil {
		t.Fatal(err)
	}
	if request.Body.(*coreexecutor.ReleasableReadCloser).Len() != 0 {
		t.Fatal("uploaded compressed body is still retained")
	}
}

func TestCodexCompressionRejectOnlyOnce(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		message string
		want    int
	}{
		{"ordinary error", 400, `{"error":{"message":"invalid model","param":"content-encoding"}}`, 1},
		{"media type", 415, "unsupported media type", 1},
		{"empty", 415, "", 1},
		{"busy", 429, "Unsupported Content-Encoding", 1},
		{"output", 200, "unsupported content encoding", 1},
		{"server error", 500, "unsupported content encoding", 1},
		{"oversized", 400, "unsupported content encoding" + strings.Repeat(" ", 16384), 1},
		{"rejected", 400, `{"error":{"message":"Content-Encoding zstd is not supported"}}`, 2},
		{"identity", 415, "", 2},
		{"canceled", 415, "unsupported content encoding", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			body := strings.Repeat("data", 256)
			req, _ := http.NewRequestWithContext(ctx, "POST", config.DefaultCodexBaseURL+"/responses", strings.NewReader(body))
			req.Header.Set("Session-Id", "fixture")
			var calls int
			client := &http.Client{Transport: autoCookieRoundTrip(func(r *http.Request) (*http.Response, error) {
				calls++
				data, _ := io.ReadAll(r.Body)
				_ = r.Body.Close()
				if calls == 1 && r.Header.Get("Content-Encoding") != "zstd" {
					t.Error("missing compression")
				}
				if calls == 2 && (string(data) != body || r.Header.Get("Content-Encoding") != "" || r.Header.Get("Session-Id") != "fixture") {
					t.Error("bad replay")
				}
				h := make(http.Header)
				if tc.name == "identity" {
					h.Set("Accept-Encoding", "identity")
				}
				if tc.name == "canceled" {
					cancel()
				}
				return &http.Response{Body: io.NopCloser(strings.NewReader(tc.message)), Header: h, Request: r, StatusCode: tc.status}, nil
			})}
			resp, err := DoCodexHTTPRequest(client, req, []byte(body), &coreauth.Auth{Provider: "codex"}, &config.Config{Codex: config.CodexConfig{UpstreamRequestCompression: "zstd"}})
			if err != nil {
				t.Fatal(err)
			}
			message, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if calls != tc.want || string(message) != tc.message || err != nil || resp.StatusCode != tc.status {
				t.Fatalf("calls %d, status %d, body %d, err %v", calls, resp.StatusCode, len(message), err)
			}
		})
	}
}

func TestCodexCompressionCustomThreshold(t *testing.T) {
	raw := strings.Repeat("word", 128)
	for _, size := range []int{0, len(raw), len(raw) + 1} {
		cfg := &config.Config{Codex: config.CodexConfig{UpstreamRequestCompression: "zstd", UpstreamRequestCompressionMinBytes: &size}}
		for _, a := range []*coreauth.Auth{{Provider: "codex"}, {Provider: "codex", Metadata: map[string]any{"auth_mode": "agentIdentity"}}, {Provider: "codex", Attributes: map[string]string{"base_url": "https://example.invalid"}}} {
			req, _ := http.NewRequest("POST", config.DefaultCodexBaseURL+"/responses", strings.NewReader(raw))
			want := size <= len(raw) && a.Metadata == nil && a.Attributes == nil
			if PrepareCodexRequestCompression(req, []byte(raw), a, cfg) != want {
				t.Fatalf("unexpected threshold decision %d", size)
			}
			_ = req.Body.Close()
		}
	}
}

// A one-shot HTTP/1 peer can reject the encoding before sending its error
// body. A fallback must not wait for those bytes or leave the socket open.
func TestCodexCompressionFallbackClosesUnfinishedNativeResponse(t *testing.T) {
	local, peer := net.Pipe()
	defer func() { _ = local.Close(); _ = peer.Close() }()
	body := strings.Repeat("prompt ", 512)
	req, err := http.NewRequestWithContext(t.Context(), "POST", config.DefaultCodexBaseURL+"/responses", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	client := &http.Client{Transport: autoCookieRoundTrip(func(r *http.Request) (*http.Response, error) {
		calls++
		sent, errRead := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if errRead != nil {
			return nil, errRead
		}
		if calls == 1 {
			if r.Header.Get("Content-Encoding") != "zstd" {
				t.Error("first upload was not compressed")
			}
			headers := "HTTP/1.1 415 Unsupported Media Type\r\nAccept-Encoding: identity\r\nContent-Length: 1000\r\n\r\n"
			resp, errParse := http.ReadResponse(bufio.NewReader(io.MultiReader(strings.NewReader(headers), local)), r)
			if errParse != nil {
				return nil, errParse
			}
			resp.Body = newConnBoundReadCloser(r.Context(), resp.Body, local)
			return resp, nil
		}
		if string(sent) != body || r.Header.Get("Content-Encoding") != "" {
			t.Error("invalid uncompressed retry")
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody, Request: r}, nil
	})}
	cfg := &config.Config{Codex: config.CodexConfig{UpstreamRequestCompression: "zstd"}}
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		resp, errDo := DoCodexHTTPRequest(client, req, []byte(body), &coreauth.Auth{Provider: "codex"}, cfg)
		if errDo != nil {
			t.Error(errDo)
			return
		}
		_ = resp.Body.Close()
		if resp.StatusCode != 200 || calls != 2 {
			t.Errorf("status %d, attempts %d", resp.StatusCode, calls)
		}
		if _, errWrite := peer.Write([]byte("unused")); errWrite == nil {
			t.Error("rejected connection still open")
		}
	}()
	select {
	case <-finished:
	case <-time.After(time.Second):
		_ = peer.Close()
		<-finished
		t.Fatal("retry waited for the rejected response body")
	}
}
