package executor

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/websocket"
	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

type codexSoftwareVersionCase struct {
	model, version string
	enforce        bool
	wantVersion    string
}

func (tc codexSoftwareVersionCase) checkHeaders(t *testing.T, got http.Header) {
	t.Helper()
	if got.Get("User-Agent") != "local-codex/"+tc.wantVersion+" (Linux; arm64) tmux/3.5" {
		t.Fatalf("expected configured user agent with version %s", tc.wantVersion)
	}
	if tc.enforce {
		if got.Get("Version") != tc.wantVersion || got.Get("Originator") != "local-codex" {
			t.Fatalf("expected local-codex with Version %s", tc.wantVersion)
		}
	} else if got.Get("Version") != "" {
		t.Fatal("disabled enforcement injected a Version header")
	}
}

var codexSoftwareVersionCases = []codexSoftwareVersionCase{
	{"gpt-6-astra", "0.148.0", false, "0.148.0"},
	{"gpt-6-astra", "0.148.0", true, codexauth.DefaultClientVersion},
	{"gpt-6-astra", "0.153.0", true, "0.153.0"},
	{"gpt-6-astra", "0.153.4", true, "0.153.4"},
	{"gpt-6.3-astra", "0.153.4", false, "0.153.4"},
	{"gpt-6.3-astra", "0.153.4", true, codexauth.DefaultClientVersion},
	{"gpt-6.3-astra", "0.176.0", true, codexauth.DefaultClientVersion},
	{"gpt-6.3-astra", "0.177.0", true, "0.177.0"},
	{"gpt-6-luna", "0.153.4", false, "0.153.4"},
	{"gpt-6-luna", "0.153.4", true, codexauth.DefaultClientVersion},
	{"gpt-6-luna", "0.154.0", true, codexauth.DefaultClientVersion},
	{"gpt-6-luna", "0.155.0", true, "0.155.0"},
}

func TestCodexAstraSoftwareMinimumOnHTTPAndWebsocket(t *testing.T) {
	for _, mode := range []string{"http", "http-stream", "compact", "websocket", "websocket-stream"} {
		useWebsocket := mode == "websocket" || mode == "websocket-stream"
		for _, tc := range codexSoftwareVersionCases {
			t.Run(fmt.Sprintf("mode=%s/%s/%s/enforce=%t", mode, tc.model, tc.version, tc.enforce), func(t *testing.T) {
				headers := make(chan http.Header, 1)
				completed := []byte(`{"type":"response.completed","response":{"id":"resp_astra","output":[]}}`)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					headers <- r.Header.Clone()
					if useWebsocket {
						upgrader := websocket.Upgrader{}
						conn, err := upgrader.Upgrade(w, r, nil)
						if err != nil {
							t.Error(err)
							return
						}
						defer func() { _ = conn.Close() }()
						if _, _, errRead := conn.ReadMessage(); errRead != nil {
							t.Error(errRead)
							return
						}
						if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
							t.Error(errWrite)
						}
					} else if mode == "compact" {
						w.Header().Set("Content-Type", "application/json")
						_, _ = w.Write([]byte(`{"id":"resp_astra","output":[]}`))
					} else {
						w.Header().Set("Content-Type", "text/event-stream")
						_, _ = w.Write(append(append([]byte("data: "), completed...), []byte("\n\n")...))
					}
				}))
				defer server.Close()
				savedAgent := "local-codex/" + tc.version + " (Linux; arm64) tmux/3.5"
				cfg := &config.Config{SDKConfig: sdkconfig.SDKConfig{ProxyURL: "direct"}, Codex: config.CodexConfig{EnforceSoftwareIdentity: &tc.enforce}, CodexHeaderDefaults: config.CodexHeaderDefaults{UserAgent: savedAgent}}
				auth := &cliproxyauth.Auth{ID: "astra-auth", Provider: "codex", Attributes: map[string]string{"base_url": server.URL}, Metadata: map[string]any{"access_token": "test-oauth", "codex_fingerprint_mode": "off"}}
				var executor cliproxyauth.ProviderExecutor = NewCodexExecutor(cfg)
				if useWebsocket {
					executor = NewCodexWebsocketsExecutor(cfg)
				}
				req := cliproxyexecutor.Request{Model: tc.model + "(high)", Payload: fmt.Appendf(nil, `{"model":%q,"input":"hello"}`, tc.model)}
				opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FromString("codex")}
				var err error
				if mode == "http-stream" || mode == "websocket-stream" {
					var result *cliproxyexecutor.StreamResult
					result, err = executor.ExecuteStream(t.Context(), auth, req, opts)
					if err == nil {
						for chunk := range result.Chunks {
							if chunk.Err != nil {
								err = chunk.Err
							}
						}
					}
				} else {
					if mode == "compact" {
						opts.Alt = "responses/compact"
					}
					_, err = executor.Execute(t.Context(), auth, req, opts)
				}
				if err != nil {
					t.Fatal(err)
				}
				tc.checkHeaders(t, <-headers)
				if cfg.CodexHeaderDefaults.UserAgent != savedAgent {
					t.Fatal("software normalization rewrote user configuration")
				}
			})
		}
	}
}
