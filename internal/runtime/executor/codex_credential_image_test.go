package executor

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

const forcedHostedImage = `{"input":[],"tools":[{"type":"image_generation"}],"tool_choice":{"type":"image_generation"}}`

func TestCodexCredentialImagePolicy(t *testing.T) {
	body := []byte(forcedHostedImage)
	a := &auth.Auth{Provider: "codex", Attributes: map[string]string{"priority": "5"}}
	cfg := &config.Config{}
	e := NewCodexExecutor(cfg)
	standalone := core.Options{Metadata: map[string]any{core.ImageGenerationMaxResultsMetadataKey: 1}}
	for _, mode := range []any{nil, true, false, "chat", "passthrough"} {
		a.Metadata = map[string]any{"disable-image-generation": mode}
		for _, hard := range []bool{false, true} {
			cfg.AuthModelExclusions = nil
			if hard {
				cfg.AuthModelExclusions = []config.AuthModelExclusionRule{{Providers: []string{"codex"}, DisableImageGeneration: true, DisableImageGenerationPriorities: []int{5}}}
			}
			for _, action := range []string{"remove", "error"} {
				cfg.DisabledImageGenerationToolAction = action
				chatBlocked := hard || mode == true || mode == "chat"
				got, err := e.applyDisabledImageGenerationToolPolicy(a, body, "")
				if (err != nil) != (chatBlocked && action == "error") || err == nil && auth.PayloadHasImageGenerationTool(got) == chatBlocked {
					t.Fatalf("chat %v hard=%t action=%s: %v", mode, hard, action, err)
				}
				got, err = e.applyDisabledImageGenerationToolPolicy(a, body, "responses/compact")
				if err != nil || auth.PayloadHasImageGenerationTool(got) == chatBlocked {
					t.Fatal("compact handling", mode, err)
				}
				got, err = e.applyCodexImageToolPolicy(a, body, standalone)
				if (err != nil) != (hard || mode == true) || err == nil && string(got) != string(body) {
					t.Fatalf("standalone %v hard=%t action=%s", mode, hard, action)
				}
			}
		}
	}
}

func TestCodexCredentialImageLiteWire(t *testing.T) {
	for _, ws := range []bool{false, true} {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body []byte
			terminal := `{"type":"response.completed","response":{"id":"resp_test","output":[]}}`
			if ws {
				upgrader := websocket.Upgrader{}
				c, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer c.Close()
				_, body, err = c.ReadMessage()
				if err != nil {
					t.Error(err)
					return
				}
				calls.Add(1)
				if !auth.PayloadHasImageGenerationTool(body) {
					t.Error("lost hosted declaration")
				}
				_ = c.WriteMessage(websocket.TextMessage, []byte(terminal))
			} else {
				body, _ = io.ReadAll(r.Body)
				calls.Add(1)
				if !auth.PayloadHasImageGenerationTool(body) {
					t.Error("lost hosted declaration")
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: "+terminal+"\n\n")
			}
		}))
		t.Cleanup(srv.Close)
		cfg := &config.Config{SDKConfig: config.SDKConfig{ProxyURL: "direct"}}
		var e auth.ProviderExecutor = NewCodexExecutor(cfg)
		if ws {
			e = NewCodexWebsocketsExecutor(cfg)
		}
		for _, stream := range []bool{false, true} {
			for _, tc := range []struct {
				name, model string
				reject      bool
			}{
				{"template", "gpt-6-astra", true}, {"header", "gpt-5.5", true}, {"credential", "gpt-5.5", true},
				{"optional", "gpt-6-astra", false}, {"passthrough", "gpt-6-astra", false}, {"api", "gpt-6-astra", false},
				{"standalone", "gpt-6-astra", false}, {"unknown", "gpt-6-unlisted", false},
			} {
				a := &auth.Auth{ID: "fixture", Provider: "codex", Attributes: map[string]string{"base_url": srv.URL}, Metadata: map[string]any{"access_token": "synthetic"}}
				req := core.Request{Model: tc.model, Payload: []byte(forcedHostedImage)}
				opts := core.Options{SourceFormat: translator.FormatCodex, Headers: http.Header{}}
				switch tc.name {
				case "header":
					opts.Headers.Set(helps.CodexResponsesLiteHeader, "true")
				case "credential":
					a.Attributes["header:"+helps.CodexResponsesLiteHeader] = "true"
				case "optional":
					req.Payload = []byte(`{"input":[],"tools":[{"type":"image_generation"}]}`)
				case "passthrough":
					a.Metadata["disable-image-generation"] = "passthrough"
				case "api":
					a.Attributes["api_key"] = "synthetic"
				case "standalone":
					a.Metadata["disable-image-generation"] = "chat"
					opts.Metadata = map[string]any{core.ImageGenerationMaxResultsMetadataKey: 1}
				}
				before := calls.Load()
				var err error
				if stream {
					var result *core.StreamResult
					result, err = e.ExecuteStream(context.Background(), a, req, opts)
					if err == nil {
						for c := range result.Chunks {
							if c.Err != nil {
								err = c.Err
							}
						}
					}
				} else {
					_, err = e.Execute(context.Background(), a, req, opts)
				}
				if tc.reject {
					var local statusErr
					if !errors.As(err, &local) || local.StatusCode() != 400 || !local.SkipAuthResult() || local.retryOtherAuth || calls.Load() != before || !strings.Contains(local.Error(), "/v1/images/edits") || gjson.Get(local.Error(), "error.code").String() != "unsupported_hosted_image_generation" {
						t.Fatalf("ws=%t stream=%t %s: expected local error, got %v", ws, stream, tc.name, err)
					}
				} else if err != nil || calls.Load() != before+1 {
					t.Fatalf("ws=%t stream=%t %s: expected forwarded request, got %v", ws, stream, tc.name, err)
				}
			}
		}
	}
}

func TestCodexCredentialImageNativeEndpoints(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/images/generations" && r.URL.Path != "/images/edits" {
			t.Error(r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"data":[{"b64_json":"aW1n"}]}`)
	}))
	defer server.Close()
	e := NewCodexExecutor(&config.Config{SDKConfig: config.SDKConfig{ProxyURL: "direct"}})
	for _, alt := range []string{codexOpenAIImageGenerations, codexOpenAIImageEdits} {
		for _, mode := range []string{"chat", "true", "false", "passthrough"} {
			before := calls.Load()
			a := &auth.Auth{Provider: "codex", Attributes: map[string]string{"base_url": server.URL, "api_key": "synthetic", auth.CodexImageGenerationAttributeKey: mode}}
			_, err := e.Execute(t.Context(), a, core.Request{Model: "gpt-image-2", Payload: []byte(`{"prompt":"draw","images":[{"file_id":"fixture"}]}`)}, core.Options{SourceFormat: translator.FromString(codexOpenAIImageSourceFormat), Alt: alt})
			if (err != nil) != (mode == "true") || (before == calls.Load()) != (mode == "true") {
				t.Fatalf("mode %s endpoint %s: %v", mode, alt, err)
			}
		}
	}
}
