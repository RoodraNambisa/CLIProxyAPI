package executor

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestOpenAICompatOrphanToolImages(t *testing.T) {
	cfg := &config.Config{OpenAICompatibility: []config.OpenAICompatibility{{
		Name: "fixture", Models: []config.OpenAICompatibilityModel{
			{Name: "text", InputModalities: []string{"text"}},
			{Name: "vision", InputModalities: []string{"text", "image"}},
		},
	}}}
	exec := NewOpenAICompatExecutor("fixture", cfg)
	auth := &coreauth.Auth{Provider: "fixture", Attributes: map[string]string{"api_key": "fixture", "base_url": "https://fixture.invalid/v1"}}
	for _, outputType := range []string{"function_call_output", "custom_tool_call_output"} {
		for _, encoded := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/encoded=%t", outputType, encoded), func(t *testing.T) {
				output := `[{"type":"input_text","text":"orphan text"},{"type":"input_image","image_url":"data:image/png;base64,AQ=="}]`
				if encoded {
					output = strconv.Quote(output)
				}
				raw := []byte(fmt.Sprintf(`{"input":[{"type":%q,"call_id":"missing","output":%s},{"role":"user","content":[{"type":"input_image","image_url":"https://fixture.invalid/user"}]}]}`, outputType, output))
				before := bytes.Clone(raw)
				for _, model := range []string{"text", "vision"} {
					ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", streamTerminalRoundTripFunc(func(r *http.Request) (*http.Response, error) {
						body, err := io.ReadAll(r.Body)
						_ = r.Body.Close()
						if err != nil {
							return nil, err
						}
						messages := gjson.GetBytes(body, "messages").Array()
						if len(messages) != 2 || messages[0].Get("role").Str != "user" || !strings.Contains(messages[0].Raw, "orphan text") ||
							messages[1].Get("content.0.image_url.url").Str != "https://fixture.invalid/user" {
							t.Errorf("lost text or user attachment: %s", body)
						}
						if model == "text" && (bytes.Contains(body, []byte("data:image/")) || !bytes.Contains(body, []byte("[image omitted: unsupported by upstream]"))) {
							t.Errorf("text-only upstream received orphan image or lost omission marker: %s", body)
						}
						if model == "vision" && !bytes.Contains(body, []byte("data:image/png;base64,AQ==")) {
							t.Error("vision retry lost the original tool image")
						}
						return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"id":"fixture","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))}, nil
					}))
					if _, err := exec.Execute(ctx, auth, core.Request{Model: model, Payload: raw}, core.Options{SourceFormat: sdktranslator.FormatOpenAIResponse}); err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(before, raw) {
						t.Fatal("modified caller input")
					}
				}
			})
		}
	}
}

func TestOpenAICompatResponsesToolImagesReachUpstream(t *testing.T) {
	for _, kind := range []string{"function_call", "custom_tool_call"} {
		for _, stream := range []bool{false, true} {
			for _, encoded := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/stream=%t/encoded=%t", kind, stream, encoded), func(t *testing.T) {
					calls := 0
					ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", streamTerminalRoundTripFunc(func(r *http.Request) (*http.Response, error) {
						calls++
						body, err := io.ReadAll(r.Body)
						if err != nil {
							return nil, err
						}
						if r.URL.Host != "tool-image-fixture.invalid" || r.URL.Path != "/v1/chat/completions" {
							t.Error("unexpected upstream route")
						}
						messages := gjson.GetBytes(body, "messages").Array()
						if len(messages) != 3 || messages[0].Get("role").Str != "assistant" || messages[0].Get("tool_calls.0.id").Str != "call_fixture" {
							t.Error("expected assistant tool call, tool result and user image relay")
						} else {
							tool, relay := messages[1], messages[2]
							if tool.Get("role").Str != "tool" || tool.Get("tool_call_id").Str != "call_fixture" ||
								tool.Get("content").Str != "fixture" || strings.Contains(tool.Raw, "image_url") {
								t.Error("tool result lost its pairing or contained more than the tool text")
							}
							parts := relay.Get("content").Array()
							if relay.Get("role").Str != "user" || len(parts) != 2 || parts[0].Get("type").Str != "text" ||
								parts[0].Get("text").Str != "Images returned by the preceding tool call(s):" ||
								parts[1].Get("type").Str != "image_url" || parts[1].Get("image_url.url").Str != "https://fixture.invalid/image.png" ||
								parts[1].Get("image_url.detail").Str != "low" {
								t.Error("user relay lost the tool image, notice or detail")
							}
						}
						response, contentType := `{"id":"fixture","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`, "application/json"
						if stream {
							contentType = "text/event-stream"
							response = "data: " + `{"id":"fixture","choices":[{"index":0,"delta":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}` + "\n\ndata: [DONE]\n\n"
						}
						return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {contentType}}, Body: io.NopCloser(strings.NewReader(response))}, nil
					}))
					exec := NewOpenAICompatExecutor("tool-image-fixture", &config.Config{})
					auth := &coreauth.Auth{Provider: "tool-image-fixture", Attributes: map[string]string{"api_key": "fixture", "base_url": "https://tool-image-fixture.invalid/v1"}}
					output := `[{"type":"input_text","text":"fixture"},{"type":"image_url","image_url":{"url":"https://fixture.invalid/image.png","detail":"low"}}]`
					if encoded {
						output = strconv.Quote(output)
					}
					req := core.Request{Model: "model", Payload: []byte(fmt.Sprintf(`{"input":[{"type":%q,"name":"tool","call_id":"call_fixture","arguments":"{}","input":"fixture"},{"type":%q,"call_id":"call_fixture","output":%s}]}`, kind, kind+"_output", output))}
					opts := core.Options{SourceFormat: sdktranslator.FormatOpenAIResponse}
					if stream {
						result, err := exec.ExecuteStream(ctx, auth, req, opts)
						if err != nil {
							t.Fatal(err)
						}
						for chunk := range result.Chunks {
							if chunk.Err != nil {
								t.Fatal(chunk.Err)
							}
						}
					} else if _, err := exec.Execute(ctx, auth, req, opts); err != nil {
						t.Fatal(err)
					}
					if calls != 1 {
						t.Fatalf("upstream calls=%d", calls)
					}
				})
			}
		}
	}
}
