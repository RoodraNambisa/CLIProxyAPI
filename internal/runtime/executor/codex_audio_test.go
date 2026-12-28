package executor

import (
	"bytes"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func codexAudioInput(damaged bool) []byte {
	packet := []byte{0xff, 0xf1, 0x4c, 0x80, 1, 0x5f, 0xfc, 1, 2, 3}
	if damaged {
		packet = packet[:9]
	}
	return []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":[{"type":"input_audio","audio_url":"data:audio/mp4;base64,` + base64.StdEncoding.EncodeToString(packet) + `"}]}]}`)
}

func assertCodexAudioPayload(t *testing.T, body []byte) {
	t.Helper()
	url := gjson.GetBytes(body, "input.0.content.0.audio_url").Str
	data, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(url, "data:audio/mp4;base64,"))
	if err != nil || len(data) < 40 || string(data[4:12]) != "ftypM4A " || !bytes.Contains(data, []byte("mdat\x01\x02\x03")) {
		t.Errorf("invalid M4A on wire, input bytes=%d", len(body))
	}
}

func TestCodexAudioOnWire(t *testing.T) {
	const response = `{"id":"fixture","status":"completed","model":"gpt-5.4","output":[],"usage":{"input_tokens":1,"output_tokens":1}}`
	const final = `{"type":"response.completed","response":` + response + `}`
	for _, mode := range []string{"http", "stream", "compact", "ws", "ws-stream"} {
		t.Run(mode, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if websocket.IsWebSocketUpgrade(r) {
					var u websocket.Upgrader
					c, err := u.Upgrade(w, r, nil)
					if err != nil {
						t.Error(err)
						return
					}
					defer func() { _ = c.Close() }()
					_, payload, err := c.ReadMessage()
					if err != nil {
						t.Error(err)
						return
					}
					assertCodexAudioPayload(t, payload)
					if err = c.WriteMessage(websocket.TextMessage, []byte(final)); err != nil {
						t.Error(err)
					}
					return
				}
				if strings.HasPrefix(mode, "ws") {
					t.Error("unexpected HTTP fallback")
				}
				payload, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					return
				}
				assertCodexAudioPayload(t, payload)
				if mode == "compact" {
					if r.URL.Path != "/responses/compact" {
						t.Error("missing compact route")
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, response)
				} else {
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = io.WriteString(w, "data: "+final+"\n\ndata: [DONE]\n\n")
				}
			}))
			defer server.Close()
			cfg := &config.Config{}
			cfg.ProxyURL = "direct"
			cfg.Codex.BaseURL = server.URL
			a := &auth.Auth{ID: t.Name(), Provider: "codex", Metadata: map[string]any{"access_token": "synthetic", "account_id": "test"}}
			payload := codexAudioInput(false)
			if mode == "ws-stream" || mode == "compact" || mode == "http" {
				payload = bytes.Replace(payload, []byte(`"audio_url":"data:audio/mp4;base64,`), []byte(`"format":"aac","data":"`), 1)
			}
			original := bytes.Clone(payload)
			req := core.Request{Model: "gpt-5.4", Payload: payload}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, OriginalRequest: req.Payload}
			if mode == "compact" {
				opts.Alt = "responses/compact"
			}
			var exec auth.ProviderExecutor = NewCodexExecutor(cfg)
			if strings.HasPrefix(mode, "ws") {
				exec = NewCodexWebsocketsExecutor(cfg)
			}
			if strings.HasSuffix(mode, "stream") {
				res, err := exec.ExecuteStream(t.Context(), a, req, opts)
				if err != nil {
					t.Fatal(err)
				}
				for c := range res.Chunks {
					if c.Err != nil {
						t.Fatal(c.Err)
					}
				}
			} else if _, err := exec.Execute(t.Context(), a, req, opts); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(req.Payload, original) {
				t.Fatal("retry input changed")
			}
		})
	}
}

func TestCodexAudioSteerAndLocalFailure(t *testing.T) {
	ctx := t.Context()
	cfg := &config.Config{}
	a := &auth.Auth{ID: t.Name(), Provider: "codex"}
	e := NewCodexWebsocketsExecutor(cfg)
	req := core.Request{Model: "gpt-5.4", Payload: codexAudioInput(false)}
	x := e.newWebsocketExchange(ctx, a, req, core.Options{SourceFormat: translator.FormatCodex}, true)
	x.turn = &core.WebsocketTurn{}
	if err := x.prepareSteering(ctx, &codexPreparedSessionIdentity{}, nil); err != nil {
		t.Fatal(err)
	}
	control := bytes.Replace(req.Payload, []byte(`"model":"gpt-5.4"`), []byte(`"type":"response.steer","previous_response_id":"earlier"`), 1)
	out, _, err := x.controls.prepare(control)
	if err != nil {
		t.Fatal(err)
	}
	assertCodexAudioPayload(t, out)
	if gjson.GetBytes(out, "previous_response_id").Str != "earlier" {
		t.Error("lost parent ID")
	}
	_, err = prepareCodexAudio(ctx, codexAudioInput(true), a, "")
	var invalid statusErr
	if !errors.As(err, &invalid) || invalid.StatusCode() != 400 || !invalid.SkipAuthResult() || !strings.Contains(err.Error(), "invalid_audio_data") || strings.Contains(err.Error(), "base64") {
		t.Fatal("damaged audio should fail locally without affecting credential health or exposing attachment data")
	}
}

func TestNativeResponsesAudioRouting(t *testing.T) {
	cfg := &config.Config{}
	exec := NewOpenAICompatExecutor("fixture", cfg)
	raw := []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":[{"type":"input_audio","input_audio":{"data":"AAE=","format":"wav"}}]}]}`)
	for _, base := range []string{"https://us.api.openai.com/v1", "https://api.example.invalid/v1"} {
		a := &auth.Auth{Provider: "fixture", Attributes: map[string]string{"api_key": "test", "base_url": base}}
		for _, stream := range []bool{true, false} {
			target, _, body, err := exec.preparePayload(t.Context(), a, core.Request{Model: "gpt-5.4", Payload: raw}, core.Options{SourceFormat: translator.FormatOpenAIResponse}, "gpt-5.4", raw, stream)
			if err != nil || target.endpoint != "/responses" {
				t.Fatalf("audio lost: %v %s", err, target.endpoint)
			}
			part := gjson.GetBytes(body, "input.0.content.0")
			if strings.HasPrefix(base, "https://us.") {
				if part.Get("audio_url").Str != "data:audio/wav;base64,AAE=" {
					t.Fatal("official URL missing")
				}
			} else if part.Get("input_audio.data").Str != "AAE=" {
				t.Fatal("custom input changed")
			}
		}
	}
}
