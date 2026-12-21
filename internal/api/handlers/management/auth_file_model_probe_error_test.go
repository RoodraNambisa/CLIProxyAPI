package management

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type errorProbeExecutor struct {
	coreauth.ProviderExecutor
	chunks []core.StreamChunk
}

func (*errorProbeExecutor) Identifier() string { return "probe-fixture" }
func (e *errorProbeExecutor) ExecuteStream(context.Context, *coreauth.Auth, core.Request, core.Options) (*core.StreamResult, error) {
	ch := make(chan core.StreamChunk, len(e.chunks))
	for _, chunk := range e.chunks {
		ch <- chunk
	}
	close(ch)
	return &core.StreamResult{Chunks: ch, Headers: http.Header{}}, nil
}

func TestModelProbePreservesTypedStreamErrorAfterEventHeader(t *testing.T) {
	for _, typed := range []bool{false, true} {
		manager := coreauth.NewManager(nil, nil, nil)
		payload := []byte(`{"error":{"code":"stream_error","type":"server_error","message":"real failure fixture-token","status_code":503}}`)
		chunks := []core.StreamChunk{{Payload: []byte("event: error\n")}}
		if typed {
			chunks = append(chunks, core.StreamChunk{Err: helps.JSONStreamProtocolError("codex", payload)})
		} else {
			chunks = append(chunks, core.StreamChunk{Payload: append(append([]byte("data: "), payload...), []byte("\n\n")...)}, core.StreamChunk{Payload: []byte{}})
		}
		manager.RegisterExecutor(&errorProbeExecutor{chunks: chunks})
		_, err := manager.Register(t.Context(), &coreauth.Auth{ID: "chosen.json", FileName: "chosen.json", Provider: "probe-fixture", Disabled: true, Attributes: map[string]string{"api_key": "fixture-token"}})
		if err != nil {
			t.Fatal(err)
		}
		_, result := runModelProbe(t, &Handler{settings: configurationStore{draft: &config.Config{}}, authManager: manager}, t.Context(), modelProbeRequest{Name: "chosen.json", Model: "fixture", Protocol: "responses", Stream: true})
		details := result.ErrorDetails
		if result.Success || result.StatusCode != 200 || details == nil || details.Code != "stream_error" || details.StatusCode != 503 || details.Type != "server_error" || !strings.Contains(details.Message, "real failure") || strings.Contains(details.Message, "fixture-token") {
			t.Fatalf("typed=%t result=%+v details=%+v", typed, result, details)
		}
		auth, _ := manager.GetByID("chosen.json")
		if !auth.Disabled || len(auth.ModelStates) != 0 {
			t.Fatal("probe changed account state")
		}
	}
}

func TestModelProbeNativeStreamErrorAfterPartialOutput(t *testing.T) {
	for _, provider := range []string{"codex", "xai"} {
		t.Run(provider, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				w.Header().Set("X-Request-Id", "probe-error-case")
				for _, part := range []string{
					"data: {\"type\":\"response.output_text.delta\",\"delta\":\"Partial\"}\r\n\r\n",
					"event: error\r\n",
					"data: {\"type\":\"error\",\"error\":{\"code\":\"overloaded\",\"type\":\"server_error\",\"message\":\"provider busy fixture-token\",",
					"\"status_code\":503}}\r\n\r\n",
				} {
					_, _ = io.WriteString(w, part)
					w.(http.Flusher).Flush()
				}
			}))
			defer server.Close()
			manager := coreauth.NewManager(nil, nil, nil)
			_, err := manager.Register(t.Context(), &coreauth.Auth{ID: "native.json", FileName: "native.json", Provider: provider, Disabled: true, Attributes: map[string]string{"api_key": "fixture-token", "base_url": server.URL}})
			if err != nil {
				t.Fatal(err)
			}
			code, result := runModelProbe(t, &Handler{settings: configurationStore{draft: &config.Config{}}, authManager: manager}, t.Context(), modelProbeRequest{Name: "native.json", Model: "gpt-5.4", Protocol: "responses", Stream: true})
			body, _ := json.Marshal(result)
			if code != 200 || calls.Load() != 1 || result.Success || result.StatusCode != 200 || result.ErrorDetails == nil || result.ErrorDetails.Code != "overloaded" || result.ErrorDetails.StatusCode != 503 || !strings.Contains(result.ErrorDetails.Message, "provider busy") || !strings.Contains(string(body), `"will_retry":false`) || strings.Contains(string(body), "fixture-token") || strings.Contains(result.Error, "ended without data") {
				t.Fatalf("code=%d calls=%d result=%s", code, calls.Load(), body)
			}
			if a, _ := manager.GetByID("native.json"); !a.Disabled || len(a.ModelStates) != 0 {
				t.Fatal("probe changed account")
			}
		})
	}
}

func TestModelProbePendingErrorBeatsTerminalMarker(t *testing.T) {
	for _, end := range []string{"eof", "terminal", "bootstrap"} {
		t.Run(end, func(t *testing.T) {
			manager := coreauth.NewManager(nil, nil, nil)
			chunks := []core.StreamChunk{
				{Payload: []byte("data: {\"type\":\"response.output_text.delta\",\"delta\":\"Partial\"}\n\n")},
				{Payload: []byte("event: error\n")},
			}
			if end == "bootstrap" {
				chunks = append(chunks, core.BootstrapCommitStreamChunk())
			}
			chunks = append(chunks, core.StreamChunk{Payload: []byte(`data: {"code":"invalid_value","message":"reject tail","status_code":400}`)})
			if end != "eof" {
				chunks = append(chunks, core.SuccessfulStreamTerminalChunk())
			}
			manager.RegisterExecutor(&errorProbeExecutor{chunks: chunks})
			_, err := manager.Register(t.Context(), &coreauth.Auth{ID: "chosen.json", FileName: "chosen.json", Provider: "probe-fixture"})
			if err != nil {
				t.Fatal(err)
			}
			_, result := runModelProbe(t, &Handler{settings: configurationStore{draft: &config.Config{}}, authManager: manager}, t.Context(), modelProbeRequest{Name: "chosen.json", Model: "fixture", Protocol: "responses", Stream: true})
			if result.Success || result.Response != "Partial" || result.ErrorDetails == nil || result.ErrorDetails.Message != "reject tail" || result.ErrorDetails.Code != "invalid_value" || result.ErrorDetails.StatusCode != 400 {
				t.Fatalf("result=%+v details=%+v", result, result.ErrorDetails)
			}
		})
	}
}

func TestModelProbeNestedResponseErrorUsesExplicitStatus(t *testing.T) {
	var obs modelProbeObserver
	err := obs.observe([]byte(`{"type":"response.failed","response":{"status":"failed","status_code":429,"error":{"message":"slow down","code":"rate_limit_exceeded","type":"quota"}}}`), true)
	if err == nil {
		t.Fatal("failed response accepted")
	}
	detail := probeErrorDetails(err)
	if detail.StatusCode != 429 || detail.Code != "rate_limit_exceeded" || detail.Type != "quota" || detail.Message != "slow down" || detail.WillRetry {
		t.Fatalf("unexpected error: %+v", detail)
	}
}

func TestModelProbeRedactsErrorStateBeforeTruncation(t *testing.T) {
	const state = "fixture-state-redacted-value"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		msg := strings.Repeat("x", 3990) + state + " fixture-credential"
		data, _ := json.Marshal(map[string]any{"type": "error", "error": map[string]any{"code": "invalid_value", "type": "invalid_request_error", "message": msg}})
		_, _ = io.WriteString(w, "event: error\ndata: "+string(data)+"\n\n")
	}))
	defer upstream.Close()
	manager := coreauth.NewManager(nil, nil, nil)
	_, err := manager.Register(t.Context(), &coreauth.Auth{ID: "probe.json", FileName: "probe.json", Provider: "codex", Attributes: map[string]string{"api_key": "fixture-credential", "base_url": upstream.URL}})
	if err != nil {
		t.Fatal(err)
	}
	code, result := runModelProbe(t, &Handler{settings: configurationStore{draft: &config.Config{}}, authManager: manager}, t.Context(), modelProbeRequest{Name: "probe.json", Model: "gpt-5.4", Protocol: "responses", Stream: true, CodexState: &modelProbeStateInput{Mode: "custom", State: state}})
	if code != 200 || result.Success || result.ErrorDetails == nil || result.ErrorDetails.Code != "invalid_value" {
		t.Fatalf("missing probe failure HTTP %d", code)
	}
	for _, value := range []string{result.Error, result.ResponseBody, result.ErrorDetails.Message} {
		if strings.Contains(value, "fixture-credential") || strings.Contains(value, "fixture-st") {
			t.Fatal("sensitive value leaked at diagnostic cutoff")
		}
	}
}
