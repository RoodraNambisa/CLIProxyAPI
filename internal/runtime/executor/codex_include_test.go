package executor

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestCodexIncludePerTarget(t *testing.T) {
	payload := []byte(`{"include":["output.encrypted_content","web_search_call.results","file_search_call.results","message.output_text.logprobs","unknown",3,"web_search_call.results","reasoning.encrypted_content"],"input":[]}`)
	const subscription = `["output.encrypted_content","web_search_call.results","reasoning.encrypted_content"]`
	const platform = `["output.encrypted_content","web_search_call.results","file_search_call.results","message.output_text.logprobs","reasoning.encrypted_content"]`
	for _, url := range []string{"https://ChatGPT.com.:443/backend-api/codex/v1/", "", ":bad"} {
		if got := gjson.GetBytes(helps.FilterCodexInclude(payload, url), "include").Raw; got != subscription {
			t.Fatalf("%q: %s", url, got)
		}
	}
	for _, mode := range []string{"http", "stream", "compact", "websocket", "websocket-stream", "websocket-http-fallback"} {
		t.Run(mode, func(t *testing.T) {
			wire := testCodexRequestControlsWire(t, translator.FormatOpenAIResponse, mode, payload, false, nil)
			if got := gjson.GetBytes(wire, "include").Raw; got != platform {
				t.Fatal(got)
			}
		})
	}
	ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", autoCookieExecutorTransport(func(r *http.Request) (*http.Response, error) {
		wire, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		if got := gjson.GetBytes(wire, "include").Raw; got != subscription {
			t.Errorf("ChatGPT include: %s", got)
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Request: r, Body: io.NopCloser(strings.NewReader("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r\",\"output\":[]}}\n\n"))}, nil
	}))
	_, err := NewCodexExecutor(&config.Config{}).Execute(ctx, &auth.Auth{ID: t.Name(), Provider: "codex", Attributes: map[string]string{"api_key": "fixture"}}, core.Request{Model: "gpt-6-astra", Payload: payload}, core.Options{SourceFormat: translator.FormatOpenAIResponse})
	if err != nil {
		t.Fatal(err)
	}
}
