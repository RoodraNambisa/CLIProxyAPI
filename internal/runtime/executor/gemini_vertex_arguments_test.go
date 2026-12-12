package executor

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestVertexArgumentNegotiation(t *testing.T) {
	raw := []byte(`{"tools":[{"function_declarations":[{"name":"call"}]}],"tool_config":{"function_calling_config":{"mode":"AUTO"}}}`)
	a := &auth.Auth{Provider: "vertex", Metadata: map[string]any{"stream_function_call_arguments": true}}
	for _, f := range []translator.Format{translator.FormatOpenAI, translator.FormatClaude, translator.FormatGemini, translator.FormatOpenAIResponse} {
		out := helps.VertexStreamingArguments(raw, a, f)
		if gjson.GetBytes(out, "tool_config.function_calling_config.stream_function_call_arguments").Bool() != (f == translator.FormatGemini || f == translator.FormatOpenAIResponse) {
			t.Errorf("unexpected format %v", f)
		}
	}
	if string(helps.VertexStreamingArguments(raw, &auth.Auth{}, translator.FormatGemini)) != string(raw) {
		t.Fatal("disabled projection changed")
	}
	if string(helps.VertexStreamingArguments([]byte("{}"), a, translator.FormatGemini)) != "{}" {
		t.Fatal("injected without functions")
	}
}

func TestVertexArgumentStreamDispatch(t *testing.T) {
	for _, bad := range []bool{false, true} {
		ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", autoCookieExecutorTransport(func(r *http.Request) (*http.Response, error) {
			data, _ := io.ReadAll(r.Body)
			_ = r.Body.Close()
			if !gjson.GetBytes(data, "toolConfig.functionCallingConfig.streamFunctionCallArguments").Bool() {
				t.Fatalf("missing opt-in: %s", data)
			}
			a := `{"candidates":[{"content":{"parts":[{"functionCall":{"id":"a","name":"find","partialArgs":[{"jsonPath":"$.query","stringValue":"ab","willContinue":true}],"willContinue":true}}]}}]}`
			b := `{"candidates":[{"content":{"parts":[{"functionCall":{"id":"a","partialArgs":[{"jsonPath":"$.query","stringValue":"cd"}]}}]},"finishReason":"STOP"}],"usageMetadata":{"totalTokenCount":10}}`
			if bad {
				b = `{"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"totalTokenCount":10}}`
			}
			return &http.Response{Request: r, StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("data: " + a + "\n\ndata: " + b + "\n\n"))}, nil
		}))
		req := core.Request{Model: "gemini-2.5-pro", Payload: []byte(`{"model":"gemini-2.5-pro","input":"hi","tools":[{"type":"function","name":"find","parameters":{"type":"object","properties":{"query":{"type":"string"}}}}]}`)}
		a := &auth.Auth{Provider: "vertex", Attributes: map[string]string{"api_key": "fixture", "stream_function_call_arguments": "true"}}
		opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Metadata: map[string]any{core.StreamTerminalMarkerMetadataKey: true}}
		result, err := NewGeminiVertexExecutor(&config.Config{}).ExecuteStream(ctx, a, req, opts)
		if err != nil {
			t.Fatal(err)
		}
		var out strings.Builder
		for chunk := range result.Chunks {
			if chunk.Err != nil {
				err = chunk.Err
			}
			out.Write(chunk.Payload)
		}
		if bad {
			if err == nil || strings.Contains(out.String(), "response.completed") {
				t.Fatal("incomplete arguments committed")
			}
		} else if err != nil || !strings.Contains(out.String(), "abcd") || strings.Count(out.String(), "event: response.function_call_arguments.delta") != 2 || strings.Count(out.String(), "event: response.output_item.done") != 1 {
			t.Fatalf("bad stream %v %s", err, out.String())
		}
	}
}
