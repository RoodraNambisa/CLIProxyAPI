package executor

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

const toolSearchFixture = `{"model":"fixture","tools":[{"type":"function","name":"tool_search","parameters":{"type":"object"}},{"type":"function","name":"hidden","defer_loading":true}],"tool_choice":{"type":"tool_search"},"input":[{"type":"additional_tools","tools":[{"type":"tool_search","execution":"client","description":"find a tool"}]},{"type":"tool_search_call","call_id":"a","arguments":{"query":"weather"}},{"type":"tool_search_output","call_id":"a","tools":[{"type":"namespace","name":"local","tools":[{"type":"function","name":"forecast","parameters":{"type":"object"}}]}]},{"type":"tool_search_output","execution":"server","tools":[{"type":"function","name":"server-only"}]},{"role":"user","content":"continue"}]}`

func TestResponsesToolSearchRequestRoutes(t *testing.T) {
	for _, tc := range []struct {
		target               translator.Format
		choice, call, output string
	}{
		{translator.FormatOpenAI, "tool_choice.function.name", "messages.0.tool_calls.0.function.name", "messages.1.tool_call_id"},
		{translator.FormatClaude, "tool_choice.name", "messages.0.content.0.name", "messages.1.content.0.tool_use_id"},
		{translator.FormatGemini, "toolConfig.functionCallingConfig.allowedFunctionNames.0", "contents.0.parts.0.functionCall.name", "contents.1.parts.0.functionResponse.id"},
	} {
		raw := []byte(toolSearchFixture)
		out := translator.TranslateRequest(translator.FormatOpenAIResponse, tc.target, "fixture", raw, false)
		root := gjson.ParseBytes(out)
		if string(raw) != toolSearchFixture || root.Get(tc.choice).Str != "tool_search_1" || root.Get(tc.call).Str != "tool_search_1" || root.Get(tc.output).Str != "a" || !strings.Contains(root.Get("tools").Raw, "local__forecast") || !strings.Contains(root.Get("tools").Raw, "find a tool") || bytes.Contains(out, []byte("hidden")) || bytes.Contains(out, []byte("server-only")) {
			t.Errorf("%s: %s", tc.target, out)
		}
	}
	native := testCodexRequestControlsWire(t, translator.FormatOpenAIResponse, "http", []byte(toolSearchFixture), false, nil)
	if gjson.GetBytes(native, "input.1.type").Str != "tool_search_call" || gjson.GetBytes(native, "input.2.tools.0.name").Str != "local" {
		t.Fatal(string(native))
	}
}

func TestResponsesToolSearchAtChatUpstream(t *testing.T) {
	for _, stream := range []bool{false, true} {
		controller := core.NewRequestBodyReleaseController(1, []byte("released"))
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			if gjson.GetBytes(body, "tools.1.function.name").Str != "tool_search_1" || gjson.GetBytes(body, "messages.1.role").Str != "tool" || !strings.Contains(gjson.GetBytes(body, "messages.1.content").Str, "local__forecast") {
				t.Error(string(body))
			}
			controller.Release()
			const calls = `[{"index":0,"id":"b","type":"function","function":{"name":"tool_search_1","arguments":"{\"query\":\"date\"}"}},{"index":1,"id":"c","type":"function","function":{"name":"tool_search","arguments":"{}"}}]`
			if stream {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: "+`{"id":"r","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"tool_calls":`+calls+`},"finish_reason":"tool_calls"}]}`+"\n\ndata: [DONE]\n\n")
			} else {
				_, _ = io.WriteString(w, `{"id":"r","choices":[{"message":{"tool_calls":`+calls+`},"finish_reason":"tool_calls"}]}`)
			}
		}))
		exec := NewOpenAICompatExecutor("bridge", &config.Config{})
		cred := &auth.Auth{ID: t.Name(), Provider: "bridge", ProxyURL: "direct", Attributes: map[string]string{"base_url": server.URL, "api_key": "fixture"}}
		req := core.Request{Model: "fixture", Payload: []byte(toolSearchFixture)}
		opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: stream, Metadata: map[string]any{core.BodyReleaseControllerMetadataKey: controller}}
		var output gjson.Result
		if stream {
			result, err := exec.ExecuteStream(t.Context(), cred, req, opts)
			if err != nil {
				t.Fatal(err)
			}
			done := false
			for chunk := range result.Chunks {
				if chunk.Err != nil {
					t.Fatal(chunk.Err)
				}
				_, line, _ := bytes.Cut(chunk.Payload, []byte("\n"))
				event := gjson.ParseBytes(helps.JSONPayload(line))
				if event.Get("type").Str == "response.completed" {
					output = event.Get("response.output")
				}
				if event.Get("type").Str == "response.output_item.done" && event.Get("item.type").Str == "tool_search_call" {
					done = true
				}
				if strings.Contains(event.Get("type").Str, "function_call_arguments") && event.Get("item_id").Str == "fc_b" {
					t.Fatal("search arguments leaked as function deltas")
				}
			}
			if !done {
				t.Fatal("missing search completion")
			}
		} else {
			result, err := exec.Execute(t.Context(), cred, req, opts)
			if err != nil {
				t.Fatal(err)
			}
			output = gjson.GetBytes(result.Payload, "output")
		}
		server.Close()
		if !controller.Released() || output.Get("0.type").Str != "tool_search_call" || output.Get("0.arguments.query").Str != "date" || output.Get("0.execution").Str != "client" || output.Get("1.type").Str != "function_call" || output.Get("1.name").Str != "tool_search" {
			t.Fatalf("stream=%t %s", stream, output.Raw)
		}
	}
}

func TestResponsesToolSearchHistoryNamesSurviveRelease(t *testing.T) {
	const original = `{"model":"fixture","tools":[{"type":"tool_search","execution":"client"}],"input":[
		{"type":"function_call","call_id":"discard-a","name":"tool_search","arguments":"{}"},
		{"type":"function_call_output","call_id":"discard-a","output":"discard"},
		{"type":"custom_tool_call","call_id":"discard-b","name":"tool_search_1","input":"discard"},
		{"type":"custom_tool_call_output","call_id":"discard-b","output":"discard"},
		{"type":"function_call","namespace":"external","name":"tool_search_2","call_id":"discard-c","arguments":"{}"},
		{"type":"function_call_output","call_id":"discard-c","output":"discard"},
		{"role":"user","content":"discard"}]}`
	slim := helps.SlimRequestBodyForTranslation([]byte(original))
	if bytes.Contains(slim, []byte("discard")) || bytes.Contains(slim, []byte("arguments")) {
		t.Fatalf("retained request content: %s", slim)
	}
	for _, stream := range []bool{false, true} {
		controller := core.NewRequestBodyReleaseController(1, []byte("released"))
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			if gjson.GetBytes(body, "tools.0.function.name").Str != "tool_search_2" {
				t.Errorf("unexpected search name: %s", body)
			}
			controller.Release()
			const calls = `[{"index":0,"id":"b","type":"function","function":{"name":"tool_search_2","arguments":"{\"query\":\"weather\"}"}}]`
			if stream {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: "+`{"id":"r","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"tool_calls":`+calls+`},"finish_reason":"tool_calls"}]}`+"\n\ndata: [DONE]\n\n")
			} else {
				_, _ = io.WriteString(w, `{"id":"r","choices":[{"message":{"tool_calls":`+calls+`},"finish_reason":"tool_calls"}]}`)
			}
		}))
		t.Cleanup(server.Close)
		exec := NewOpenAICompatExecutor("bridge", &config.Config{})
		cred := &auth.Auth{ID: t.Name(), Provider: "bridge", ProxyURL: "direct", Attributes: map[string]string{"base_url": server.URL, "api_key": "fixture"}}
		req := core.Request{Model: "fixture", Payload: []byte(original)}
		opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: stream, Metadata: map[string]any{core.BodyReleaseControllerMetadataKey: controller}}
		var output bytes.Buffer
		if stream {
			result, err := exec.ExecuteStream(t.Context(), cred, req, opts)
			if err != nil {
				t.Fatal(err)
			}
			for chunk := range result.Chunks {
				if chunk.Err != nil {
					t.Fatal(chunk.Err)
				}
				output.Write(chunk.Payload)
			}
		} else {
			result, err := exec.Execute(t.Context(), cred, req, opts)
			if err != nil {
				t.Fatal(err)
			}
			output.Write(result.Payload)
		}
		if !controller.Released() || !strings.Contains(output.String(), `"type":"tool_search_call"`) || strings.Contains(output.String(), "function_call_arguments") || !strings.Contains(output.String(), `"query":"weather"`) {
			t.Errorf("stream=%t lost released search alias: %s", stream, output.String())
		}
	}
}
