package executor

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestGeminiNanoBananaDispatch(t *testing.T) {
	const model = "gemini-nano-banana-3"
	for _, list := range [][]*registry.ModelInfo{registry.GetGeminiModels(), registry.GetGeminiVertexModels(), registry.GetAIStudioModels()} {
		found := false
		for _, m := range list {
			if m.ID == model && m.InputTokenLimit == 131072 && m.OutputTokenLimit == 65536 {
				found = true
			}
		}
		if !found {
			t.Fatal("missing image model")
		}
	}
	calls := 0
	ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", autoCookieExecutorTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		raw, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if !strings.Contains(r.URL.Path, model+":generateContent") || gjson.GetBytes(raw, "generationConfig.imageConfig.imageSize").String() != "8K" {
			t.Fatalf("projection failed: %s %s", r.URL.Path, raw)
		}
		return &http.Response{Request: r, StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"candidates":[{"content":{"parts":[{"inlineData":{"mimeType":"image/png","data":"YWJj"}}]}}]}`))}, nil
	}))
	e := NewGeminiExecutor(&config.Config{})
	a := &auth.Auth{Provider: "gemini", Attributes: map[string]string{"api_key": "fixture"}}
	req := core.Request{Model: model, Payload: []byte(`{"model":"gemini-nano-banana-3","input":"hi","tools":[{"type":"image_generation","size":"8K"}]}`)}
	opts := core.Options{SourceFormat: translator.FormatOpenAIResponse}
	resp, err := e.Execute(ctx, a, req, opts)
	if err != nil || gjson.GetBytes(resp.Payload, "output.0.result").String() != "YWJj" {
		t.Fatalf("reply %s %v", resp.Payload, err)
	}
	req.Payload = []byte(`{"model":"gemini-nano-banana-3","input":"hi","tools":[{"type":"image_generation","input_image_mask":{}}]}`)
	_, err = e.Execute(ctx, a, req, opts)
	if e, ok := err.(interface{ StatusCode() int }); !ok || e.StatusCode() != 400 || calls != 1 {
		t.Fatalf("invalid mask %v calls %d", err, calls)
	}
}

func TestGeminiNanoBananaStreamWaitsForAllCandidates(t *testing.T) {
	const model = "gemini-nano-banana-3"
	ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", autoCookieExecutorTransport(func(r *http.Request) (*http.Response, error) {
		_ = r.Body.Close()
		first := `{"candidates":[{"index":0,"content":{"parts":[{"inlineData":{"mimeType":"image/png","data":"YWJj"}}]},"finishReason":"STOP"}],"usageMetadata":{"totalTokenCount":4}}`
		second := strings.Replace(strings.Replace(first, "YWJj", "ZGVm", 1), `"index":0`, `"index":1`, 1)
		body := "data: " + first + "\n\ndata: " + second + "\n\n"
		return &http.Response{Request: r, StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(body))}, nil
	}))
	e := NewGeminiExecutor(&config.Config{})
	a := &auth.Auth{Provider: "gemini", Attributes: map[string]string{"api_key": "fixture"}}
	req := core.Request{Model: model, Payload: []byte(`{"model":"gemini-nano-banana-3","input":"hi","tools":[{"type":"image_generation","n":2}]}`)}
	opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Metadata: map[string]any{core.StreamTerminalMarkerMetadataKey: true}}
	resp, err := e.ExecuteStream(ctx, a, req, opts)
	if err != nil {
		t.Fatal(err)
	}
	var data strings.Builder
	for chunk := range resp.Chunks {
		if chunk.Err != nil {
			t.Fatal(chunk.Err)
		}
		data.Write(chunk.Payload)
	}
	if !strings.Contains(data.String(), "ZGVm") || strings.Count(data.String(), "event: response.completed") != 1 {
		t.Fatal("premature terminal marker")
	}
}
