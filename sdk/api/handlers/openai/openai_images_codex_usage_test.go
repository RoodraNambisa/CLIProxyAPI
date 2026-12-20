package openai

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

func TestCodexImageToolPassthroughAndUsage(t *testing.T) {
	const carrier = "gpt-5.4"
	type upstreamRequest struct {
		path string
		body []byte
	}
	wire := make(chan upstreamRequest, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		select {
		case wire <- upstreamRequest{r.URL.Path, body}:
		default:
			t.Error("unexpected additional request")
		}
		switch r.URL.Path {
		case "/responses":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: "+`{"type":"response.completed","response":{"id":"resp_image","status":"completed","output":[],"usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5},"tool_usage":{"image_gen":{"output_tokens":11,"total_tokens":11}}}}`+"\n\n")
		case "/images/generations", "/images/edits":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"created":1,"data":[{"b64_json":"aW1n"}],"usage":{"output_tokens":11,"total_tokens":11}}`)
		default:
			t.Errorf("unexpected upstream path %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()

	cfg := &config.Config{}
	cfg.Images.Native.Generations.Enabled = true
	cfg.Images.Native.Edits.Enabled = true
	manager := auth.NewManager(nil, nil, nil)
	manager.SetConfig(cfg)
	manager.RegisterExecutor(executor.NewCodexExecutor(cfg))
	_, err := manager.Register(auth.WithSkipPersist(t.Context()), &auth.Auth{
		ID: t.Name(), Provider: "codex", Status: auth.StatusActive, ProxyURL: "direct",
		Attributes: map[string]string{"api_key": "fixture", "base_url": upstream.URL, "auth_kind": "apikey"},
	})
	if err != nil {
		t.Fatal(err)
	}
	models := []*registry.ModelInfo{{ID: carrier}}
	for _, id := range config.DefaultCodexImageModels() {
		models = append(models, &registry.ModelInfo{ID: id})
	}
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(t.Name(), "codex", models)
	defer reg.UnregisterClient(t.Name())
	stats := &socketUsage{id: t.Name(), events: make(chan usage.Record, 3)}
	usage.RegisterPlugin(stats)
	base := handlers.NewBaseAPIHandlers(&cfg.SDKConfig, manager)
	images := NewOpenAIImagesAPIHandler(base)
	router := gin.New()
	router.POST("/v1/responses", NewOpenAIResponsesAPIHandler(base).Responses)
	router.POST("/v1/images/generations", images.Generations)
	router.POST("/v1/images/edits", images.Edits)
	post := func(path, body string) gjson.Result {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		if w.Code != http.StatusOK || len(wire) != 1 {
			t.Fatalf("%s: HTTP %d, upstream requests=%d, body=%s", path, w.Code, len(wire), w.Body.String())
		}
		if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
			t.Fatal(err)
		}
		got := <-wire
		if got.path != strings.TrimPrefix(path, "/v1") {
			t.Fatalf("%s forwarded to %s", path, got.path)
		}
		return gjson.ParseBytes(got.body)
	}
	for _, id := range append(cfg.Images.ResolvedImageModels(), "custom-image") {
		tool := fmt.Sprintf(`{"type":"image_generation","model":%q,"quality":"high","size":"1024x1024"}`, id)
		body := post("/v1/responses", fmt.Sprintf(`{"model":%q,"input":"draw","tools":[%s]}`, carrier, tool))
		if body.Get("model").Str != carrier || body.Get("tools.#").Int() != 1 || body.Get("tools.0").Raw != tool {
			t.Fatalf("%s: changed Responses image tool: %s", id, body.Get("tools").Raw)
		}
		if len(stats.events) != 2 {
			t.Fatalf("%s: got %d usage records, want carrier and image tool", id, len(stats.events))
		}
		primary, image := <-stats.events, <-stats.events
		if primary.Auxiliary {
			primary, image = image, primary
		}
		if primary.Failed || primary.Auxiliary || primary.Model != carrier || primary.Detail.TotalTokens != 5 {
			t.Fatalf("%s: unexpected carrier usage for %s (%d tokens)", id, primary.Model, primary.Detail.TotalTokens)
		}
		if image.Failed || !image.Auxiliary || image.Model != id || image.Detail.TotalTokens != 11 {
			t.Fatalf("%s: unexpected image usage for %s (%d tokens)", id, image.Model, image.Detail.TotalTokens)
		}
	}
	for _, op := range []string{"generations", "edits"} {
		const id = "gpt-image-2.6-flare"
		body := post("/v1/images/"+op, imageModelRequestBody(op, id))
		if body.Get("model").Str != id || len(stats.events) != 1 {
			t.Fatalf("%s: model=%s, usage records=%d", op, body.Get("model").Str, len(stats.events))
		}
		if row := <-stats.events; row.Failed || row.Auxiliary || row.Model != id || row.Detail.TotalTokens != 11 {
			t.Fatalf("%s: model=%s auxiliary=%t tokens=%d", op, row.Model, row.Auxiliary, row.Detail.TotalTokens)
		}
	}
}
