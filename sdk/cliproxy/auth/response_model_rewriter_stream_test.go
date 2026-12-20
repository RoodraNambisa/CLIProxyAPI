package auth_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type toolStreamExecutor struct {
	auth.ProviderExecutor
	calls atomic.Int32
}

func (*toolStreamExecutor) Identifier() string { return "codex" }

func (e *toolStreamExecutor) ExecuteStream(_ context.Context, _ *auth.Auth, req core.Request, _ core.Options) (*core.StreamResult, error) {
	e.calls.Add(1)
	if req.Model != "internal-model" {
		return nil, fmt.Errorf("unexpected upstream model %q", req.Model)
	}
	ch := make(chan core.StreamChunk, 3)
	ch <- core.StreamChunk{Payload: []byte("event: response.output_item.done")}
	ch <- core.StreamChunk{Payload: []byte(`data: {"type":"response.output_item.done","model":"internal-model","item":{"type":"function_call","call_id":"call_1","name":"lookup","arguments":"{}"}}`)}
	ch <- core.StreamChunk{Err: &auth.Error{HTTPStatus: 502, Message: "synthetic disconnect"}}
	close(ch)
	return &core.StreamResult{Chunks: ch}, nil
}

func TestStreamRewriterToolOutputPreventsBootstrapRetry(t *testing.T) {
	const model = "tool-stream-alias"
	cfg := &config.Config{NoCooldownStatusCodes: []int{502}}
	cfg.CodexKey = []config.CodexKey{{APIKey: "fixture", Models: []config.CodexModel{{Name: "internal-model", Alias: model, ForceMapping: true}}}}
	cfg.Streaming = config.StreamingConfig{BootstrapRetries: 1, TrustUpstreamSSE: true}
	m := auth.NewManager(nil, nil, nil)
	m.SetConfig(cfg)
	e := &toolStreamExecutor{}
	m.RegisterExecutor(e)
	a := &auth.Auth{ID: t.Name(), Provider: e.Identifier(), Status: auth.StatusActive, Attributes: map[string]string{"api_key": "fixture"}}
	if _, err := m.Register(auth.WithSkipPersist(t.Context()), a); err != nil {
		t.Fatal(err)
	}
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(a.ID, a.Provider, []*registry.ModelInfo{{ID: model}})
	defer reg.UnregisterClient(a.ID)

	h := handlers.NewBaseAPIHandlers(&cfg.SDKConfig, m)
	data, _, errs := h.ExecuteStreamWithAuthManager(t.Context(), "openai-response", model, []byte(`{"model":"tool-stream-alias","stream":true}`), "")
	if data == nil {
		t.Fatalf("stream did not start: %v", <-errs)
	}
	var out strings.Builder
	for chunk := range data {
		out.Write(chunk)
	}
	msg := <-errs
	if e.calls.Load() != 1 || msg == nil || msg.StatusCode != 502 ||
		strings.Count(out.String(), "call_1") != 1 || !strings.Contains(out.String(), `"model":"tool-stream-alias"`) {
		t.Fatalf("attempts=%d error=%v output=%q", e.calls.Load(), msg, out.String())
	}
}
