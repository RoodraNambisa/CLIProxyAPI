package auth

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

type localSummaryProbe struct {
	authFallbackExecutor
	inputs [][]byte
}

func (e *localSummaryProbe) Execute(_ context.Context, _ *Auth, req core.Request, _ core.Options) (core.Response, error) {
	e.inputs = append(e.inputs, bytes.Clone(req.Payload))
	return core.Response{Payload: []byte(`{"status":"completed","output_text":"local summary fixture"}`)}, nil
}
func newLocalSummaryFixture(t *testing.T) (*Manager, *localSummaryProbe) {
	t.Helper()
	m := NewManagerWithIsolatedModels(nil, nil, nil)
	cfg := &config.Config{CodexKey: []config.CodexKey{{APIKey: "fixture", Models: []config.CodexModel{{Name: "native", Alias: "local", IsCompat: true}}}}}
	m.SetConfig(cfg)
	e := &localSummaryProbe{authFallbackExecutor: authFallbackExecutor{id: "codex"}}
	m.RegisterExecutor(e)
	a := &Auth{ID: "summary-owner", Provider: "codex", Status: StatusActive, Attributes: map[string]string{"api_key": "fixture"}}
	if _, err := m.Register(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	m.ModelDirectory().RegisterClient(a.ID, a.Provider, []*registry.ModelInfo{{ID: "local"}})
	return m, e
}

func TestLocalSummaryOwnership(t *testing.T) {
	first, source := newLocalSummaryFixture(t)
	second, peer := newLocalSummaryFixture(t)
	call := func(m *Manager, caller, input string) (core.Response, error) {
		return m.Execute(t.Context(), []string{"codex"}, core.Request{Model: "local", Payload: []byte(`{"model":"local","input":` + input + "}")}, core.Options{SourceFormat: translator.FormatOpenAIResponse, Metadata: map[string]any{core.CallerScopeMetadataKey: caller}})
	}
	result, err := call(first, "caller", `[{"role":"user","content":"message"},{"type":"compaction_trigger"}]`)
	if err != nil {
		t.Fatal(err)
	}
	output := gjson.GetBytes(result.Payload, "output").Raw
	if output == "" {
		t.Fatal("expected a local summary")
	}
	if _, err = call(first, "caller", output); err != nil || len(source.inputs) != 2 || !bytes.Contains(source.inputs[1], []byte("local summary fixture")) {
		t.Fatalf("same owner lost its continuation: %v", err)
	}
	for _, item := range []struct {
		m      *Manager
		caller string
	}{{first, "other"}, {second, "caller"}} {
		_, err := call(item.m, item.caller, output)
		var local compactionError
		if !errors.As(err, &local) || local.StatusCode() != 400 {
			t.Errorf("foreign continuation got %v; want local rejection", err)
		}
	}
	if len(peer.inputs) != 0 || len(source.inputs) != 2 {
		t.Fatal("a foreign summary reached an executor")
	}
}

func TestLocalSummaryMovesBetweenTransportsOnlyWithinOwner(t *testing.T) {
	m, provider := newLocalSummaryFixture(t)
	opts := core.Options{Stream: true, SourceFormat: translator.FormatOpenAIResponse, Metadata: map[string]any{core.CallerScopeMetadataKey: "same"}}
	request := core.Request{Model: "local", Payload: []byte(`{"model":"local","stream":true,"input":[{"role":"user","content":"message"},{"type":"compaction_trigger"}]}`)}
	stream, err := m.ExecuteStream(t.Context(), []string{"codex"}, request, opts)
	if err != nil {
		t.Fatal(err)
	}
	var continuation string
	for frame := range stream.Chunks {
		if frame.Err != nil {
			t.Fatal(frame.Err)
		}
		for line := range bytes.Lines(frame.Payload) {
			event, ok := bytes.CutPrefix(line, []byte("data: "))
			if ok && gjson.GetBytes(event, "type").Str == "response.completed" {
				continuation = gjson.GetBytes(event, "response.output").Raw
			}
		}
	}
	if continuation == "" {
		t.Fatal("no summary in final frame")
	}
	request.Payload = []byte(`{"model":"local","input":` + continuation + "}")
	opts.Stream = false
	if _, err = m.Execute(t.Context(), []string{"codex"}, request, opts); err != nil {
		t.Fatal(err)
	}
	if len(provider.inputs) != 2 || !bytes.Contains(provider.inputs[1], []byte("local summary fixture")) {
		t.Fatal("continuation was not expanded at dispatch")
	}
}
