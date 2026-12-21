package auth

import (
	"context"
	"errors"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

type summaryFixture struct {
	ProviderExecutor
	body  string
	err   error
	calls int
}

func (s *summaryFixture) Execute(_ context.Context, _ *Auth, _ executor.Request, _ executor.Options) (executor.Response, error) {
	s.calls++
	return executor.Response{Payload: []byte(s.body)}, s.err
}

func TestResponsesCompactionScope(t *testing.T) {
	var summaries responseSummaries
	const raw = `{"input":[{"role":"user","content":"task"},{"type":"compaction_trigger"}]}`
	for _, tc := range []struct {
		body, provider, alt     string
		compat, summary, reject bool
	}{
		{raw, "codex", "", true, true, false},
		{raw, "codex", "", false, false, false},
		{raw, "codex", "responses/compact", true, false, false},
		{raw, "xai", "", true, false, false},
		{raw, "interactions", "", true, true, false},
		{raw, "gemini", "", true, true, false},
		{raw, "claude", "", true, true, false},
		{`{"input":[{"type":"additional_tools"},{"type":"configuration_update"},{"type":"compaction_trigger"}]}`, "codex", "", true, false, true},
		{`{"previous_response_id":"old","input":[{"role":"user"},{"type":"compaction_trigger"}]}`, "codex", "", true, false, true},
		{`{"previous_response_id":"resp_ag_compact_x","input":[]}`, "codex", "", true, false, true},
		{`{"input":[{"type":"compaction","encrypted_content":"cpa-compact-v1:invalid"}]}`, "codex", "", true, false, true},
		{`{"input":[{"type":"compaction_trigger"},{"type":"message","content":"do not summarize"}]}`, "codex", "", true, false, false},
	} {
		info := resolvedAPIKeyModelInfo{info: &registry.ModelInfo{Type: tc.provider, IsCompat: tc.compat}}
		req := executor.Request{Payload: []byte(tc.body), Metadata: map[string]any{resolvedAPIKeyModelInfoMetadataKey: info}}
		opts := executor.Options{SourceFormat: translator.FormatOpenAIResponse, Alt: tc.alt}
		summarize, err := summaries.prepare(t.Context(), &req, &opts)
		if summarize != tc.summary || (err != nil) != tc.reject || !summarize && string(req.Payload) != tc.body {
			t.Fatalf("%+v: %v %v", tc, summarize, err)
		}
	}
}

func TestResponsesCompactionRejectsUnusableSummary(t *testing.T) {
	var summaries responseSummaries
	for _, body := range []string{`{"status":"completed","output":[]}`, `{"status":"incomplete","output_text":"partial"}`, `{"status":"completed","error":{"message":"failed"},"output_text":"partial"}`, `{"status":"completed","output":[{"type":"function_call"}]}`} {
		provider := &summaryFixture{body: body}
		if _, err := summaries.run(t.Context(), provider, nil, executor.Request{}, executor.Options{}); err == nil || provider.calls != 1 {
			t.Fatal(body)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	s := &summaryFixture{}
	if _, err := summaries.run(ctx, s, nil, executor.Request{}, executor.Options{}); !errors.Is(err, context.Canceled) || s.calls != 0 {
		t.Fatal(err)
	}
	s.err = errors.New("summary provider failure")
	if _, err := summaries.run(t.Context(), s, nil, executor.Request{}, executor.Options{}); !errors.Is(err, s.err) || s.calls != 1 {
		t.Fatal(err)
	}
}
