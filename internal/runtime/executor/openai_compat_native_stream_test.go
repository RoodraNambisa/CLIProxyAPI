package executor

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

// A successful terminal must not depend on EOF or on a subsequent [DONE].
type compatTerminalBody struct {
	*strings.Reader
	extra, closed bool
}

func (b *compatTerminalBody) Read(p []byte) (int, error) {
	if b.Len() == 0 {
		b.extra = true
		return 0, errors.New("read past Responses terminal")
	}
	return b.Reader.Read(p)
}

func (b *compatTerminalBody) Close() error {
	b.closed = true
	return nil
}

func TestOpenAICompatNativeStreamUsage(t *testing.T) {
	const counts = `{"input_tokens":12,"output_tokens":4,"total_tokens":16,"input_tokens_details":{"cached_tokens":5},"output_tokens_details":{"reasoning_tokens":2}}`
	const zero = `{"input_tokens":0,"output_tokens":0,"total_tokens":0}`
	const delta = `{"type":"response.output_text.delta","delta":"hi","usage":` + counts + `}`
	const interim = `{"type":"response.in_progress","response":{"usage":` + counts + `}}`
	for _, tc := range []struct {
		name, before, outer, inner string
		expected                   bool
	}{
		{"top-level", "", `,"usage":` + counts, "", true},
		{"delta-only", delta, "", "", true},
		{"nested-delta", `{"type":"response.output_text.delta","delta":"hi","response":{"usage":` + counts + `}}`, "", "", true},
		{"nested-terminal", "", "", `,"usage":` + counts, true},
		{"zero-correction", interim, "", `,"usage":` + zero, false},
		{"zero-with-modalities", interim, "", `,"usage":{"total_tokens":0,"input_tokens_details":{"text_tokens":0}}`, false},
		{"top-level-zero-wins", delta, `,"usage":` + zero, `,"usage":` + counts, false},
		{"empty-top-fallback", "", `,"usage":{}`, `,"\u0075sage":` + counts, true},
		{"ignore-nested-tool-usage", delta, "", `,"output":[{"type":"function_call","arguments":{"usage":` + zero + `}}]`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			read := captureCodexRequestUsage(t)
			wire := "data: " + `{"type":"response.created","response":{"id":"resp_test","service_tier":"priority"}}` + "\n\n"
			if tc.before != "" {
				wire += "data: " + tc.before + "\n\n"
			}
			wire += "data: " + `{"type":"response.completed","response":{"id":"resp_test","status":"completed","model":"actual"` + tc.inner + "}" + tc.outer + "}\n\n"
			wire += "data: " + `{"type":"response.output_text.delta","usage":{"total_tokens":999}}` + "\n\n"
			ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", streamTerminalRoundTripFunc(func(r *http.Request) (*http.Response, error) {
				_, _ = io.Copy(io.Discard, r.Body)
				_ = r.Body.Close()
				if r.URL.Path != "/v1/responses" {
					t.Errorf("unexpected endpoint %s", r.URL.Path)
				}
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(wire))}, nil
			}))
			e := NewOpenAICompatExecutor("fixture", &config.Config{})
			auth := &coreauth.Auth{ID: t.Name(), Provider: e.Identifier(), Attributes: map[string]string{"base_url": "https://fixture.invalid/v1"}}
			req := core.Request{Model: "fixture", Payload: []byte(`{"model":"fixture","input":"hello",` + compatPersistentSettings + "}")}
			result, err := e.ExecuteStream(ctx, auth, req, core.Options{Stream: true, SourceFormat: translator.FormatOpenAIResponse})
			if err != nil {
				t.Fatal(err)
			}
			for chunk := range result.Chunks {
				if chunk.Err != nil {
					t.Fatal(chunk.Err)
				}
			}
			record := read()
			d := record.Detail
			got := [5]int64{d.InputTokens, d.OutputTokens, d.TotalTokens, d.CachedTokens, d.ReasoningTokens}
			want := [5]int64{}
			if tc.expected {
				want = [5]int64{12, 4, 16, 5, 2}
			}
			if record.Failed || record.Execution.Status != usage.StatusCompleted || record.ResponseServiceTier != "priority" || d.ResponseModel != "actual" || got != want {
				t.Fatalf("failed=%t status=%v model=%q tier=%q counters=%v want %v", record.Failed, record.Execution.Status, d.ResponseModel, record.ResponseServiceTier, got, want)
			}
		})
	}
}

func TestOpenAICompatNativeStreamTerminal(t *testing.T) {
	const completed = `{"id":"resp_last","status":"completed","output":[],"usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5}}`
	const partial = `{"id":"resp_last","status":"incomplete","output":[{"type":"message","content":[]}],"incomplete_details":{"reason":"reasoning_deadline_exceeded"},"usage":{"total_tokens":5}}`
	for _, tc := range []struct {
		name, kind, response, wantKind, wantErr string
	}{
		{"done", "response.done", completed, "response.completed", ""},
		{"done-partial", "response.done", partial, "response.incomplete", ""},
		{"completed-partial", "response.completed", partial, "response.incomplete", ""},
		{"incomplete", "response.incomplete", partial, "response.incomplete", ""},
		{"failed", "response.failed", `{"id":"resp_last","status":"failed","error":{"message":"fixture failure"}}`, "", "fixture failure"},
		{"failed-no-error", "response.failed", `{"id":"resp_last","status":"failed","output":["opaque-private-text"]}`, "", "failed"},
		{"failed-done", "response.done", `{"id":"resp_last","status":"failed","output":["opaque-private-text"]}`, "", "failed"},
		{"failed-completed", "response.completed", `{"status":"failed"}`, "", "failed"},
		{"cancelled", "response.cancelled", `{"status":"cancelled"}`, "", "cancel"},
		{"canceled", "response.canceled", `{"status":"canceled"}`, "", "cancel"},
		{"cancelled-done", "response.done", `{"status":"cancelled"}`, "", "cancel"},
		{"cancelled-partial", "response.incomplete", `{"status":"canceled"}`, "", "cancel"},
		{"invalid-response", "response.done", `null`, "", "invalid"},
		{"invalid-status", "response.completed", `{"status":"in_progress"}`, "", "invalid"},
		{"invalid-type", "response.completed", `{"status":42}`, "", "invalid"},
		{"upstream-status", "response.done", `{"status":"completed","status_code":503}`, "", "failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			read := captureCodexRequestUsage(t)
			const first = "id: 1\nevent: response.output_text.delta\ndata: " + `{"type":"response.output_text.delta","delta":"response.done","usage":{"total_tokens":42}}` + "\n\n"
			const meta = ": keep\r\nid: seq-2\r\nretry: 1000\r\n"
			frame := meta + "event: " + tc.kind + "\r\ndata: " + `{"type":"` + tc.kind + `","sequence_number":2,` + "\r\ndata: " + `"response":` + tc.response + "}\r\n\r\n"
			upstream := &compatTerminalBody{Reader: strings.NewReader(first + frame)}
			calls := 0
			ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", streamTerminalRoundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				_, _ = io.Copy(io.Discard, r.Body)
				_ = r.Body.Close()
				if r.URL.Path != "/v1/responses" {
					t.Errorf("wrong upstream path: %s", r.URL.Path)
				}
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: upstream}, nil
			}))
			e := NewOpenAICompatExecutor("fixture", &config.Config{})
			auth := &coreauth.Auth{ID: t.Name(), Provider: e.Identifier(), Attributes: map[string]string{"base_url": "https://fixture.invalid/v1"}}
			p := []byte(`{"model":"fixture","input":"hello",` + compatPersistentSettings + "}")
			ctrl := core.NewRequestBodyReleaseController(1, []byte("<released>"))
			opts := core.Options{Stream: true, SourceFormat: translator.FormatOpenAIResponse, OriginalRequest: p, Metadata: map[string]any{
				core.StreamTerminalMarkerMetadataKey: true, core.BodyReleaseControllerMetadataKey: ctrl,
			}}
			result, err := e.ExecuteStream(ctx, auth, core.Request{Model: "fixture", Payload: p}, opts)
			if err != nil {
				t.Fatal(err)
			}
			var chunks [][]byte
			var failures, markers int
			for chunk := range result.Chunks {
				switch {
				case core.IsSuccessfulStreamTerminalChunk(chunk):
					markers++
				case chunk.Err != nil:
					failures++
					if tc.wantErr == "" || !strings.Contains(chunk.Err.Error(), tc.wantErr) || strings.Contains(chunk.Err.Error(), "opaque-private-text") {
						t.Errorf("unexpected error: %v", chunk.Err)
					}
				default:
					chunks = append(chunks, chunk.Payload)
				}
			}
			if calls != 1 || !ctrl.Released() || !upstream.closed || upstream.extra || markers+failures != 1 || (failures == 1) != (tc.wantErr != "") {
				t.Fatalf("attempts=%d released=%t closed=%t extra read=%t markers=%d failures=%d", calls, ctrl.Released(), upstream.closed, upstream.extra, markers, failures)
			}
			if len(chunks) != 1+markers || string(chunks[0]) != first {
				t.Fatal("delta lost or spurious terminal received")
			}
			record := read()
			if record.Failed != (tc.wantErr != "") || record.Detail.TotalTokens != int64(5*markers) {
				t.Fatalf("incorrect settlement: failed=%t total=%d", record.Failed, record.Detail.TotalTokens)
			}
			if tc.wantKind == "response.incomplete" && (record.Execution.Status != usage.StatusIncomplete || record.Execution.IncompleteReason != usage.IncompleteDeadline) {
				t.Fatal("deadline expiry was lost during normalization")
			}
			if tc.wantKind != "" {
				data, ok := codexSSEFrameDataPayload(chunks[1])
				if !ok || !gjson.ValidBytes(data) || !strings.Contains(string(chunks[1]), "event: "+tc.wantKind+"\r\n") ||
					!strings.HasPrefix(string(chunks[1]), meta) || gjson.GetBytes(data, "type").Str != tc.wantKind ||
					gjson.GetBytes(data, "sequence_number").Int() != 2 || gjson.GetBytes(data, "response").Raw != tc.response {
					t.Fatalf("terminal data, type or SSE metadata changed: %q", chunks[1])
				}
			}
		})
	}
}
