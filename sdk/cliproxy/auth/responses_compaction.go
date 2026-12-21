package auth

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const summaryPrompt = "Summarize the preceding conversation for the next turn. Include user goals, constraints, completed work, key findings, unresolved problems, and next steps. Return only the summary. Do not call tools."

type compactionError struct {
	code    int
	message string
}

func (e compactionError) Error() string      { return e.message }
func (e compactionError) StatusCode() int    { return e.code }
func (compactionError) SkipAuthResult() bool { return true }
func (compactionError) RetryOtherAuth() bool { return false }
func (compactionError) IsRequestStop() bool  { return true }

// Capsules become developer context. Only their original manager and caller
// may resume them. Initializing the key is deferred until the first use.
type responseSummaries struct {
	once sync.Once
	aead cipher.AEAD
	err  error
}

func (s *responseSummaries) cipher() (cipher.AEAD, error) {
	s.once.Do(func() { s.aead, s.err = newSummaryCipher() })
	return s.aead, s.err
}

func newSummaryCipher() (cipher.AEAD, error) {
	key := make([]byte, 32)
	rand.Read(key)
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func compactionOwner(ctx context.Context, req executor.Request, opts executor.Options) []byte {
	if scope := util.AuthenticatedSessionScope(ctx); scope != "" {
		return []byte("api:" + scope)
	}
	scope, _ := opts.Metadata[executor.CallerScopeMetadataKey].(string)
	if scope == "" {
		scope, _ = req.Metadata[executor.CallerScopeMetadataKey].(string)
	}
	return []byte("sdk:" + scope)
}

func (s *responseSummaries) expand(item gjson.Result, owner []byte) (string, error) {
	bad := compactionError{400, "Invalid or expired local compaction. Resend the complete conversation."}
	sealed := item.Get("encrypted_content").Str
	if !strings.HasPrefix(sealed, executor.LocalCompactionPrefix) {
		return "", bad
	}
	data, err := base64.RawURLEncoding.Strict().DecodeString(strings.TrimPrefix(sealed, executor.LocalCompactionPrefix))
	if err != nil {
		return "", bad
	}
	aead, err := s.cipher()
	if err != nil {
		return "", err
	}
	summary, err := aead.Open(nil, nil, data, owner)
	if err != nil {
		return "", bad
	}
	return sjson.Set(`{"type":"message","role":"developer","content":[{"type":"input_text"}]}`, "content.0.text", "Context summary from previous turns:\n"+string(summary))
}

func (s *responseSummaries) prepare(ctx context.Context, req *executor.Request, opts *executor.Options) (bool, error) {
	if opts.SourceFormat != translator.FormatOpenAIResponse || opts.Alt == "responses/compact" {
		return false, nil
	}
	route, ok := req.Metadata[resolvedAPIKeyModelInfoMetadataKey].(resolvedAPIKeyModelInfo)
	if !ok || route.info == nil || !route.info.IsCompat {
		return false, nil
	}
	switch route.info.Type {
	case "codex", "claude", "gemini", "interactions":
	default:
		return false, nil
	}
	body := req.Payload
	if !bytes.Contains(body, []byte("compact")) && !bytes.Contains(body, []byte(`\u`)) {
		return false, nil
	}
	root := gjson.Parse(unsafe.String(unsafe.SliceData(body), len(body)))
	parent := strings.TrimSpace(root.Get("previous_response_id").Str)
	if strings.HasPrefix(parent, executor.LocalCompactionResponsePrefix) {
		return false, executor.NewUpstreamWebsocketReplayRequiredError()
	}
	input := root.Get("input")
	if !input.IsArray() {
		return false, nil
	}
	items := input.Array()
	trigger := len(items) > 0 && items[len(items)-1].Get("type").Str == "compaction_trigger"
	if trigger && (parent != "" || executor.RequiredUpstreamWebsocket(ctx) || root.Get("type").Str == "response.append") {
		return false, executor.NewUpstreamWebsocketReplayRequiredError()
	}
	changed, conversation := false, false
	var retained []string
	for index, item := range items {
		raw := item.Raw
		switch item.Get("type").Str {
		case "compaction_trigger", "configuration_update", "additional_tools":
			if trigger {
				continue
			}
		case "compaction":
			if executor.IsLocalCompaction(item) {
				expanded, err := s.expand(item, compactionOwner(ctx, *req, *opts))
				if err != nil {
					return false, err
				}
				if !changed && !trigger {
					for _, previous := range items[:index] {
						retained = append(retained, previous.Raw)
					}
				}
				raw = expanded
				changed, conversation = true, true
			}
		default:
			if item.IsObject() && (item.Get("role").Str != "" || item.Get("type").Str != "") {
				conversation = true
			}
		}
		if changed || trigger {
			retained = append(retained, raw)
		}
	}
	if !trigger && !changed {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if trigger {
		if !conversation {
			return false, compactionError{400, "Local compaction requires full conversation input."}
		}
		prompt, _ := sjson.Set(`{"type":"message","role":"user","content":[{"type":"input_text"}]}`, "content.0.text", summaryPrompt)
		retained = append(retained, prompt)
	}
	updated, err := sjson.SetRawBytes(body, "input", []byte("["+strings.Join(retained, ",")+"]"))
	if err != nil {
		return false, err
	}
	if trigger {
		for _, key := range []string{"type", "event_id", "tools", "additional_tools", "tool_choice", "parallel_tool_calls", "previous_response_id", "truncation", "metadata", "text", "stream_options", "client_metadata.cpa_session_instructions"} {
			if root.Get(key).Exists() {
				updated, _ = sjson.DeleteBytes(updated, key)
			}
		}
		updated, _ = sjson.SetBytes(updated, "stream", false)
		opts.Stream = false
	}
	req.Payload = updated
	opts.OriginalRequest = updated
	return trigger, nil
}

func (s *responseSummaries) run(ctx context.Context, provider ProviderExecutor, credential *Auth, req executor.Request, opts executor.Options) (executor.Response, error) {
	if err := ctx.Err(); err != nil {
		return executor.Response{}, err
	}
	// Run exactly one normal provider call on the selected attempt. Its reporter
	// owns all usage. Never attach synthetic response IDs to a live connection.
	result, err := provider.Execute(executor.WithoutDownstreamWebsocket(ctx), credential, req, opts)
	if err != nil {
		return executor.Response{}, err
	}
	if err = ctx.Err(); err != nil {
		return executor.Response{}, err
	}
	bad := compactionError{http.StatusBadGateway, "Local compaction requires a completed text summary."}
	root := gjson.ParseBytes(result.Payload)
	if !gjson.ValidBytes(result.Payload) || root.Get("status").Str != "completed" || root.Get("error").Type != gjson.Null || root.Get("incomplete_details").Type != gjson.Null {
		return executor.Response{}, bad
	}
	var text []string
	for _, item := range root.Get("output").Array() {
		if status := item.Get("status").Str; status != "" && status != "completed" {
			return executor.Response{}, bad
		}
		switch item.Get("type").Str {
		case "reasoning":
			continue
		case "message":
			if item.Get("role").Str == "user" {
				return executor.Response{}, bad
			}
			for _, part := range item.Get("content").Array() {
				if part.Get("type").Str == "output_text" {
					text = append(text, part.Get("text").Str)
				}
			}
		default:
			return executor.Response{}, bad
		}
	}
	if len(text) == 0 {
		text = append(text, root.Get("output_text").Str)
	}
	summary := strings.TrimSpace(strings.Join(text, "\n"))
	if summary == "" {
		return executor.Response{}, bad
	}
	aead, err := s.cipher()
	if err != nil {
		return executor.Response{}, err
	}
	capsule := executor.LocalCompactionPrefix + base64.RawURLEncoding.EncodeToString(aead.Seal(nil, nil, []byte(summary), compactionOwner(ctx, req, opts)))
	payload := map[string]any{
		"id": executor.LocalCompactionResponsePrefix + uuid.NewString(), "created_at": time.Now().Unix(), "object": "response.compaction", "model": req.Model, "status": "completed",
		"output": []any{map[string]string{"type": "compaction", "id": executor.LocalCompactionItemPrefix + uuid.NewString(), "encrypted_content": capsule, "status": "completed"}},
	}
	if usage := root.Get("usage"); usage.IsObject() {
		payload["usage"] = json.RawMessage(usage.Raw)
	}
	result.Payload, err = json.Marshal(payload)
	return result, err
}

func streamCompaction(ctx context.Context, resp executor.Response, marker bool) (*executor.StreamResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	complete, _ := sjson.SetBytes(resp.Payload, "object", "response")
	progress, _ := sjson.SetBytes(complete, "status", "in_progress")
	progress, _ = sjson.SetRawBytes(progress, "output", []byte("[]"))
	progress, _ = sjson.DeleteBytes(progress, "usage")
	item := []byte(gjson.GetBytes(complete, "output.0").Raw)
	added, _ := sjson.SetBytes(item, "status", "in_progress")
	ch := make(chan executor.StreamChunk, 6)
	for i, frame := range []struct {
		kind string
		data []byte
	}{
		{"response.created", progress}, {"response.in_progress", progress}, {"response.output_item.added", added}, {"response.output_item.done", item}, {"response.completed", complete},
	} {
		fields := map[string]any{"type": frame.kind, "sequence_number": i}
		if i == 2 || i == 3 {
			fields["output_index"] = 0
			fields["item"] = json.RawMessage(frame.data)
		} else {
			fields["response"] = json.RawMessage(frame.data)
		}
		data, err := json.Marshal(fields)
		if err != nil {
			return nil, err
		}
		ch <- executor.StreamChunk{Payload: []byte("event: " + frame.kind + "\ndata: " + string(data) + "\n\n")}
	}
	if marker {
		ch <- executor.SuccessfulStreamTerminalChunk()
	}
	close(ch)
	headers := resp.Headers.Clone()
	if headers == nil {
		headers = make(http.Header)
	}
	headers.Del("Content-Length")
	headers.Set("Content-Type", "text/event-stream")
	return &executor.StreamResult{Headers: headers, Chunks: ch}, nil
}
