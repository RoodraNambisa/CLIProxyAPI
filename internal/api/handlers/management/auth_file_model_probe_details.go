package management

import (
	"bytes"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/tidwall/gjson"
)

const modelProbeDetailLimit = 128 * 1024

type modelProbeUsage struct {
	InputTokens         *int64 `json:"input_tokens,omitempty"`
	OutputTokens        *int64 `json:"output_tokens,omitempty"`
	TotalTokens         *int64 `json:"total_tokens,omitempty"`
	CachedTokens        *int64 `json:"cached_tokens,omitempty"`
	ReasoningTokens     *int64 `json:"reasoning_tokens,omitempty"`
	CacheCreationTokens *int64 `json:"cache_creation_tokens,omitempty"`
}

type modelProbeObserver struct {
	bytes       int
	finished    bool
	hasOutput   bool
	text        string
	model       string
	id          string
	reason      string
	usage       *modelProbeUsage
	raw         strings.Builder
	truncated   bool
	lines       helps.SSELineBuffer
	frame       []byte
	lineRecords bool // Native Codex/xAI Responses may omit line endings.
	tail        probeLineTail
}

type probeLineTail uint8

const (
	probeLineComplete probeLineTail = iota
	probeLineFragment
	probeNativeRecord
	probePartialData
)

func (o *modelProbeObserver) observe(payload []byte, stream bool) error {
	// Count actual response bytes before copying diagnostics or buffering a line.
	if len(payload) > 2*1024*1024-o.bytes {
		return fmt.Errorf("probe response exceeded the 2 MiB limit")
	}
	o.bytes += len(payload)
	// Only infer a missing delimiter between native fields. The newline
	// itself can arrive separately, and a JSON continuation can start with ':'.
	field := ""
	if stream && o.lineRecords {
		field = probeSSEField(payload)
	}
	needsBreak := o.tail == probeNativeRecord && field != "" || o.tail == probePartialData && field == "data:"
	if needsBreak {
		if err := o.feedLines(nil, true); err != nil {
			return err
		}
		o.tail = probeLineComplete
	}
	if o.raw.Len() < modelProbeDetailLimit && (needsBreak || stream && o.lineRecords && len(payload) == 0) {
		o.raw.WriteByte('\n')
	}
	left := modelProbeDetailLimit - o.raw.Len()
	o.raw.Write(payload[:min(len(payload), left)])
	if len(payload) > left {
		o.truncated = true
	}
	if !stream {
		return o.observeJSON(payload, false)
	}
	if len(payload) == 0 {
		if o.lineRecords {
			return o.finishStream()
		}
		return nil
	}
	// A JSON-looking chunk following "data: " is part of the SSE line.
	if o.tail == probeLineComplete && len(o.frame) == 0 {
		if gjson.ValidBytes(payload) {
			return o.observeJSON(payload, true)
		}
		if bytes.Equal(bytes.TrimSpace(payload), []byte("[DONE]")) {
			o.finished = true
			return nil
		}
	}
	switch {
	case payload[len(payload)-1] == '\n', payload[len(payload)-1] == '\r':
		o.tail = probeLineComplete
	case field == "" || bytes.ContainsAny(payload, "\r\n"):
		o.tail = probeLineFragment
	case field == "data:" && !probeDataComplete(payload):
		o.tail = probePartialData
	default:
		o.tail = probeNativeRecord
	}
	return o.feedLines(payload, false)
}

func probeSSEField(payload []byte) string {
	line := bytes.TrimLeft(payload, " \t")
	for _, prefix := range []string{"event:", "data:", ":", "id:", "retry:"} {
		if bytes.HasPrefix(line, []byte(prefix)) {
			return prefix
		}
	}
	return ""
}

func probeDataComplete(payload []byte) bool {
	part := bytes.TrimSpace(bytes.TrimLeft(payload, " \t")[len("data:"):])
	return len(part) == 0 || bytes.Equal(part, []byte("[DONE]")) || gjson.ValidBytes(part)
}

// Feed complete lines into the current event, keeping the incremental scan
// position for arbitrarily fragmented frames and split CRLF delimiters.
func (o *modelProbeObserver) feedLines(chunk []byte, endOfLine bool) error {
	var err error
	o.lines.Feed(chunk, endOfLine, func(line []byte) bool {
		if len(line) == 0 {
			err = o.flushFrame()
			return err == nil
		}
		o.frame = append(o.frame, line...)
		o.frame = append(o.frame, '\n')
		return true
	})
	return err
}

func (o *modelProbeObserver) flushFrame() error {
	if len(o.frame) == 0 {
		return nil
	}
	events := helps.ParseOpenAIStreamFrame(o.frame)
	o.frame = o.frame[:0]
	for _, event := range events {
		if event.Err != nil {
			return event.Err
		}
		if bytes.Equal(event.Data, []byte("[DONE]")) {
			o.finished = true
		} else if err := o.observeJSON(event.Data, true); err != nil {
			return err
		}
	}
	return nil
}

func (o *modelProbeObserver) finishStream() error {
	if err := o.feedLines(nil, true); err != nil {
		return err
	}
	o.tail = probeLineComplete
	return o.flushFrame()
}

func probeContentText(content gjson.Result) string {
	if content.Type == gjson.String {
		return content.Str
	}
	var result strings.Builder
	for _, part := range content.Array() {
		switch part.Get("type").String() {
		case "text", "output_text":
			result.WriteString(part.Get("text").String())
		case "refusal":
			result.WriteString(part.Get("refusal").String())
		}
	}
	return result.String()
}

func (o *modelProbeObserver) observeJSON(payload []byte, stream bool) error {
	if !gjson.ValidBytes(payload) {
		return fmt.Errorf("upstream response is not valid JSON")
	}
	event := gjson.ParseBytes(payload)
	root := event
	if root.Get("response").IsObject() {
		root = root.Get("response")
	}
	if model := root.Get("model").String(); model != "" {
		o.model = model
	}
	if id := root.Get("id").String(); id != "" {
		o.id = id
	}
	o.observeUsage(root.Get("usage"))
	kind, status := event.Get("type").String(), root.Get("status").String()
	if status != "" {
		o.reason = status
	}
	text := probeContentText(root.Get("choices.0.message.content"))
	if text == "" {
		text = root.Get("choices.0.message.refusal").String()
	}
	if stream {
		text = probeContentText(root.Get("choices.0.delta.content"))
		if kind == "response.output_text.delta" {
			text = event.Get("delta").String()
		}
	}
	if text != "" {
		o.text += text
		o.hasOutput = true
	}
	var completed strings.Builder
	for _, item := range root.Get("output").Array() {
		completed.WriteString(probeContentText(item.Get("content")))
		if item.Get("type").String() != "reasoning" {
			o.hasOutput = true
		}
	}
	// Responses completion snapshots include the deltas already received.
	if completed.Len() > 0 {
		o.text = completed.String()
		o.hasOutput = true
	}
	if len(o.text) > modelProbeDetailLimit {
		o.text = o.text[:modelProbeDetailLimit]
		o.truncated = true
	}
	if root.Get("choices.0.message.tool_calls").IsArray() || root.Get("choices.0.delta.tool_calls").IsArray() {
		o.hasOutput = true
	}
	if reason := root.Get("choices.0.finish_reason"); reason.Type == gjson.String && reason.Str != "" {
		o.reason = reason.Str
		if reason.Str != "stop" && reason.Str != "tool_calls" && reason.Str != "function_call" {
			return fmt.Errorf("upstream stopped with finish_reason=%s", reason.Str)
		}
		o.finished = true
	}
	if helps.IsJSONStreamProtocolError(payload) || status == "failed" || kind == "response.error" {
		return helps.JSONStreamProtocolError("model-probe", payload)
	}
	if status == "incomplete" || kind == "response.incomplete" {
		if reason := root.Get("incomplete_details.reason").String(); reason != "" {
			o.reason = reason
		}
		return fmt.Errorf("upstream did not complete: %s", string(payload))
	}
	if status == "completed" || kind == "response.completed" || kind == "response.done" || !stream && root.Get("choices.0.message").Exists() {
		o.finished = true
	}
	return nil
}

func (o *modelProbeObserver) observeUsage(usage gjson.Result) {
	if !usage.IsObject() {
		return
	}
	if o.usage == nil {
		o.usage = &modelProbeUsage{}
	}
	for _, entry := range []struct {
		target **int64
		paths  []string
	}{
		{&o.usage.InputTokens, []string{"input_tokens", "prompt_tokens"}},
		{&o.usage.OutputTokens, []string{"output_tokens", "completion_tokens"}},
		{&o.usage.TotalTokens, []string{"total_tokens"}},
		{&o.usage.CachedTokens, []string{"input_tokens_details.cached_tokens", "prompt_tokens_details.cached_tokens", "cache_read_input_tokens"}},
		{&o.usage.ReasoningTokens, []string{"output_tokens_details.reasoning_tokens", "completion_tokens_details.reasoning_tokens", "reasoning_tokens"}},
		{&o.usage.CacheCreationTokens, []string{"cache_creation_input_tokens", "cache_creation_tokens", "prompt_tokens_details.cache_creation_tokens"}},
	} {
		for _, path := range entry.paths {
			value := usage.Get(path)
			if value.Type != gjson.Number && value.Type != gjson.String {
				continue
			}
			count, err := strconv.ParseInt(value.String(), 10, 64)
			if err != nil || count < 0 {
				continue
			}
			*entry.target = &count
			break
		}
	}
}

func (o *modelProbeObserver) fill(result *modelProbeResult) {
	result.Response, result.ResponseBody = o.text, o.raw.String()
	result.ReturnedModel, result.ResponseID, result.FinishReason = o.model, o.id, o.reason
	result.Usage = o.usage
	if o.usage != nil && o.usage.TotalTokens == nil && o.usage.InputTokens != nil && o.usage.OutputTokens != nil {
		total := *o.usage.InputTokens + *o.usage.OutputTokens
		if total >= 0 {
			o.usage.TotalTokens = &total
		}
	}
	result.DetailsTruncated = o.truncated
}

// A shared executor can report from its streaming goroutine. Retain bounded
// diagnostic fields, including Codex State when requested, never authorization headers.
type modelProbeTrace struct {
	mu             sync.Mutex
	url            string
	body           string
	model          string
	requestID      string
	status         int
	truncated      bool
	codexState     *modelProbeStateResult
	codexCookie    *modelProbeCookieResult
	stateSent      string
	xaiDiagnostics []helps.XAITransmission
}

func (t *modelProbeTrace) xaiTransmission(value helps.XAITransmission) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.xaiDiagnostics {
		if t.xaiDiagnostics[i].ID == value.ID {
			t.xaiDiagnostics[i] = value
			return
		}
	}
	if len(t.xaiDiagnostics) < 32 {
		t.xaiDiagnostics = append(t.xaiDiagnostics, value)
	}
}

func (t *modelProbeTrace) request(url string, body []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.url = url
	t.body = string(body[:min(len(body), modelProbeDetailLimit)])
	t.truncated = len(body) > modelProbeDetailLimit
	if model := gjson.GetBytes(body, "model"); model.Type == gjson.String {
		t.model = model.Str
	}
}
func (t *modelProbeTrace) response(status int, headers http.Header) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.status = status
	t.requestID = probeRequestID(headers)
	if t.codexState != nil {
		value := headers.Get("X-Codex-Turn-State")
		if validModelProbeState(value) {
			t.codexState.State = value
			t.codexState.ReturnedLength = len(value)
			t.codexState.ReturnedDigest = modelProbeStateDigest(value)
		}
	}
}
func (t *modelProbeTrace) fill(result *modelProbeResult) {
	t.mu.Lock()
	defer t.mu.Unlock()
	result.UpstreamURL, result.UpstreamRequestBody = t.url, t.body
	result.XAIDiagnostics = append([]helps.XAITransmission(nil), t.xaiDiagnostics...)
	if t.model != "" {
		result.UpstreamModel = t.model
	}
	if t.status != 0 {
		result.StatusCode = t.status
	}
	if result.RequestID == "" {
		result.RequestID = t.requestID
	}
	result.DetailsTruncated = result.DetailsTruncated || t.truncated
	if t.codexCookie != nil {
		cookie := *t.codexCookie
		cookie.Names = append([]string(nil), cookie.Names...)
		result.CodexCookie = &cookie
	}
	if t.codexState != nil {
		state := *t.codexState
		result.CodexState = &state
	}
}
