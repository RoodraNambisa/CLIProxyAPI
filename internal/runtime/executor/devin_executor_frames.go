package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"strings"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/jsondoc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/sjson"
)

// devinFrameReader owns the response metadata shared by both executor paths.
// Data belongs to the caller for one iteration. In particular, dimension group
// slices can point into a large decompressed frame and must not be retained.
type devinFrameReader struct {
	body          io.Reader
	count         int
	stopReason    uint64
	usage         *helps.DevinUsage
	signature     strings.Builder
	signatureType string

	readErr       error
	trailerStatus int
	trailerErr    error
}

// A successfully decoded trailer counts as a frame, even when it carries an
// upstream error. A read failure (including bare EOF) never counts as EOS.
func (r *devinFrameReader) next() (helps.DevinFrameResult, bool) {
	for {
		frame, err := helps.ReadDevinStreamFrame(r.body)
		if err != nil {
			r.readErr = err
			return helps.DevinFrameResult{}, false
		}
		r.count++
		if frame.End {
			r.trailerStatus, r.trailerErr = frame.TrailerStatus, frame.TrailerError
			return helps.DevinFrameResult{}, false
		}
		data := &frame.Data
		if data.StopReason != 0 {
			r.stopReason = data.StopReason
		}
		if data.Usage != nil {
			r.mergeUsage(data.Usage)
		}
		if len(data.ResponseDimensionGroups) > 0 {
			r.fillMissingUsage(data.ResponseDimensionGroups)
		}
		if len(data.DeltaSignature) > 0 {
			r.signature.Write(data.DeltaSignature)
		}
		if data.DeltaSignatureType != "" {
			r.signatureType = data.DeltaSignatureType
		}
		// Consume metadata-only frames here. A signature type can arrive on
		// its own and still needs to reach the streaming step collector.
		if data.ContentText != "" || data.ThinkingText != "" || len(data.ToolCallDeltas) > 0 ||
			len(data.DeltaSignature) > 0 || data.DeltaSignatureType != "" || len(data.UnknownFieldNumbers) > 0 {
			return frame.Data, true
		}
	}
}

// Field 7 carries snapshots, not increments. Keep the initial status code
// and replace only the counters and metadata supplied by later frames.
func (r *devinFrameReader) mergeUsage(update *helps.DevinUsage) {
	if r.usage == nil {
		r.usage = update
		return
	}
	u := r.usage
	if update.PromptTokens > 0 {
		u.PromptTokens = update.PromptTokens
	}
	if update.CompletionTokens > 0 {
		u.CompletionTokens = update.CompletionTokens
	}
	if update.CachedTokens > 0 {
		u.CachedTokens = update.CachedTokens
	}
	if update.CacheWriteTokens > 0 {
		u.CacheWriteTokens = update.CacheWriteTokens
	}
	if update.RequestID != "" {
		u.RequestID = update.RequestID
	}
	if update.ModelName != "" {
		u.ModelName = update.ModelName
	}
	if len(update.Headers) > 0 {
		if u.Headers == nil {
			u.Headers = make(map[string]string, len(update.Headers))
		}
		maps.Copy(u.Headers, update.Headers)
	}
}

// Field 28 is a fallback only for fields that are still zero.
func (r *devinFrameReader) fillMissingUsage(groups [][]byte) {
	u := r.usage
	if u != nil && u.PromptTokens != 0 && u.CompletionTokens != 0 && u.CachedTokens != 0 {
		return
	}
	input, output, cached, ok := helps.ParseDevinResponseDimensionGroups(groups...)
	if !ok {
		return
	}
	if u == nil {
		u = &helps.DevinUsage{}
		r.usage = u
	}
	if u.PromptTokens == 0 {
		u.PromptTokens = input
	}
	if u.CompletionTokens == 0 {
		u.CompletionTokens = output
	}
	if u.CachedTokens == 0 {
		u.CachedTokens = cached
	}
}

func (r *devinFrameReader) summary(status, content, thinking string) *helps.DevinUpstreamResponseLog {
	return &helps.DevinUpstreamResponseLog{
		Status:        status,
		FramesCount:   r.count,
		Content:       content,
		Thinking:      thinking,
		Signature:     r.signature.String(),
		SignatureType: r.signatureType,
		Usage:         r.usage,
	}
}

// A pre-output drop can be retried. Once the executor has emitted output
// or the upstream reports generated tokens, replay could duplicate it.
func (r *devinFrameReader) readFailure(hasOutput bool, eofMessage string) error {
	cause := r.readErr
	message := eofMessage
	if errors.Is(cause, io.EOF) {
		cause = nil
	} else {
		message = fmt.Sprintf("devin upstream stream read error: %v", cause)
	}
	if !hasOutput && (r.usage == nil || r.usage.CompletionTokens == 0) {
		return newDevinTransientStreamError(message, cause)
	}
	return newDevinTruncatedStreamError(message, cause)
}

// Both interaction envelopes start with completed status and zero token counts.
func (r *devinFrameReader) writeCompletion(doc *jsondoc.Doc, prefix string) {
	switch r.stopReason {
	case 1, 3:
		_ = doc.Set(prefix+"status", "incomplete")
		_ = doc.Set(prefix+"finish_reason", "length")
	case 11:
		_ = doc.Set(prefix+"status", "incomplete")
		_ = doc.Set(prefix+"finish_reason", "content_filter")
	}
	if u := r.usage; u != nil {
		input := u.TotalInputTokens()
		_ = doc.Set(prefix+"usage.total_input_tokens", input)
		_ = doc.Set(prefix+"usage.total_output_tokens", u.CompletionTokens)
		_ = doc.Set(prefix+"usage.total_cached_tokens", u.CachedTokens)
		if u.CacheWriteTokens > 0 {
			_ = doc.Set(prefix+"usage.cache_write_tokens", u.CacheWriteTokens)
		}
		_ = doc.Set(prefix+"usage.total_tokens", input+u.CompletionTokens)
	}
}

// The synchronous executor keeps raw call IDs for the log and encodes them
// only when rendering interaction steps. Text is joined once for both views.
type devinInteraction struct {
	text, thinking  []string
	beforeToolBytes int
	tools           []*devinToolBuilder
	byID            map[string]int
	lastTool        int
	diagnostics     *helps.DevinApplyPatchDiagnostics
	unknown         []int
	seenUnknown     map[int]bool
}

type devinToolBuilder struct {
	id, name        string
	args            strings.Builder
	legacy, hasJSON bool
}

func consumeDevinFramesToInteractionsForAuth(body io.Reader, model, chatModelUID string, auth *cliproxyauth.Auth, original ...[]byte) ([]byte, *helps.DevinUpstreamResponseLog, error) {
	interactionID := fmt.Sprintf("interaction_%s", uuid.New().String()[:12])
	var response devinInteraction
	if len(original) > 0 {
		response.diagnostics = helps.NewDevinApplyPatchDiagnostics(original[0])
	}
	frames := devinFrameReader{body: body}
	for {
		data, ok := frames.next()
		if !ok {
			break
		}
		response.collect(&data)
	}

	// A partial bare patch is never recoverable after a failed stream.
	var patchErr error
	if frames.readErr == nil && frames.trailerErr == nil && len(original) > 0 {
		patchErr = response.recoverPatches(original[0])
	}
	summary := frames.summary("completed", strings.Join(response.text, ""), strings.Join(response.thinking, ""))
	summary.UnknownFields = response.unknown
	summary.ApplyPatchDiagnostics = response.diagnostics
	summary.ToolCalls = response.toolCalls()
	generated := summary.Content != "" || summary.Thinking != "" || summary.Signature != "" || len(summary.ToolCalls) > 0
	switch {
	case frames.readErr != nil:
		if errors.Is(frames.readErr, io.EOF) {
			summary.Status = "premature_eof_before_eos"
		} else {
			summary.Status = fmt.Sprintf("read_error: %v", frames.readErr)
			if errors.Is(frames.readErr, context.Canceled) || errors.Is(frames.readErr, context.DeadlineExceeded) {
				return nil, summary, frames.readErr
			}
		}
		return nil, summary, frames.readFailure(generated, "devin upstream stream terminated prematurely before EOS trailer")
	case frames.trailerErr != nil:
		code, message := frames.trailerStatus, frames.trailerErr.Error()
		summary.Status = fmt.Sprintf("trailer_error(%d): %s", code, message)
		return nil, summary, devinTrailerStatusError(code, message, auth)
	case patchErr != nil:
		summary.Status = "legacy_invalid_json_str"
		return nil, summary, patchErr
	case isDevinEmptyCompletion(generated, frames.stopReason, frames.usage):
		summary.Status = "empty_completion"
		summary.SignatureType, summary.ToolCalls = "", nil
		return nil, summary, newDevinEmptyCompletionError()
	}

	doc := jsondoc.NewDocString(`{"id":"","model":"","status":"completed","steps":[],"usage":{"total_input_tokens":0,"total_output_tokens":0,"total_cached_tokens":0}}`)
	_ = doc.Set("id", interactionID)
	_ = doc.Set("model", model)
	frames.writeCompletion(doc, "")
	response.writeSteps(doc, summary)
	return doc.Bytes(), summary, nil
}

func (response *devinInteraction) collect(frame *helps.DevinFrameResult) {
	for _, field := range frame.UnknownFieldNumbers {
		if response.seenUnknown == nil {
			response.seenUnknown = make(map[int]bool)
		}
		if !response.seenUnknown[field] {
			response.seenUnknown[field] = true
			response.unknown = append(response.unknown, field)
		}
	}
	if frame.ThinkingText != "" {
		response.thinking = append(response.thinking, frame.ThinkingText)
	}
	// A tool and text in the same frame put the text after the tool.
	for i := range frame.ToolCallDeltas {
		response.collectTool(&frame.ToolCallDeltas[i])
	}
	if frame.ContentText != "" {
		if len(response.tools) == 0 {
			response.beforeToolBytes += len(frame.ContentText)
		}
		response.text = append(response.text, frame.ContentText)
	}
}

func (response *devinInteraction) collectTool(delta *helps.DevinToolCallDelta) {
	var index int
	var found bool
	if delta.ID != "" {
		index, found = response.byID[delta.ID]
	} else if len(response.tools) > 0 {
		index, found = response.lastTool, true
	}
	if !found {
		if len(response.tools) >= maxDevinToolCalls {
			log.Warnf("devin executor: total tool calls exceeded max %d, dropping", maxDevinToolCalls)
			return
		}
		index = len(response.tools)
		response.tools = append(response.tools, &devinToolBuilder{id: delta.ID})
		if delta.ID != "" {
			if response.byID == nil {
				response.byID = make(map[string]int)
			}
			response.byID[delta.ID] = index
		}
	}
	response.lastTool = index
	builder := response.tools[index]
	if delta.Name != "" {
		builder.name = delta.Name
	}
	if response.diagnostics != nil {
		observed := *delta
		observed.Name = builder.name
		response.diagnostics.Observe(index, observed)
	}
	builder.hasJSON = builder.hasJSON || delta.Arguments != ""
	builder.legacy = builder.legacy || delta.InvalidJSONStr != ""
	if delta.Arguments != "" {
		builder.args.WriteString(delta.Arguments)
	} else if delta.InvalidJSONStr != "" {
		builder.args.WriteString(delta.InvalidJSONStr)
	}
}

func (response *devinInteraction) recoverPatches(original []byte) error {
	for i, tool := range response.tools {
		if !tool.legacy || !helps.IsDevinPatchTool(original, tool.name) {
			continue
		}
		if !tool.hasJSON {
			if wrapped, ok := helps.RecoverDevinBareApplyPatch(tool.args.String()); ok {
				response.diagnostics.MarkRecovered(i)
				tool.args.Reset()
				tool.args.WriteString(wrapped)
				tool.legacy = false
				continue
			}
		}
		return devinApplyPatchStatusError(response.diagnostics.Render(nil, "legacy_invalid_json_str"))
	}
	return nil
}

func (response *devinInteraction) toolCalls() []helps.DevinToolCall {
	if len(response.tools) == 0 {
		return nil
	}
	calls := make([]helps.DevinToolCall, 0, len(response.tools))
	for _, tool := range response.tools {
		if tool.id == "" && tool.name == "" && tool.args.Len() == 0 {
			continue
		}
		calls = append(calls, helps.DevinToolCall{ID: tool.id, Name: tool.name, Arguments: tool.args.String()})
	}
	return calls
}

func (response *devinInteraction) writeSteps(doc *jsondoc.Doc, summary *helps.DevinUpstreamResponseLog) {
	const callTemplate = `{"type":"function_call","name":"","id":"","call_id":"","arguments":{}}`
	var steps bytes.Buffer
	if len(summary.ToolCalls) > 1 {
		// Reserve the known call envelope and payload sizes up front. Escaped
		// names and encoded IDs may still expand when rendered.
		size := len(summary.Content) + len(summary.Thinking) + 2
		for _, call := range summary.ToolCalls {
			size += len(callTemplate) + len(call.Name) + 2*len(call.ID) + len(call.Arguments) + 1
		}
		steps.Grow(size)
	}
	appendStep := func(step []byte) {
		if steps.Len() == 0 {
			steps.WriteByte('[')
		} else {
			steps.WriteByte(',')
		}
		steps.Write(step)
	}
	appendText := func(text string) {
		if text == "" {
			return
		}
		step, _ := sjson.SetBytes([]byte(`{"type":"model_output","content":[{"type":"text","text":""}]}`), "content.0.text", text)
		appendStep(step)
	}
	if summary.Thinking != "" || summary.Signature != "" {
		thought := jsondoc.NewDocString(`{"type":"thought","content":[{"type":"text","text":""}]}`)
		if summary.Thinking != "" {
			_ = thought.Set("content.0.text", summary.Thinking)
		} else {
			_ = thought.Delete("content")
		}
		if summary.Signature != "" {
			_ = thought.Set("signature", summary.Signature)
			_ = thought.Set("thought_signature", summary.Signature)
			if summary.SignatureType != "" {
				_ = thought.Set("signature_type", summary.SignatureType)
			}
		}
		appendStep(thought.Bytes())
	}
	appendText(summary.Content[:response.beforeToolBytes])
	for _, call := range summary.ToolCalls {
		id := helps.EncodeDevinToolCallID(call.ID)
		fn := jsondoc.NewDocString(callTemplate)
		_ = fn.Set("name", call.Name)
		_ = fn.Set("id", id)
		_ = fn.Set("call_id", id)
		if call.Arguments != "" {
			if args := []byte(call.Arguments); json.Valid(args) {
				_ = fn.SetRawBytes("arguments", args)
			} else {
				_ = setDevinStringWithoutHTMLEscapeDoc(fn, "arguments", call.Arguments)
			}
		}
		appendStep(fn.Bytes())
	}
	appendText(summary.Content[response.beforeToolBytes:])
	if steps.Len() > 0 {
		steps.WriteByte(']')
		_ = doc.SetRawBytes("steps", steps.Bytes())
	}
}
