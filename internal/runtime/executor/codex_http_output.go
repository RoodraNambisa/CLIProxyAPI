package executor

import (
	"bytes"
	"context"
	"sort"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps/codexterminal"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Output repair uses only completed items. Streams without item events do
// not need an index, and trusted SSE bypasses repair entirely.
type codexHTTPOutputItems struct {
	indexed  map[int64][]byte
	fallback [][]byte
}

func (items *codexHTTPOutputItems) collect(data []byte) {
	if items.indexed == nil {
		items.indexed = make(map[int64][]byte)
	}
	collectCodexOutputItemDone(data, items.indexed, &items.fallback)
}

func (items *codexHTTPOutputItems) patch(data []byte) []byte {
	// Avoid reparsing potentially large image outputs when there is no
	// independent item evidence to merge.
	if len(items.indexed) == 0 && len(items.fallback) == 0 {
		return data
	}
	return patchCodexCompletedOutput(data, items.indexed, items.fallback)
}

// A decoder belongs to one downstream stream. Its translator state spans
// events, while a pending completion label is valid only within one frame.
type codexStreamDecoder struct {
	items             codexHTTPOutputItems
	pendingCompletion bool
	claude            helps.ClaudeInputTokenState
	param             any
	completedReplay   []byte
}

func (d *codexStreamDecoder) discardLabelAtBoundary(line []byte) {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 || bytes.HasPrefix(trimmed, []byte("event:")) {
		d.pendingCompletion = false
	}
}

func (s *codexHTTPStream) imageLine(ctx context.Context, decoder *codexStreamDecoder, line []byte) codexStreamStep {
	// Only Responses requests with a retained image tool enter this path.
	line = helps.EnsureResponsesUsageDetails(normalizeCodexSSEPassThroughLine(line))
	terminal := false
	if data, ok := codexStreamDataPayload(line); ok {
		terminal = isCodexSuccessfulCompletion(data) || helps.IsCodexPartialResponse(data)
		switch gjson.GetBytes(data, "type").String() {
		case "response.output_item.done":
			decoder.items.collect(data)
		case "response.completed", "response.incomplete":
			publishCodexStreamUsage(s.exchange.reporter, s.exchange.output.body.Bytes(), data)
			data = decoder.items.patch(data)
			line = append([]byte("data: "), data...)
		}
		if decoder.pendingCompletion && terminal {
			label := []byte("event: " + gjson.GetBytes(data, "type").String() + "\n")
			if !s.send(ctx, cliproxyexecutor.StreamChunk{Payload: label}) {
				return codexStreamStopped
			}
		}
		decoder.pendingCompletion = false
	} else {
		decoder.discardLabelAtBoundary(line)
	}
	// The scanner can reuse its buffer as soon as this call returns.
	payload := make([]byte, 0, len(line)+2)
	payload = append(payload, line...)
	payload = append(payload, '\n')
	if terminal {
		payload = append(payload, '\n')
	}
	return s.emit(ctx, payload, terminal)
}

func (s *codexHTTPStream) translateLine(ctx context.Context, decoder *codexStreamDecoder, line, clientLine []byte) codexStreamStep {
	x := s.exchange
	var translated []byte
	terminal := false
	if raw, ok := bytes.CutPrefix(line, dataTag); ok {
		data := bytes.TrimSpace(raw)
		terminal = isCodexSuccessfulCompletion(data) || helps.IsCodexPartialResponse(data)
		if terminal {
			data = normalizeCodexCompletion(data)
		}
		switch gjson.GetBytes(data, "type").String() {
		case "response.output_item.done":
			decoder.items.collect(data)
		case "response.completed", "response.incomplete":
			if detail, ok := helps.ParseCodexUsage(data); ok {
				x.reporter.Observe(detail)
			}
			observeCodexImageToolUsage(x.reporter, x.output.body.Bytes(), data)
			data = decoder.items.patch(data)
			if isCodexSuccessfulCompletion(data) {
				helps.ObserveManagedStateCompletion(ctx, s.auth, s.baseModel, x.requestHeaders)
				decoder.completedReplay = data
			}
			translated = append([]byte("data: "), data...)
		}
		if x.output.bridge != nil && len(data) > 0 && data[0] == '{' {
			restored, err := x.output.bridge.RestoreEvent(data)
			if err != nil {
				return s.fail(ctx, err)
			}
			if restored == nil {
				return codexStreamNext
			}
			translated = append([]byte("data: "), restored...)
		}
		if decoder.pendingCompletion && terminal {
			label := []byte("event: " + gjson.GetBytes(data, "type").String())
			if !s.deliverTranslation(ctx, decoder, label, true) {
				return codexStreamStopped
			}
		}
		decoder.pendingCompletion = false
	} else {
		decoder.discardLabelAtBoundary(clientLine)
	}
	if translated == nil {
		translated = bytes.Clone(line)
	}
	translated = applyCodexIdentityExposeResponsePayload(translated, x.output.identity)
	if !s.deliverTranslation(ctx, decoder, translated, false) {
		return codexStreamStopped
	}
	if terminal {
		return codexStreamComplete
	}
	return codexStreamNext
}

func (s *codexHTTPStream) deliverTranslation(ctx context.Context, decoder *codexStreamDecoder, line []byte, label bool) bool {
	o := &s.exchange.output
	chunks := sdktranslator.TranslateStream(ctx, sdktranslator.FormatCodex, o.from, o.model, o.original.Bytes(), o.body.Bytes(), line, &decoder.param)
	chunks = decoder.claude.Apply(chunks)
	for _, payload := range chunks {
		if !label && o.from == sdktranslator.FormatOpenAIResponse {
			payload = helps.EnsureResponsesUsageDetails(payload)
			if s.frameVideo {
				payload = helps.FrameCodexVideoSSE(payload)
			}
		}
		if !s.send(ctx, cliproxyexecutor.StreamChunk{Payload: payload}) {
			return false
		}
	}
	return true
}

func codexSSEEventCompletion(line []byte) bool {
	line = bytes.TrimSpace(line)
	if !bytes.HasPrefix(line, []byte("event:")) {
		return false
	}
	kind := string(bytes.TrimSpace(line[len("event:"):]))
	return isCodexCompletionType(kind) || kind == "response.incomplete"
}

func normalizeCodexSSEPassThroughLine(line []byte) []byte {
	trimmed := bytes.TrimSpace(line)
	if !bytes.HasPrefix(trimmed, dataTag) {
		return line
	}
	data := bytes.TrimSpace(trimmed[len(dataTag):])
	if !isCodexSuccessfulCompletion(data) && !helps.IsCodexPartialResponse(data) {
		return line
	}
	return append([]byte("data: "), normalizeCodexCompletion(data)...)
}

func normalizeCodexCompletion(payload []byte) []byte {
	if helps.IsCodexPartialResponse(payload) {
		if gjson.GetBytes(payload, "type").String() != "response.incomplete" {
			if updated, err := sjson.SetBytes(payload, "type", "response.incomplete"); err == nil {
				return updated
			}
		}
		return payload
	}
	if strings.TrimSpace(gjson.GetBytes(payload, "type").String()) == "response.done" && isCodexSuccessfulCompletion(payload) {
		updated, err := sjson.SetBytes(payload, "type", "response.completed")
		if err == nil && len(updated) > 0 {
			return updated
		}
	}
	return payload
}

func isCodexSuccessfulCompletion(payload []byte) bool {
	if !isCodexCompletionType(gjson.GetBytes(payload, "type").String()) {
		return false
	}
	status := strings.ToLower(strings.TrimSpace(gjson.GetBytes(payload, "response.status").String()))
	if status != "" && status != "completed" {
		return false
	}
	return codexterminal.Inspect(payload).OK()
}

func isCodexCompletionType(eventType string) bool {
	eventType = strings.TrimSpace(eventType)
	return eventType == "response.completed" || eventType == "response.done"
}

// Streamed Codex responses may emit response.output_item.done events while leaving
// response.completed.response.output empty. Keep the stream path aligned with the
// already-patched non-stream path by reconstructing response.output from those items.
func collectCodexOutputItemDone(eventData []byte, outputItemsByIndex map[int64][]byte, outputItemsFallback *[][]byte) {
	helps.CollectCodexOutputItemDone(eventData, outputItemsByIndex, outputItemsFallback)
}

func patchCodexCompletedOutput(eventData []byte, outputItemsByIndex map[int64][]byte, outputItemsFallback [][]byte) []byte {
	outputResult := gjson.GetBytes(eventData, "response.output")
	if outputResult.IsArray() && len(outputResult.Array()) > 0 {
		return helps.HydrateCodexOutputItemIDs(eventData, outputItemsByIndex)
	}
	shouldPatchOutput := (!outputResult.Exists() || !outputResult.IsArray() || len(outputResult.Array()) == 0) && (len(outputItemsByIndex) > 0 || len(outputItemsFallback) > 0)
	if !shouldPatchOutput {
		return eventData
	}

	items := make([][]byte, 0, len(outputItemsByIndex)+len(outputItemsFallback))
	if len(outputItemsByIndex) > 0 {
		indexes := make([]int64, 0, len(outputItemsByIndex))
		for idx := range outputItemsByIndex {
			indexes = append(indexes, idx)
		}
		sort.Slice(indexes, func(i, j int) bool {
			return indexes[i] < indexes[j]
		})
		for _, idx := range indexes {
			items = append(items, outputItemsByIndex[idx])
		}
	}
	items = append(items, outputItemsFallback...)

	outputArray := []byte("[]")
	if len(items) > 0 {
		var buf bytes.Buffer
		totalLen := 2
		for _, item := range items {
			totalLen += len(item)
		}
		if len(items) > 1 {
			totalLen += len(items) - 1
		}
		buf.Grow(totalLen)
		buf.WriteByte('[')
		for i, item := range items {
			if i > 0 {
				buf.WriteByte(',')
			}
			buf.Write(item)
		}
		buf.WriteByte(']')
		outputArray = buf.Bytes()
	}

	completedDataPatched, _ := sjson.SetRawBytes(eventData, "response.output", outputArray)
	return completedDataPatched
}
