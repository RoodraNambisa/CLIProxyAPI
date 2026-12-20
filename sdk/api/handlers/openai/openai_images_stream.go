package openai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

type imageStreamMapper struct {
	requestContext        context.Context
	nativeRequest         *coreexecutor.CodexNativeImageRequest
	operation             imageOperation
	parser                imageSSEParser
	finals                []imageResult
	finalUsage            json.RawMessage
	omitInputUsage        bool
	imageIndex            *int
	attemptIndex          *int
	onCompleted           func()
	responseFormat        string
	maxResults            int
	maxBinaryBytes        int
	completedBinaryBytes  int
	reserveResultBytes    func(int) bool
	completed             bool
	forceFlush            bool
	assistantTextSeen     bool
	projectWebImageErrors bool
	fatalErr              error
}

func (m *imageStreamMapper) writeChunk(w io.Writer, chunk []byte) {
	if m != nil && coreexecutor.ImageRequestContextError(m.requestContext, nil) != nil {
		return
	}
	if m != nil && m.nativeRequest.NativeResponse() {
		_, _ = w.Write(chunk)
		m.forceFlush = true
		return
	}
	if m == nil || m.completed {
		return
	}
	items := m.parser.Push(chunk)
	if err := m.parser.Error(); err != nil {
		m.completed = true
		m.fatalErr = err
		return
	}
	for _, item := range items {
		if len(item.comment) > 0 {
			_, _ = w.Write(item.comment)
			m.forceFlush = true
			continue
		}
		m.writePayload(w, item.payload)
	}
}

func (m *imageStreamMapper) consumeForceFlush() bool {
	if m == nil || !m.forceFlush {
		return false
	}
	m.forceFlush = false
	return true
}

func (m *imageStreamMapper) flush(w io.Writer) {
	if m != nil && coreexecutor.ImageRequestContextError(m.requestContext, nil) != nil {
		return
	}
	if m != nil && m.nativeRequest.NativeResponse() {
		// The native executor already validates terminal frames and reports
		// incomplete streams through StreamChunk.Err.
		m.completed = true
		return
	}
	if m == nil || m.completed {
		return
	}
	for _, item := range m.parser.Flush() {
		if len(item.comment) > 0 {
			_, _ = w.Write(item.comment)
			m.forceFlush = true
			continue
		}
		m.writePayload(w, item.payload)
	}
	if err := m.parser.Error(); err != nil {
		m.completed = true
		m.fatalErr = err
		return
	}
	if m.completed {
		return
	}
	if !m.completed && len(m.finals) > 0 {
		m.writeCompletedSet(w, m.finals, m.finalUsage)
		return
	}
	m.completed = true
	m.fatalErr = errors.New("upstream image stream ended without a completed response")
}

func (m *imageStreamMapper) writePayload(w io.Writer, payload []byte) {
	if m == nil || m.completed {
		return
	}
	eventType := responseEventType(payload)
	switch eventType {
	case "response.output_text.delta", "response.refusal.delta":
		if strings.TrimSpace(gjson.GetBytes(payload, "delta").String()) != "" {
			m.assistantTextSeen = true
		}
	case "response.output_text.done":
		if strings.TrimSpace(gjson.GetBytes(payload, "text").String()) != "" {
			m.assistantTextSeen = true
		}
	case "response.refusal.done":
		if strings.TrimSpace(gjson.GetBytes(payload, "refusal").String()) != "" {
			m.assistantTextSeen = true
		}
	case "response.image_generation_call.partial_image":
		event := gjson.ParseBytes(payload)
		b64 := strings.TrimSpace(event.Get("partial_image_b64").String())
		if b64 == "" {
			return
		}
		streamEvent := imageStreamEvent{
			Type:              m.operation.partialEvent,
			B64JSON:           b64,
			PartialImageIndex: imagePartialIndexFromResult(event.Get("partial_image_index")),
		}
		m.applyStreamImageFormat(&streamEvent, event.Get("output_format").String())
		m.writeSSE(w, m.operation.partialEvent, streamEvent)
	case "response.output_item.done":
		item := gjson.GetBytes(payload, "item")
		m.assistantTextSeen = m.assistantTextSeen || responseMessageHasAssistantText(item)
		result, ok := imageResultFromOutputItemResult(item)
		if !ok {
			return
		}
		m.finals = append(m.finals, result)
		m.finalUsage = mergeImageUsage(m.finalUsage, imageUsageRawFromOutputItemResult(item))
	case "response.completed":
		response := responsesImageResult(payload)
		results := imageResultsFromOutputResult(response.Get("output"))
		usage := imageUsageFromResponseResult(response)
		if len(results) > 0 {
			m.writeCompletedSet(w, results, usage)
			return
		}
		if len(m.finals) > 0 {
			m.writeCompletedSet(w, m.finals, mergeImageUsage(m.finalUsage, usage))
			return
		}
		m.completed = true
		if responsesImageCompletedSuccessfully(response) && (m.assistantTextSeen || responsesOutputHasAssistantText(response.Get("output"))) {
			m.fatalErr = executorhelps.NewOpenAIImageModerationError()
			return
		}
		m.fatalErr = errors.New("upstream did not return image output")
	}
}

func (m *imageStreamMapper) fatalError() error {
	if m == nil {
		return nil
	}
	if timeout := coreexecutor.ImageRequestContextError(m.requestContext, nil); timeout != nil {
		return timeout
	}
	return markChatGPTWebImageProcessingError(m.fatalErr, m.projectWebImageErrors)
}

func imagePartialIndexFromResult(result gjson.Result) *int {
	if !result.Exists() || result.Type == gjson.Null {
		return nil
	}
	value := int(result.Int())
	return &value
}

func (m *imageStreamMapper) writeCompletedSet(w io.Writer, results []imageResult, usage json.RawMessage) {
	if m.maxResults > 0 && len(results) > m.maxResults {
		results = results[:m.maxResults]
	}
	resultBytes, err := imageResultsBinaryBytes(results)
	if err != nil {
		m.completed = true
		m.fatalErr = err
		return
	}
	if m.maxBinaryBytes > 0 && resultBytes > m.maxBinaryBytes-m.completedBinaryBytes {
		m.completed = true
		m.fatalErr = imageResponseBudgetError(m.maxBinaryBytes)
		return
	}
	if m.reserveResultBytes != nil && !m.reserveResultBytes(resultBytes) {
		m.completed = true
		m.fatalErr = imageResponseBudgetError(m.maxBinaryBytes)
		return
	}
	m.completed = true
	m.completedBinaryBytes += resultBytes
	for i := range results {
		m.writeCompleted(w, results[i], usage)
	}
}

func (m *imageStreamMapper) writeCompleted(w io.Writer, result imageResult, usage json.RawMessage) {
	event := imageStreamEvent{
		Type:          m.operation.completedEvent,
		B64JSON:       result.B64JSON,
		RevisedPrompt: result.RevisedPrompt,
	}
	m.applyStreamImageFormat(&event, result.OutputFormat)
	if len(bytes.TrimSpace(usage)) > 0 && string(bytes.TrimSpace(usage)) != "null" {
		if m.omitInputUsage {
			usage = omitInputImageUsage(usage)
		}
		event.Usage = usage
	}
	if m.writeSSE(w, m.operation.completedEvent, event) && m.onCompleted != nil {
		m.onCompleted()
	}
}

func (m *imageStreamMapper) applyStreamImageFormat(event *imageStreamEvent, outputFormat string) {
	if event == nil || !imageResponseFormatIsURL(m.responseFormat) || strings.TrimSpace(event.B64JSON) == "" {
		return
	}
	event.URL = imageDataURL(event.B64JSON, outputFormat)
	event.B64JSON = ""
}

func (m *imageStreamMapper) writeSSE(w io.Writer, eventName string, payload imageStreamEvent) bool {
	payload.ImageIndex = m.imageIndex
	payload.AttemptIndex = m.attemptIndex
	if w == nil {
		return false
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return false
	}
	if coreexecutor.ImageRequestContextError(m.requestContext, nil) != nil {
		return false
	}
	_, err = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", eventName, string(data))
	if err != nil {
		m.fatalErr = err
		return false
	}
	return true
}

type imageSSEParser struct {
	pending         []byte
	maxPendingBytes int
	err             error
}

type imageSSEItem struct {
	comment []byte
	payload []byte
}

func (p *imageSSEParser) Push(chunk []byte) []imageSSEItem {
	if p == nil || p.err != nil || len(chunk) == 0 {
		return nil
	}
	needsLineBreak := responsesSSENeedsLineBreak(p.pending, chunk)
	maxPendingBytes := p.maxPendingBytes
	if maxPendingBytes <= 0 {
		maxPendingBytes = maxImageSSEPendingBytes
	}
	var items []imageSSEItem
	appendFrameBytes := func(data []byte) bool {
		return appendBoundedSSEFrames(&p.pending, data, maxPendingBytes, func(frame []byte) bool {
			items = append(items, extractImageSSEItems(frame)...)
			return true
		})
	}
	if needsLineBreak && !appendFrameBytes([]byte{'\n'}) {
		p.pending = nil
		p.err = fmt.Errorf("upstream image SSE frame exceeds %d bytes", maxPendingBytes)
		return nil
	}
	if !appendFrameBytes(chunk) {
		p.pending = nil
		p.err = fmt.Errorf("upstream image SSE frame exceeds %d bytes", maxPendingBytes)
		return nil
	}
	if imageSSECanEmitWithoutDelimiter(p.pending) || imageSSELooksLikeJSON(p.pending) {
		items = append(items, extractImageSSEItems(p.pending)...)
		p.pending = p.pending[:0]
	}
	return items
}

func (p *imageSSEParser) Flush() []imageSSEItem {
	if p == nil || p.err != nil {
		return nil
	}
	if len(bytes.TrimSpace(p.pending)) == 0 {
		p.pending = p.pending[:0]
		return nil
	}
	items := extractImageSSEItems(p.pending)
	p.pending = p.pending[:0]
	return items
}

func (p *imageSSEParser) Error() error {
	if p == nil {
		return nil
	}
	return p.err
}

func extractImageSSEItems(frame []byte) []imageSSEItem {
	trimmed := bytes.TrimSpace(frame)
	if len(trimmed) == 0 {
		return nil
	}
	if imageSSELooksLikeJSON(trimmed) {
		return []imageSSEItem{{payload: bytes.Clone(trimmed)}}
	}
	if handlers.SSECommentsOnly(frame) {
		return []imageSSEItem{{comment: bytes.Clone(frame)}}
	}
	var comments bytes.Buffer
	var dataLines [][]byte
	for _, line := range handlers.SplitSSELines(trimmed) {
		line = bytes.TrimSpace(line)
		if bytes.HasPrefix(line, []byte(":")) {
			comments.Write(line)
			comments.WriteByte('\n')
			continue
		}
		if !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		data := bytes.TrimSpace(line[len("data:"):])
		if len(data) == 0 || bytes.Equal(data, []byte("[DONE]")) {
			continue
		}
		dataLines = append(dataLines, data)
	}
	items := make([]imageSSEItem, 0, 2)
	if comments.Len() > 0 {
		comments.WriteByte('\n')
		items = append(items, imageSSEItem{comment: bytes.Clone(comments.Bytes())})
	}
	if len(dataLines) == 1 {
		items = append(items, imageSSEItem{payload: bytes.Clone(dataLines[0])})
	} else if len(dataLines) > 1 {
		items = append(items, imageSSEItem{payload: bytes.Join(dataLines, []byte{'\n'})})
	}
	return items
}

func imageSSECanEmitWithoutDelimiter(chunk []byte) bool {
	trimmed := bytes.TrimSpace(chunk)
	if len(trimmed) == 0 || responsesSSENeedsMoreData(trimmed) || !responsesSSEHasField(trimmed, []byte("data:")) {
		return false
	}
	return imageSSEDataLinesLookComplete(trimmed)
}

func imageSSEDataLinesLookComplete(chunk []byte) bool {
	for _, line := range handlers.SplitSSELines(chunk) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 || !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		data := bytes.TrimSpace(line[len("data:"):])
		if len(data) == 0 || bytes.Equal(data, []byte("[DONE]")) {
			continue
		}
		if !imageSSELooksLikeJSON(data) {
			return false
		}
	}
	return true
}

func imageSSELooksLikeJSON(chunk []byte) bool {
	trimmed := bytes.TrimSpace(chunk)
	return len(trimmed) > 1 && trimmed[0] == '{' && trimmed[len(trimmed)-1] == '}' && json.Valid(trimmed)
}

func responseEventType(payload []byte) string {
	return gjson.GetBytes(payload, "type").String()
}
