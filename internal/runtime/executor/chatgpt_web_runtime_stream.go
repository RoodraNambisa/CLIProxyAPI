package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func sendChatGPTWebStreamChunk(ctx context.Context, out chan<- cliproxyexecutor.StreamChunk, chunk cliproxyexecutor.StreamChunk) bool {
	if ctx == nil {
		out <- chunk
		return true
	}
	select {
	case out <- chunk:
		return true
	case <-ctx.Done():
		return false
	}
}

func (e *ChatGPTWebExecutor) streamDeferredChatGPTWebResponse(
	ctx context.Context,
	auth *cliproxyauth.Auth,
	credential *chatgptwebauth.Credential,
	prepared *chatGPTWebPreparedRequest,
	client *chatgptwebauth.Client,
	reporter *helps.UsageReporter,
	headers http.Header,
	passthroughState *cliproxyexecutor.ImageGenerationStreamPassthroughState,
	enablePassthrough bool,
	cleanup func(),
	work func() ([]byte, error),
) *cliproxyexecutor.StreamResult {
	var cleanupOnce sync.Once
	finishCleanup := func() {
		cleanupOnce.Do(func() {
			if cleanup != nil {
				cleanup()
			}
		})
	}
	out := make(chan cliproxyexecutor.StreamChunk)
	if prepared.requestUsageOutcome != nil {
		prepared.requestUsageOutcome.AcceptStreamAttempt(cliproxyexecutor.RequestUsageAttemptFromContext(ctx))
	}
	go func() {
		defer close(out)
		defer prepared.discardUsageProjection()
		if !sendChatGPTWebStreamChunk(ctx, out, cliproxyexecutor.BootstrapCommitStreamChunk()) {
			publishChatGPTWebStreamFailure(ctx, reporter, prepared.executionDiagnostics, chatGPTWebStreamDeliveryError(ctx))
			e.finishChatGPTWebRuntimeClient(ctx, auth, credential, client)
			finishCleanup()
			return
		}
		var cleanupParts atomic.Int32
		cleanupParts.Store(2)
		finishCleanupPart := func() {
			if cleanupParts.Add(-1) == 0 {
				finishCleanup()
			}
		}
		defer finishCleanupPart()
		type deferredResult struct {
			completed []byte
			err       error
		}
		resultCh := make(chan deferredResult, 1)
		go func() {
			defer e.finishChatGPTWebRuntimeClient(ctx, auth, credential, client)
			defer finishCleanupPart()
			completed, err := work()
			resultCh <- deferredResult{completed: completed, err: err}
		}()

		initialWait := e.streamInitialWait
		if initialWait < 0 {
			initialWait = 0
		}
		initialTimer := time.NewTimer(initialWait)
		defer initialTimer.Stop()
		var heartbeatTicker *time.Ticker
		var heartbeat <-chan time.Time
		var contextDone <-chan struct{}
		if ctx != nil {
			contextDone = ctx.Done()
		}
		defer func() {
			if heartbeatTicker != nil {
				heartbeatTicker.Stop()
			}
		}()

		var completed []byte
		sendPayload := func(payload []byte) bool {
			if enablePassthrough && passthroughState != nil && chatGPTWebStreamHasSemanticPayload(payload) {
				passthroughState.SetEnabled(true)
			}
			payload = chatGPTWebTrustedSSEFrame(payload, prepared.trustUpstreamSSE)
			return sendChatGPTWebStreamChunk(ctx, out, cliproxyexecutor.StreamChunk{Payload: payload})
		}
		sendHeartbeat := func() bool {
			payload := chatGPTWebDeferredHeartbeat(prepared, "", 0)
			return sendChatGPTWebStreamChunk(ctx, out, cliproxyexecutor.StreamChunk{Payload: payload})
		}
		for completed == nil {
			select {
			case result := <-resultCh:
				if result.err != nil {
					result.err = e.handleChatGPTWebRuntimeLifecycleError(ctx, auth, result.err)
					logChatGPTWebSafeDiagnostic(ctx, auth, result.err)
					publishChatGPTWebStreamFailure(ctx, reporter, prepared.executionDiagnostics, result.err)
					_ = sendChatGPTWebStreamChunk(ctx, out, cliproxyexecutor.StreamChunk{Err: result.err})
					return
				}
				if len(result.completed) == 0 {
					errEmpty := errors.New("chatgpt web deferred stream completed without a response")
					publishChatGPTWebStreamFailure(ctx, reporter, prepared.executionDiagnostics, errEmpty)
					_ = sendChatGPTWebStreamChunk(ctx, out, cliproxyexecutor.StreamChunk{Err: errEmpty})
					return
				}
				completed = result.completed
			case <-initialTimer.C:
				if !sendHeartbeat() {
					publishChatGPTWebStreamFailure(ctx, reporter, prepared.executionDiagnostics, chatGPTWebStreamDeliveryError(ctx))
					return
				}
				if e.streamHeartbeat > 0 {
					heartbeatTicker = time.NewTicker(e.streamHeartbeat)
					heartbeat = heartbeatTicker.C
				}
			case <-heartbeat:
				if !sendHeartbeat() {
					publishChatGPTWebStreamFailure(ctx, reporter, prepared.executionDiagnostics, chatGPTWebStreamDeliveryError(ctx))
					return
				}
			case <-contextDone:
				publishChatGPTWebStreamFailure(ctx, reporter, prepared.executionDiagnostics, chatGPTWebStreamDeliveryError(ctx))
				return
			}
		}

		var param any
		response := gjson.GetBytes(completed, "response")
		responseID := response.Get("id").String()
		model := response.Get("model").String()
		if model == "" {
			model = prepared.routeModel
		}
		emitEvent := func(event []byte) bool {
			chunks := sdktranslator.TranslateStream(ctx, sdktranslator.FormatCodex, prepared.responseFormat, prepared.routeModel,
				prepared.originalPayload, prepared.canonicalBody, append([]byte("data: "), event...), &param)
			for _, chunk := range chunks {
				if !sendPayload(chunk) {
					return false
				}
			}
			return true
		}
		if !emitChatGPTWebEventsFromCompleted(responseID, model, response, emitEvent) {
			publishChatGPTWebStreamFailure(ctx, reporter, prepared.executionDiagnostics, chatGPTWebStreamDeliveryError(ctx))
			return
		}
		publishChatGPTWebTerminalUsage(ctx, reporter, prepared, completed)
		if prepared.terminalMarker {
			_ = sendChatGPTWebStreamChunk(ctx, out, cliproxyexecutor.SuccessfulStreamTerminalChunk())
		}
	}()
	return &cliproxyexecutor.StreamResult{Headers: headers, Chunks: out}
}

func chatGPTWebTrustedSSEFrame(payload []byte, enabled bool) []byte {
	if !enabled || len(payload) == 0 || bytes.HasSuffix(payload, []byte("\n\n")) || bytes.HasSuffix(payload, []byte("\r\n\r\n")) {
		return payload
	}
	framed := make([]byte, 0, len(payload)+2)
	framed = append(framed, payload...)
	if bytes.HasSuffix(payload, []byte{'\n'}) {
		return append(framed, '\n')
	}
	return append(framed, '\n', '\n')
}

func chatGPTWebStreamHasSemanticPayload(payload []byte) bool {
	for _, line := range bytes.Split(payload, []byte{'\n'}) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 || line[0] == ':' {
			continue
		}
		return true
	}
	return false
}

func chatGPTWebDeferredHeartbeat(prepared *chatGPTWebPreparedRequest, responseID string, createdAt int64) []byte {
	_ = prepared
	_ = responseID
	_ = createdAt
	return []byte(": chatgpt-web upstream pending\n\n")
}

func buildChatGPTWebCompletedEvent(model string, result chatGPTWebTextResult) []byte {
	responseID := "resp_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	messageID := "msg_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	output := make([]any, 0, 2)
	if result.Search {
		searchItem := map[string]any{
			"type":   "web_search_call",
			"id":     "ws_" + strings.ReplaceAll(uuid.NewString(), "-", ""),
			"status": "completed",
			"action": chatGPTWebSearchAction(result.Query, result.Sources),
		}
		output = append(output, searchItem)
	}
	output = append(output, map[string]any{
		"type":   "message",
		"id":     messageID,
		"role":   "assistant",
		"status": "completed",
		"content": []any{map[string]any{
			"type":        "output_text",
			"text":        result.Text,
			"annotations": chatGPTWebSourceAnnotations(result.Text, result.Sources),
		}},
	})
	return marshalChatGPTWebEvent(map[string]any{
		"type": "response.completed",
		"response": map[string]any{
			"id":         responseID,
			"object":     "response",
			"created_at": time.Now().Unix(),
			"status":     "completed",
			"model":      model,
			"output":     output,
			"usage":      chatGPTWebUsageOrZero(result.Usage),
		},
	})
}

func buildChatGPTWebCreatedEvent(responseID, model string) []byte {
	return marshalChatGPTWebEvent(map[string]any{
		"type": "response.created",
		"response": map[string]any{
			"id":         responseID,
			"object":     "response",
			"created_at": time.Now().Unix(),
			"status":     "in_progress",
			"model":      model,
			"output":     []any{},
		},
	})
}

func buildChatGPTWebInProgressEvent(responseID, model string) []byte {
	return marshalChatGPTWebEvent(map[string]any{
		"type": "response.in_progress",
		"response": map[string]any{
			"id":         responseID,
			"object":     "response",
			"created_at": time.Now().Unix(),
			"status":     "in_progress",
			"model":      model,
			"output":     []any{},
		},
	})
}

func buildChatGPTWebMessageAddedEvents(responseID, messageID string, outputIndex int) [][]byte {
	return [][]byte{
		marshalChatGPTWebEvent(map[string]any{
			"type":         "response.output_item.added",
			"response_id":  responseID,
			"output_index": outputIndex,
			"item": map[string]any{
				"type": "message", "id": messageID, "role": "assistant", "status": "in_progress", "content": []any{},
			},
		}),
		marshalChatGPTWebEvent(map[string]any{
			"type":          "response.content_part.added",
			"response_id":   responseID,
			"item_id":       messageID,
			"output_index":  outputIndex,
			"content_index": 0,
			"part": map[string]any{
				"type": "output_text", "text": "", "annotations": []any{},
			},
		}),
	}
}

func buildChatGPTWebTextDeltaEvent(responseID, messageID string, outputIndex int, delta string) []byte {
	return marshalChatGPTWebEvent(map[string]any{
		"type":          "response.output_text.delta",
		"response_id":   responseID,
		"item_id":       messageID,
		"output_index":  outputIndex,
		"content_index": 0,
		"delta":         delta,
	})
}

func buildChatGPTWebMessageTerminalEvents(responseID, messageID string, outputIndex int, text string, annotations []any) [][]byte {
	message := map[string]any{
		"type":   "message",
		"id":     messageID,
		"role":   "assistant",
		"status": "completed",
		"content": []any{map[string]any{
			"type":        "output_text",
			"text":        text,
			"annotations": annotations,
		}},
	}
	return [][]byte{
		marshalChatGPTWebEvent(map[string]any{
			"type": "response.output_text.done", "response_id": responseID, "item_id": messageID,
			"output_index": outputIndex, "content_index": 0, "text": text,
		}),
		marshalChatGPTWebEvent(map[string]any{
			"type": "response.content_part.done", "response_id": responseID, "item_id": messageID,
			"output_index": outputIndex, "content_index": 0,
			"part": map[string]any{"type": "output_text", "text": text, "annotations": annotations},
		}),
		marshalChatGPTWebEvent(map[string]any{
			"type": "response.output_item.done", "response_id": responseID, "output_index": outputIndex, "item": message,
		}),
	}
}

func buildChatGPTWebTerminalEvents(responseID, messageID, model, text string, sources []chatGPTWebSearchSource, query string, search bool, usage map[string]any) [][]byte {
	annotations := chatGPTWebSourceAnnotations(text, sources)
	events := buildChatGPTWebMessageTerminalEvents(responseID, messageID, 0, text, annotations)
	message := map[string]any{
		"type":   "message",
		"id":     messageID,
		"role":   "assistant",
		"status": "completed",
		"content": []any{map[string]any{
			"type":        "output_text",
			"text":        text,
			"annotations": annotations,
		}},
	}
	output := []any{message}
	if search {
		output = append([]any{map[string]any{
			"type": "web_search_call", "id": "ws_" + strings.ReplaceAll(uuid.NewString(), "-", ""), "status": "completed",
			"action": chatGPTWebSearchAction(query, sources),
		}}, output...)
	}
	events = append(events, marshalChatGPTWebEvent(map[string]any{
		"type": "response.completed",
		"response": map[string]any{
			"id": responseID, "object": "response", "created_at": time.Now().Unix(), "status": "completed",
			"model": model, "output": output, "usage": chatGPTWebUsageOrZero(usage),
		},
	}))
	return events
}

func chatGPTWebUsageOrZero(usage map[string]any) map[string]any {
	if usage != nil {
		return usage
	}
	return map[string]any{
		"input_tokens":  0,
		"output_tokens": 0,
		"total_tokens":  0,
		"input_tokens_details": map[string]any{
			"cached_tokens": 0,
			"text_tokens":   0,
			"image_tokens":  0,
		},
		"output_tokens_details": map[string]any{
			"reasoning_tokens": 0,
			"text_tokens":      0,
			"image_tokens":     0,
		},
	}
}

func chatGPTWebSearchAction(query string, sources []chatGPTWebSearchSource) map[string]any {
	actionSources := make([]any, 0, len(sources))
	for _, source := range sources {
		if sourceURL := strings.TrimSpace(source.URL); sourceURL != "" {
			actionSources = append(actionSources, map[string]any{"type": "url", "url": sourceURL})
		}
	}
	action := map[string]any{
		"type":    "search",
		"sources": actionSources,
	}
	if query = strings.TrimSpace(query); query != "" {
		action["query"] = query
		action["queries"] = []string{query}
	}
	return action
}

func buildChatGPTWebGenericOutputAddedEvent(responseID string, outputIndex int, item gjson.Result) []byte {
	var added map[string]any
	if item.Get("type").String() == "image_generation_call" {
		added = map[string]any{
			"type": item.Get("type").String(),
			"id":   item.Get("id").String(),
		}
	} else if err := json.Unmarshal([]byte(item.Raw), &added); err != nil {
		added = map[string]any{"type": item.Get("type").String()}
	}
	added["status"] = "in_progress"
	return marshalChatGPTWebEvent(map[string]any{
		"type":         "response.output_item.added",
		"response_id":  responseID,
		"output_index": outputIndex,
		"item":         added,
	})
}

func emitChatGPTWebEventsFromCompleted(responseID, model string, response gjson.Result, emit func([]byte) bool) bool {
	if emit == nil {
		return false
	}
	sequencer := &chatGPTWebEventSequencer{}
	emitNext := func(event []byte) bool {
		return emit(sequencer.Next(event))
	}
	if !emitNext(buildChatGPTWebCreatedEvent(responseID, model)) ||
		!emitNext(buildChatGPTWebInProgressEvent(responseID, model)) {
		return false
	}
	for outputIndex, item := range response.Get("output").Array() {
		itemID := item.Get("id").String()
		if item.Get("type").String() == "message" {
			for _, event := range buildChatGPTWebMessageAddedEvents(responseID, itemID, outputIndex) {
				if !emitNext(event) {
					return false
				}
			}
			text := item.Get("content.0.text").String()
			if text != "" && !emitNext(buildChatGPTWebTextDeltaEvent(responseID, itemID, outputIndex, text)) {
				return false
			}
			annotations := make([]any, 0)
			for _, annotation := range item.Get("content.0.annotations").Array() {
				annotations = append(annotations, json.RawMessage(annotation.Raw))
			}
			for _, event := range buildChatGPTWebMessageTerminalEvents(responseID, itemID, outputIndex, text, annotations) {
				if !emitNext(event) {
					return false
				}
			}
			continue
		}
		if !emitNext(buildChatGPTWebGenericOutputAddedEvent(responseID, outputIndex, item)) ||
			!emitNext(marshalChatGPTWebEvent(map[string]any{
				"type": "response.output_item.done", "response_id": responseID, "output_index": outputIndex,
				"item": json.RawMessage(item.Raw),
			})) {
			return false
		}
	}
	return emitNext(marshalChatGPTWebEvent(map[string]any{
		"type": "response.completed", "response": json.RawMessage(response.Raw),
	}))
}

type chatGPTWebEventSequencer struct {
	next int64
}

func (sequencer *chatGPTWebEventSequencer) Next(event []byte) []byte {
	if sequencer == nil {
		return event
	}
	sequence := sequencer.next
	sequencer.next++
	withSequence, err := sjson.SetBytes(event, "sequence_number", sequence)
	if err != nil {
		return event
	}
	return withSequence
}

func chatGPTWebSourceAnnotations(text string, sources []chatGPTWebSearchSource) []any {
	annotations := make([]any, 0, len(sources))
	sourceSection := strings.LastIndex(text, "\n\nSources:")
	searchOffset := 0
	if sourceSection >= 0 {
		searchOffset = sourceSection
	}
	for _, source := range sources {
		sourceURL := strings.TrimSpace(source.URL)
		if sourceURL == "" || searchOffset >= len(text) {
			continue
		}
		relativeIndex := strings.Index(text[searchOffset:], sourceURL)
		if relativeIndex < 0 {
			continue
		}
		startByte := searchOffset + relativeIndex
		endByte := startByte + len(sourceURL)
		annotations = append(annotations, map[string]any{
			"type":        "url_citation",
			"url":         sourceURL,
			"title":       source.Title,
			"start_index": utf8.RuneCountInString(text[:startByte]),
			"end_index":   utf8.RuneCountInString(text[:endByte]),
		})
		searchOffset = endByte
	}
	return annotations
}

func marshalChatGPTWebEvent(value any) []byte {
	payload, _ := json.Marshal(value)
	return payload
}

func chatGPTWebAnyString(value any) string {
	if value == nil {
		return ""
	}
	text := strings.TrimSpace(fmt.Sprint(value))
	if text == "<nil>" {
		return ""
	}
	return text
}
