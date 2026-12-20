package executor

import (
	"bytes"
	"context"
	"net/http"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot/jsondoc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func (e *CopilotExecutor) copilotStream(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, prepared copilotPreparedRequest, resp *http.Response, reporter *helps.UsageReporter, out chan<- cliproxyexecutor.StreamChunk) {
	defer close(out)
	defer closeCopilotResponse(resp.Body)
	scanner := helps.NewCopilotScanner(resp.Body, 16<<20)
	from, to := prepared.route.Format, cliproxyexecutor.ResponseFormatOrSource(opts)
	nativeSSE := from == to && from != sdktranslator.FormatOpenAI
	var functionIDs helps.CopilotFunctionItemIDs
	rebuildIDs := prepared.rebuildsFunctionItemIDs(to)
	var usage helps.StreamUsageBuffer
	translationOriginal := prepared.original
	if from == sdktranslator.FormatOpenAI && to == sdktranslator.FormatClaude && gjson.GetBytes(translationOriginal, "stream").Type != gjson.True {
		// ExecuteStream determines the response mode even if the caller reused a non-streaming body.
		// Set the hint only on the response translator's view of the request.
		doc := jsondoc.NewDoc(translationOriginal)
		_ = doc.Set("stream", true)
		translationOriginal = doc.Bytes()
	}
	codec := copilotStreamCodec{prepared: &prepared, from: from, to: to, model: req.Model, original: translationOriginal, nativeSSE: nativeSSE, router: e.auto}
	if prepared.messagesCapture != nil {
		codec.signedBlocks = &helps.ClaudeContentStream{}
	}
	if prepared.responsesCapture != nil && to == sdktranslator.FormatClaude {
		codec.visibleClaude = &helps.ClaudeContentStream{}
	}
	forward := func(chunk cliproxyexecutor.StreamChunk) bool {
		select {
		case <-ctx.Done():
			return false
		case out <- chunk:
			return true
		}
	}
	fail := func(err error) {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		detail, _ := usage.Detail()
		reporter.PublishFailureWithUsage(ctx, detail, err)
		forward(cliproxyexecutor.StreamChunk{Err: err})
	}
	emit := func(chunk cliproxyexecutor.StreamChunk) bool {
		if err := codec.observePublic(ctx, chunk.Payload); err != nil {
			fail(err)
			return false
		}
		return forward(chunk)
	}
	var terminal, terminalDelivered, chatFinished bool
	defer func() {
		if errCtx := ctx.Err(); errCtx != nil && !terminalDelivered {
			detail, _ := usage.Detail()
			reporter.PublishFailureWithUsage(ctx, detail, errCtx)
		}
	}()
	for scanner.Scan() {
		line := scanner.Bytes()
		helps.AppendAPIResponseChunk(ctx, e.cfg, prepared.auto.Redact(line))
		data, dataLine := bytes.CutPrefix(line, []byte("data:"))
		if !dataLine {
			continue
		}
		data = bytes.TrimSpace(data)
		if len(data) == 0 {
			continue
		}
		done := bytes.Equal(data, []byte("[DONE]"))
		if !done && !gjson.ValidBytes(data) {
			fail(statusErr{code: http.StatusBadGateway, msg: "copilot: invalid SSE data"})
			return
		}
		if !done {
			if errEvent := copilotResponseError(data, resp.Header); errEvent != nil {
				usage.ObserveCopilotFailure(from, data)
				fail(errEvent)
				return
			}
			if rebuildIDs {
				data = functionIDs.Rewrite(data)
			}
		}
		typ := gjson.GetBytes(data, "type").String()
		switch from {
		case sdktranslator.FormatOpenAI:
			usage.ObserveOpenAIStream(line)
			chatFinished = chatFinished || gjson.GetBytes(data, "choices.0.finish_reason").String() != ""
			terminal = done
		case sdktranslator.FormatClaude:
			usage.ObserveCopilotClaude(line)
			terminal = typ == "message_stop"
		case sdktranslator.FormatOpenAIResponse:
			usage.ObserveCopilotResponses(data)
			terminal = typ == "response.completed" || typ == "response.incomplete"
		}
		chunks, errTranslate := codec.translate(ctx, line, data, done, terminal)
		if errTranslate != nil {
			fail(errTranslate)
			return
		}
		for _, chunk := range chunks {
			if len(chunk) > 0 && !bytes.Equal(bytes.TrimSpace(chunk), []byte("[DONE]")) && !emit(cliproxyexecutor.StreamChunk{Payload: chunk}) {
				return
			}
		}
		if terminal {
			break
		}
	}
	if errScan := scanner.Err(); errScan != nil {
		fail(errScan)
		return
	}
	if !terminal && ctx.Err() == nil && from == sdktranslator.FormatOpenAI && chatFinished {
		if to != from {
			for _, chunk := range prepared.responseTranslators.TranslateStream(ctx, from, to, req.Model, translationOriginal, prepared.body, []byte("data: [DONE]"), &codec.state) {
				if len(chunk) != 0 && !emit(cliproxyexecutor.StreamChunk{Payload: chunk}) {
					return
				}
			}
		}
		terminal = true
	}
	if !terminal {
		if ctx.Err() == nil {
			fail(statusErr{code: http.StatusBadGateway, msg: "copilot: upstream stream ended before a terminal event"})
		}
		return
	}
	terminalDelivered = true
	usage.Publish(ctx, reporter)
	reporter.EnsurePublished(ctx)
}

// Request-scoped stream conversion state. The transport owns cancellation,
// usage and terminal delivery. This codec owns frame conversion and replay.
type copilotStreamCodec struct {
	prepared                    *copilotPreparedRequest
	from, to                    sdktranslator.Format
	model                       string
	original                    []byte
	nativeSSE                   bool
	state                       any
	router                      *helps.CopilotAutoRouter
	customTools                 helps.CopilotChatCustomTools
	publicOutput                helps.CopilotResponsesOutput
	signedBlocks, visibleClaude *helps.ClaudeContentStream
}

func (s *copilotStreamCodec) observePublic(ctx context.Context, payload []byte) error {
	prepared := s.prepared
	if prepared.auto == nil {
		return nil
	}
	var errPublish error
	helps.CopilotIterateStreamLines(payload, func(line []byte) {
		if errPublish != nil {
			return
		}
		data := helps.CopilotExtractStreamJSONPayload(line)
		if len(data) == 0 {
			return
		}
		event := gjson.ParseBytes(data)
		if prepared.responsesInput.Exists() {
			output := s.publicOutput.Observe(event)
			switch event.Get("type").String() {
			case "response.completed", "response.incomplete":
				errPublish = s.router.ObserveResponse(ctx, prepared.auto, prepared.responsesInput, event.Get("response"), output)
			}
		}
		if errPublish == nil && (s.from != s.to || prepared.grok != nil) {
			errPublish = s.router.ObserveDelivery(ctx, prepared.auto, prepared.turn, s.to, event)
		}
	})
	return errPublish
}

func (s *copilotStreamCodec) translate(ctx context.Context, line, data []byte, done, terminal bool) ([][]byte, error) {
	prepared, from, to := s.prepared, s.from, s.to
	events := [][]byte{data}
	grokEvent := prepared.grok != nil && !done
	if grokEvent {
		var errRestore error
		events, errRestore = prepared.grok.RestoreStream(data)
		if errRestore != nil {
			return nil, statusErr{code: http.StatusBadGateway, msg: "copilot: " + errRestore.Error()}
		}
	} else if from == sdktranslator.FormatOpenAI && to != from && !done {
		prepared.capture.Observe(gjson.ParseBytes(data))
		events[0] = helps.CopilotVisibleChatReasoning(data, true)
	}
	var chunks [][]byte
	used := false
	for _, event := range events {
		frame := s.frame(line, data, event, done, grokEvent)
		if len(frame) == 0 {
			continue
		}
		used = true
		translated := prepared.responseTranslators.TranslateStream(ctx, from, to, s.model, s.original, prepared.body, frame, &s.state)
		if len(chunks) == 0 {
			// Borrow only this result's length. A following event must not
			// append into a translator-owned backing array.
			chunks = translated[:len(translated):len(translated)]
		} else {
			chunks = append(chunks, translated...)
		}
	}
	if !done && used {
		event := gjson.ParseBytes(data)
		s.capture(event, chunks, terminal)
		if err := s.router.ObserveDelivery(ctx, prepared.auto, prepared.turn, from, event); err != nil {
			return nil, err
		}
	}
	return chunks, nil
}

func (s *copilotStreamCodec) frame(line, data, event []byte, done, grokEvent bool) []byte {
	from, to := s.from, s.to
	if to == sdktranslator.FormatOpenAI && from == sdktranslator.FormatOpenAIResponse {
		event = s.customTools.Normalize(event)
		if event == nil {
			return nil
		}
	}
	var frame []byte
	if s.nativeSSE {
		eventType := gjson.GetBytes(event, "type").String()
		if eventType == "" {
			return nil
		}
		frame = common.SSEEventData(eventType, event)
	} else if from != to || !done {
		if from == sdktranslator.FormatOpenAIResponse && to == sdktranslator.FormatClaude {
			event = helps.CopilotVisibleResponsesForClaude(event)
			if event == nil {
				return nil
			}
		}
		if grokEvent || !bytes.Equal(event, data) {
			frame = append([]byte("data: "), event...)
		} else {
			frame = bytes.Clone(line)
		}
	} else {
		return nil
	}
	return frame
}

func (s *copilotStreamCodec) capture(event gjson.Result, chunks [][]byte, terminal bool) {
	prepared := s.prepared
	if prepared.responsesCapture != nil {
		var content gjson.Result
		if s.visibleClaude != nil {
			for _, chunk := range chunks {
				s.visibleClaude.ObserveSSE(chunk)
			}
			if terminal {
				if raw, ok := s.visibleClaude.Content(); ok {
					content = gjson.ParseBytes(raw)
				}
			}
		}
		prepared.responsesCapture.Observe(event, content)
	}
	if s.signedBlocks != nil {
		s.signedBlocks.ObserveEvent(event)
		if terminal {
			if content, complete := s.signedBlocks.Content(); complete {
				prepared.messagesCapture.Observe(gjson.ParseBytes(content))
			}
		}
	}
}
