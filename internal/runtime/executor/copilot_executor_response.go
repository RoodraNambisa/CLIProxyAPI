package executor

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot/jsondoc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func (e *CopilotExecutor) Execute(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (result cliproxyexecutor.Response, err error) {
	prepared, err := e.prepare(ctx, auth, req, opts, false, false)
	if err != nil {
		return result, err
	}
	if reply := prepared.cachedToolReply; reply != nil {
		result = reply.Response
		result.Headers, result.Payload = result.Headers.Clone(), bytes.Clone(result.Payload)
		return result, nil
	}
	upstreamComplete := false
	if finish := prepared.finishToolRetry; finish != nil {
		defer func() {
			if err != nil {
				_ = finish(nil, upstreamComplete)
				return
			}
			saved := result
			saved.Headers, saved.Payload = saved.Headers.Clone(), bytes.Clone(saved.Payload)
			if errFinish := finish(&helps.CopilotToolReply{Response: saved}, true); errFinish != nil {
				result, err = cliproxyexecutor.Response{}, errFinish
			}
		}()
	}
	prepared, resp, reporter, err := e.openCopilotResponse(ctx, auth, req, opts, prepared, false)
	if err != nil {
		return cliproxyexecutor.Response{}, err
	}
	defer reporter.TrackFailure(ctx, &err)
	defer closeCopilotResponse(resp.Body)
	const maxResponse = 64 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	bodyTruncated := len(body) > maxResponse
	logBody := body
	if bodyTruncated {
		logBody = body[:maxResponse]
	}
	helps.AppendAPIResponseChunk(ctx, e.cfg, prepared.auto.Redact(logBody))
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return cliproxyexecutor.Response{}, err
	}
	if bodyTruncated || !gjson.ValidBytes(body) {
		errInvalid := statusErr{code: http.StatusBadGateway, msg: "copilot: invalid upstream JSON response"}
		helps.RecordAPIResponseError(ctx, e.cfg, errInvalid)
		return cliproxyexecutor.Response{}, errInvalid
	}
	if failure := copilotResponseError(body, resp.Header); failure != nil {
		publishCopilotPhase(ctx, prepared.route.Format, false, helps.FusionOutput{Body: body}, reporter, failure)
		helps.RecordAPIResponseError(ctx, e.cfg, failure)
		return cliproxyexecutor.Response{}, failure
	}
	upstreamComplete = true
	if prepared.route.Format == sdktranslator.FormatOpenAIDecisions {
		// Copilot reports the underlying chat model. Attribute usage to the selected Decisions model.
		reporter.Publish(ctx, helps.ParseOpenAIUsage(body))
		return cliproxyexecutor.Response{Payload: body, Headers: resp.Header.Clone()}, nil
	}
	format := cliproxyexecutor.ResponseFormatOrSource(opts)
	if prepared.rebuildsFunctionItemIDs(format) {
		var functionIDs helps.CopilotFunctionItemIDs
		body = functionIDs.Rewrite(body)
	}
	var state any
	translatedBody := body
	if prepared.grok != nil {
		doc := jsondoc.NewDoc(body)
		if errRestore := prepared.grok.RestoreResponse(doc); errRestore != nil {
			failure := statusErr{code: http.StatusBadGateway, msg: "copilot: " + errRestore.Error()}
			helps.RecordAPIResponseError(ctx, e.cfg, failure)
			return cliproxyexecutor.Response{}, failure
		}
		translatedBody = doc.Bytes()
	}
	if prepared.route.Format == sdktranslator.FormatOpenAI && format != prepared.route.Format {
		prepared.capture.Observe(gjson.ParseBytes(body))
		translatedBody = helps.CopilotVisibleChatReasoning(body, false)
	}
	if prepared.route.Format == sdktranslator.FormatOpenAIResponse && format == sdktranslator.FormatClaude {
		translatedBody = helps.CopilotVisibleResponsesForClaude(translatedBody)
	}
	if prepared.route.Format == sdktranslator.FormatClaude && format != sdktranslator.FormatClaude {
		translatedBody = helps.CopilotClaudeEvents(body)
	}
	out := prepared.responseTranslators.TranslateNonStream(ctx, prepared.route.Format, format, req.Model, prepared.original, prepared.body, translatedBody, &state)
	if len(out) == 0 {
		errTranslate := statusErr{code: http.StatusBadGateway, msg: "copilot: unable to translate upstream response"}
		helps.RecordAPIResponseError(ctx, e.cfg, errTranslate)
		return cliproxyexecutor.Response{}, errTranslate
	}
	if prepared.responsesCapture != nil {
		prepared.responsesCapture.Observe(gjson.ParseBytes(body), gjson.GetBytes(out, "content"))
	}
	if prepared.messagesCapture != nil {
		prepared.messagesCapture.Observe(gjson.GetBytes(body, "content"))
	}
	if format == sdktranslator.FormatOpenAIResponse {
		out = helps.EnsureResponsesUsageDetails(out)
	}
	root := gjson.ParseBytes(body)
	if prepared.responsesInput.Exists() {
		public := gjson.ParseBytes(out)
		if errObserve := e.auto.ObserveResponse(ctx, prepared.auto, prepared.responsesInput, public, public.Get("output")); errObserve != nil {
			return cliproxyexecutor.Response{}, errObserve
		}
	}
	if errObserve := e.auto.ObserveDelivery(ctx, prepared.auto, prepared.turn, prepared.route.Format, root); errObserve != nil {
		return cliproxyexecutor.Response{}, errObserve
	}
	if prepared.auto != nil && (format != prepared.route.Format || prepared.grok != nil) {
		if errObserve := e.auto.ObserveDelivery(ctx, prepared.auto, prepared.turn, format, gjson.ParseBytes(out)); errObserve != nil {
			return cliproxyexecutor.Response{}, errObserve
		}
	}
	if prepared.route.Format == sdktranslator.FormatClaude {
		reporter.Publish(ctx, helps.ParseClaudeUsage(body))
	} else {
		reporter.Publish(ctx, helps.ParseOpenAIUsage(body))
	}
	return cliproxyexecutor.Response{Payload: out, Headers: resp.Header.Clone()}, nil
}

func (e *CopilotExecutor) ExecuteStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (_ *cliproxyexecutor.StreamResult, err error) {
	ctx = coreusage.WithStreamDefault(ctx, true)
	prepared, err := e.prepare(ctx, auth, req, opts, true, false)
	if err != nil {
		return nil, err
	}
	if reply := prepared.cachedToolReply; reply != nil {
		return reply.Stream(ctx), nil
	}
	finish := prepared.finishToolRetry
	upstreamComplete := false
	if finish != nil {
		defer func() {
			if finish != nil && err != nil {
				_ = finish(nil, upstreamComplete)
			}
		}()
	}
	prepared, resp, reporter, err := e.openCopilotResponse(ctx, auth, req, opts, prepared, true)
	if err != nil {
		return nil, err
	}
	defer reporter.TrackFailure(ctx, &err)
	out := make(chan cliproxyexecutor.StreamChunk)
	go e.copilotStream(ctx, req, opts, prepared, resp, reporter, out)
	if finish != nil {
		// Tool continuations already buffer the selected upstream phase. Finish
		// capturing its public frames before the first client can disconnect.
		upstreamComplete = true
		reply := &helps.CopilotToolReply{Response: cliproxyexecutor.Response{Headers: resp.Header.Clone()}}
		for chunk := range out {
			if chunk.Err != nil {
				return nil, chunk.Err
			}
			chunk.Payload = bytes.Clone(chunk.Payload)
			reply.Chunks = append(reply.Chunks, chunk)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		errFinish := finish(reply, true)
		finish = nil
		if errFinish != nil {
			return nil, errFinish
		}
		return reply.Stream(ctx), nil
	}
	return &cliproxyexecutor.StreamResult{Headers: resp.Header.Clone(), Chunks: out}, nil
}

func (e *CopilotExecutor) copilotUsageReporter(ctx context.Context, auth *cliproxyauth.Auth, requestedModel string, prepared copilotPreparedRequest) *helps.UsageReporter {
	model := thinking.ParseSuffix(requestedModel).ModelName
	if prepared.auto != nil {
		physical := prepared.route.Info.ID
		model = physical
	}
	return helps.NewExecutorUsageReporter(ctx, e, model, auth)
}

func (e *CopilotExecutor) copilotStream(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, prepared copilotPreparedRequest, resp *http.Response, reporter *helps.UsageReporter, out chan<- cliproxyexecutor.StreamChunk) {
	defer close(out)
	defer closeCopilotResponse(resp.Body)
	scanner := helps.NewCopilotScanner(resp.Body, 16<<20)
	from, to := prepared.route.Format, cliproxyexecutor.ResponseFormatOrSource(opts)
	nativeSSE := from == to && from != sdktranslator.FormatOpenAI
	var customTools helps.CopilotChatCustomTools
	var functionIDs helps.CopilotFunctionItemIDs
	rebuildIDs := prepared.rebuildsFunctionItemIDs(to)
	var state any
	var usage helps.StreamUsageBuffer
	translationOriginal := prepared.original
	if from == sdktranslator.FormatOpenAI && to == sdktranslator.FormatClaude && gjson.GetBytes(translationOriginal, "stream").Type != gjson.True {
		// ExecuteStream determines the response mode even if the caller reused a non-streaming body.
		// Set the hint only on the response translator's view of the request.
		doc := jsondoc.NewDoc(translationOriginal)
		_ = doc.Set("stream", true)
		translationOriginal = doc.Bytes()
	}
	var publicOutput helps.CopilotResponsesOutput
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
		if prepared.auto != nil {
			var errPublish error
			helps.CopilotIterateStreamLines(chunk.Payload, func(line []byte) {
				if errPublish != nil {
					return
				}
				data := helps.CopilotExtractStreamJSONPayload(line)
				if len(data) == 0 {
					return
				}
				event := gjson.ParseBytes(data)
				if prepared.responsesInput.Exists() {
					output := publicOutput.Observe(event)
					switch event.Get("type").String() {
					case "response.completed", "response.incomplete":
						errPublish = e.auto.ObserveResponse(ctx, prepared.auto, prepared.responsesInput, event.Get("response"), output)
					}
				}
				if errPublish == nil && (from != to || prepared.grok != nil) {
					errPublish = e.auto.ObserveDelivery(ctx, prepared.auto, prepared.turn, to, event)
				}
			})
			if errPublish != nil {
				fail(errPublish)
				return false
			}
		}
		return forward(chunk)
	}
	var signedBlocks *helps.ClaudeContentStream
	if prepared.messagesCapture != nil {
		signedBlocks = &helps.ClaudeContentStream{}
	}
	var visibleClaude *helps.ClaudeContentStream
	if prepared.responsesCapture != nil && to == sdktranslator.FormatClaude {
		visibleClaude = &helps.ClaudeContentStream{}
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
		events := [][]byte{data}
		grokEvent := prepared.grok != nil && !done
		if grokEvent {
			var errRestore error
			events, errRestore = prepared.grok.RestoreStream(data)
			if errRestore != nil {
				fail(statusErr{code: http.StatusBadGateway, msg: "copilot: " + errRestore.Error()})
				return
			}
		} else if from == sdktranslator.FormatOpenAI && to != from && !done {
			prepared.capture.Observe(gjson.ParseBytes(data))
			events[0] = helps.CopilotVisibleChatReasoning(data, true)
		}
		frames := events[:0]
		for _, event := range events {
			if to == sdktranslator.FormatOpenAI && from == sdktranslator.FormatOpenAIResponse {
				event = customTools.Normalize(event)
				if event == nil {
					continue
				}
			}
			var frame []byte
			if nativeSSE {
				eventType := gjson.GetBytes(event, "type").String()
				if eventType == "" {
					continue
				}
				frame = common.SSEEventData(eventType, event)
			} else if from != to || !done {
				if from == sdktranslator.FormatOpenAIResponse && to == sdktranslator.FormatClaude {
					event = helps.CopilotVisibleResponsesForClaude(event)
					if event == nil {
						continue
					}
				}
				if grokEvent || !bytes.Equal(event, data) {
					frame = append([]byte("data: "), event...)
				} else {
					frame = bytes.Clone(line)
				}
			} else {
				continue
			}
			frames = append(frames, frame)
		}
		if len(frames) == 0 && !done {
			continue
		}
		var chunks [][]byte
		for _, frame := range frames {
			translated := prepared.responseTranslators.TranslateStream(ctx, from, to, req.Model, translationOriginal, prepared.body, frame, &state)
			chunks = append(chunks, translated...)
		}
		if !done {
			event := gjson.ParseBytes(data)
			if prepared.responsesCapture != nil {
				var content gjson.Result
				if visibleClaude != nil {
					for _, chunk := range chunks {
						visibleClaude.ObserveSSE(chunk)
					}
					if terminal {
						if raw, ok := visibleClaude.Content(); ok {
							content = gjson.ParseBytes(raw)
						}
					}
				}
				prepared.responsesCapture.Observe(event, content)
			}
			if signedBlocks != nil {
				signedBlocks.ObserveEvent(event)
				if terminal {
					if content, complete := signedBlocks.Content(); complete {
						prepared.messagesCapture.Observe(gjson.ParseBytes(content))
					}
				}
			}
			if errObserve := e.auto.ObserveDelivery(ctx, prepared.auto, prepared.turn, from, event); errObserve != nil {
				fail(errObserve)
				return
			}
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
			for _, chunk := range prepared.responseTranslators.TranslateStream(ctx, from, to, req.Model, translationOriginal, prepared.body, []byte("data: [DONE]"), &state) {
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

func copilotResponseError(body []byte, headers http.Header) error {
	root := gjson.ParseBytes(body)
	failure := root.Get("error")
	if !failure.Exists() || failure.Type == gjson.Null {
		failure = root.Get("response.error")
	}
	typ := root.Get("type").String()
	if (!failure.Exists() || failure.Type == gjson.Null) && typ != "error" && typ != "response.failed" && root.Get("status").String() != "failed" && root.Get("response.status").String() != "failed" {
		return nil
	}
	// Both Decisions and inference can report a failed request inside HTTP 200.
	// Keep the status and retry hint, without echoing the private upstream payload.
	status := helps.CodexTerminalHTTPStatus(body)
	code := failure.Get("code").String()
	if code == "" {
		code = root.Get("code").String()
	}
	if status == 0 {
		switch {
		case code == "rate_limit_exceeded", code == "insufficient_quota", code == "usage_limit_reached", failure.Get("type").String() == "rate_limit_error":
			status = http.StatusTooManyRequests
		default:
			status = http.StatusBadGateway
		}
	}
	message := "copilot: upstream reported a generation error"
	if status == http.StatusTooManyRequests {
		message = "copilot: upstream rate limit"
	}
	return statusErr{code: status, msg: message, retryAfter: helps.CodexRetryAfter(status, helps.ClassifyCodexLimit(body), body, time.Now(), headers)}
}
