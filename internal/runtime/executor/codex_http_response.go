package executor

import (
	"bufio"
	"bytes"
	"context"
	"io"

	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexvideo"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func (e *CodexExecutor) executeCodexTurn(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, reporter *helps.UsageReporter, video *codexvideo.Turn) (resp cliproxyexecutor.Response, err error) {
	route := codexHTTPRoute{mode: codexHTTPBuffered, baseModel: thinking.ParseSuffix(req.Model).ModelName, video: video}
	exchange, err := e.sendCodexHTTP(ctx, auth, &req, &opts, reporter, route)
	if err != nil {
		return resp, err
	}
	if err = exchange.admit(ctx, e.cfg, auth, opts, route.mode); err != nil {
		return resp, err
	}
	defer exchange.close()
	defer func() { exchange.guard.Finish(err) }()
	if !exchange.guard.Enforces() {
		helps.ReleaseRequestBodyAfterStreamEstablished(ctx, opts)
	}

	completed, err := exchange.readCompletion(ctx, e.cfg, auth, video != nil)
	if err != nil {
		return resp, err
	}
	out := exchange.output.translate(ctx, sdktranslator.FormatCodex, completed)
	if bridge := exchange.output.bridge; bridge != nil {
		out, err = bridge.Restore(out)
		if err != nil {
			return resp, err
		}
		exchange.publishCompletion(ctx, completed)
	}
	if isCodexSuccessfulCompletion(completed) {
		helps.ObserveManagedStateCompletion(ctx, auth, route.baseModel, exchange.requestHeaders)
		exchange.searchReplay.Observe(ctx, completed)
		helps.CacheCodexReasoningReplayFromCompleted(exchange.replayScope, completed, ctx)
	}
	exchange.output.identity.transform.ObserveReturned(out)
	return cliproxyexecutor.Response{Payload: out, Headers: codexSuccessfulResponseHeaders(auth, exchange.response.Header)}, nil
}

// Buffered calls must drain the upstream even after the first terminal event.
// A read error accompanying that event takes precedence over either outcome.
func (x *codexHTTPExchange) readCompletion(ctx context.Context, cfg *config.Config, auth *cliproxyauth.Auth, hostedVideo bool) ([]byte, error) {
	scanner := bufio.NewScanner(x.response.Body)
	scanner.Buffer(nil, codexSSEMaxFrameBytes)
	scanner.Split(helps.NewCodexSSESplitter(false))
	var items codexHTTPOutputItems
	var completed, rejected []byte
	var failure *statusErr
	for scanner.Scan() {
		line := scanner.Bytes()
		if completed != nil || failure != nil {
			helps.AppendAPIResponseChunk(ctx, cfg, line)
			continue
		}
		data, ok := codexStreamDataPayload(line)
		if !ok {
			helps.AppendAPIResponseChunk(ctx, cfg, line)
			continue
		}
		if errGuard := x.guard.Observe(data, false); errGuard != nil {
			return nil, errGuard
		}
		eventType := gjson.GetBytes(data, "type").String()
		x.reporter.ObserveCodexResponse(data, eventType)
		helps.ObserveResponsesTokenEvent(x.reporter, data)
		if eventType == "response.output_item.done" {
			helps.AppendAPIResponseChunk(ctx, cfg, line)
			items.collect(data)
			continue
		}

		client := applyCodexIdentityExposeResponsePayload(data, x.output.identity)
		if eventErr, terminal := codexTerminalStreamError(client, x.response.Header); terminal {
			line = codexauth.SanitizeAgentIdentityErrorBody(authMetadata(auth), line)
			helps.AppendAPIResponseChunk(ctx, cfg, x.output.bridge.SanitizeError(line))
			sanitized, _ := codexStreamDataPayload(line)
			client = applyCodexIdentityExposeResponsePayload(sanitized, x.output.identity)
			sanitizedErr := x.sanitizedTerminalError(eventErr, client, line)
			failure = &sanitizedErr
			rejected = bytes.Clone(client)
			continue
		}
		helps.AppendAPIResponseChunk(ctx, cfg, line)
		normalized := normalizeCodexCompletion(data)
		if isCodexSuccessfulCompletion(normalized) {
			x.state.Observe(nil, data)
		} else if !helps.IsCodexPartialResponse(normalized) {
			continue
		}
		completed = bytes.Clone(normalized)
	}
	if errRead := scanner.Err(); errRead != nil {
		x.reporter.ObserveCodexReadError(ctx, errRead)
		helps.RecordAPIResponseError(ctx, cfg, errRead)
		return nil, errRead
	}
	if failure != nil {
		helps.ClearCodexReasoningReplayOnInvalidSignature(x.replayScope, failure.code, rejected)
		return nil, *failure
	}
	if completed == nil {
		x.reporter.ObserveCodexReadError(ctx, io.EOF)
		return nil, statusErr{code: 408, msg: "stream error: stream disconnected before completion: stream closed before response.completed"}
	}
	// Hosted rounds are billed together. Client video usage is published only
	// after restoration succeeds. Other calls use the unpatched event.
	if !hostedVideo && x.output.bridge == nil {
		x.publishCompletion(ctx, completed)
	}
	completed = items.patch(completed)
	helps.CaptureStateCompletion(ctx, x.response.Header, completed)
	return completed, nil
}

func (x *codexHTTPExchange) publishCompletion(ctx context.Context, completed []byte) {
	if detail, ok := helps.ParseCodexUsage(completed); ok {
		x.reporter.Publish(ctx, detail)
	}
	x.reporter.EnsurePublished(ctx)
	publishCodexImageToolUsage(ctx, x.reporter, x.output.body.Bytes(), completed)
}

// Keep the original classification when redaction truncated the JSON.
func (x *codexHTTPExchange) sanitizedTerminalError(original statusErr, data, line []byte) statusErr {
	if sanitized, ok := codexTerminalStreamError(data, x.response.Header); ok {
		original = sanitized
	} else {
		original.msg = string(bytes.TrimSpace(line))
		original.responseBody = string(data)
	}
	helps.SanitizeCodexVideoFailure(x.output.bridge, &original.msg, &original.responseBody)
	return original
}

func (e *CodexExecutor) executeCompact(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (resp cliproxyexecutor.Response, err error) {
	ctx = cliproxyexecutor.WithCodexStateSnapshot(ctx)
	if cliproxyexecutor.RequiredUpstreamWebsocket(ctx) {
		if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent != nil {
			return resp, errCurrent
		}
		return resp, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
	}
	ctx = contextWithCodexFingerprintPersona(ctx, e.cfg, auth)
	baseModel := thinking.ParseSuffix(req.Model).ModelName
	reporter := helps.NewUsageReporter(ctx, e.Identifier(), baseModel, auth, false)
	defer reporter.TrackFailure(ctx, &err)
	reporter.SetCodexClientRequest(req, opts, usage.TransportHTTP)

	route := codexHTTPRoute{mode: codexHTTPCompact, baseModel: baseModel}
	exchange, err := e.sendCodexHTTP(ctx, auth, &req, &opts, reporter, route)
	if err != nil {
		return resp, err
	}
	if err = exchange.admit(ctx, e.cfg, auth, opts, route.mode); err != nil {
		return resp, err
	}
	defer exchange.close()
	data, err := io.ReadAll(exchange.response.Body)
	if err != nil {
		reporter.ObserveCodexReadError(ctx, err)
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return resp, err
	}
	exchange.state.Observe(nil, data)
	helps.AppendAPIResponseChunk(ctx, e.cfg, data)
	reporter.ObserveCodexResponse(data, "json")
	reporter.Publish(ctx, helps.ParseOpenAIUsage(data))
	reporter.EnsurePublished(ctx)
	out := exchange.output.translate(ctx, sdktranslator.FormatOpenAIResponse, data)
	exchange.output.identity.transform.ObserveReturned(out)
	return cliproxyexecutor.Response{Payload: out, Headers: codexSuccessfulResponseHeaders(auth, exchange.response.Header)}, nil
}

func (o *codexHTTPOutput) translate(ctx context.Context, upstream sdktranslator.Format, data []byte) []byte {
	client := applyCodexIdentityExposeResponsePayload(data, o.identity)
	client = o.multiAgent.Rewrite(client)
	var param any
	out := sdktranslator.TranslateNonStream(ctx, upstream, o.from, o.model, o.original.Bytes(), o.body.Bytes(), client, &param)
	if o.from == sdktranslator.FormatOpenAIResponse {
		out = helps.EnsureResponsesUsageDetails(out)
	}
	return out
}
