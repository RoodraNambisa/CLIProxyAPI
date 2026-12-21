package executor

import (
	"bytes"
	"context"

	"github.com/gorilla/websocket"
	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func (x *codexWSExchange) observeUpstream(ctx context.Context, payload []byte) {
	helps.ObserveCodexWebsocketQuota(ctx, x.auth, payload)
	if isCodexSuccessfulCompletion(normalizeCodexCompletion(payload)) {
		x.executor.observeManagedWebsocketState(ctx, x.auth, x.session, x.conn, x.request.model, x.request.headers, x.upstreamHeaders, payload)
	}
}

// Only an upstream protocol error invalidates the connection. A terminal
// response failure can carry retry headers without invalidating the wire.
type codexWSFailure struct {
	reason string
	body   []byte
	err    error
}

func (x *codexWSExchange) sanitizeFailure(ctx context.Context, payload []byte) ([]byte, []byte) {
	upstream := codexauth.SanitizeAgentIdentityErrorBody(authMetadata(x.auth), payload)
	helps.AppendAPIWebsocketResponse(ctx, x.executor.cfg, x.request.video.SanitizeError(upstream))
	client := applyCodexIdentityExposeResponsePayload(normalizeCodexCompletion(upstream), x.request.identity)
	return upstream, client
}

func (x *codexWSExchange) decodeResponse(ctx context.Context, payload []byte, controlEnd bool) ([]byte, []byte, *codexWSFailure) {
	q := &x.request
	normalized := normalizeCodexCompletion(payload)
	client := applyCodexIdentityExposeResponsePayload(normalized, q.identity)
	if original, ok := parseCodexWebsocketError(client); ok {
		captureCodexWebsocketFailure(x.captured)
		helps.ClearCodexReasoningReplayOnInvalidSignature(q.replay, helps.CodexTerminalHTTPStatus(client), client)
		upstream, safe := x.sanitizeFailure(ctx, payload)
		failure := codexWebsocketErrorWithSanitizedMessage(original, upstream)
		if parsed, ok := parseCodexWebsocketError(safe); ok {
			failure = parsed
		}
		if status, ok := failure.(statusErrWithHeaders); ok && q.video != nil {
			helps.SanitizeCodexVideoFailure(q.video, &status.msg, &status.responseBody)
			failure = status
		}
		return nil, nil, &codexWSFailure{reason: "upstream_error", body: upstream, err: failure}
	}
	if original, ok := codexTerminalStreamError(client); ok && !controlEnd {
		captureCodexWebsocketFailure(x.captured)
		helps.ClearCodexReasoningReplayOnInvalidSignature(q.replay, original.code, client)
		upstream, safe := x.sanitizeFailure(ctx, payload)
		failure := original
		if parsed, ok := codexTerminalStreamError(safe); ok {
			failure = parsed
		} else {
			failure.msg = string(upstream)
			failure.responseBody = string(safe)
		}
		helps.SanitizeCodexVideoFailure(q.video, &failure.msg, &failure.responseBody)
		result := &codexWSFailure{reason: "upstream_response_error", body: upstream, err: failure}
		if x.stream {
			if headers := parseCodexWebsocketErrorHeaders(safe); len(headers) > 0 {
				failure.applyCodexFailure(safe, headers)
				result.err = statusErrWithHeaders{statusErr: failure, headers: headers}
			}
		}
		return nil, nil, result
	}
	helps.AppendAPIWebsocketResponse(ctx, x.executor.cfg, payload)
	return normalized, client, nil
}

// A streamed rejection is delivered to the dispatcher. Avoid racing it
// with a disconnect notification before it can fail over or request replay.
func (x *codexWSExchange) invalidateRejectedConnection(f *codexWSFailure) {
	if x.session == nil || f.reason != "upstream_error" {
		return
	}
	if x.turn != nil && !x.steering {
		x.executor.invalidateUpstreamConnWithoutDisconnectNotify(x.session, x.conn, f.reason, f.err)
	} else {
		x.executor.invalidateUpstreamConn(x.session, x.conn, f.reason, f.err)
	}
}

func (x *codexWSExchange) collect(ctx context.Context) (resp cliproxyexecutor.Response, err error) {
	streamEstablished := false
	outputItemsByIndex := make(map[int64][]byte)
	var outputItemsFallback [][]byte
	for {
		if ctx != nil && ctx.Err() != nil {
			return resp, ctx.Err()
		}
		msgType, payload, errRead := readCodexWebsocketFrame(ctx, x.session, x.conn, x.readCh, x.captured)
		if errRead != nil {
			x.reporter.ObserveCodexReadError(ctx, errRead)
			mappedErr := mapCodexWebsocketReadError(errRead)
			helps.RecordAPIWebsocketError(ctx, x.executor.cfg, "read", mappedErr)
			return resp, mappedErr
		}
		if msgType != websocket.TextMessage {
			if msgType == websocket.BinaryMessage {
				err = codexWebsocketBinaryError(len(payload))
				if x.session != nil {
					x.executor.invalidateUpstreamConn(x.session, x.conn, "unexpected_binary", err)
				}
				helps.RecordAPIWebsocketError(ctx, x.executor.cfg, "unexpected_binary", err)
				return resp, err
			}
			continue
		}

		payload = bytes.TrimSpace(payload)
		if len(payload) == 0 {
			continue
		}
		// Use the wire type before response.done or partial completions are renamed.
		eventType := gjson.GetBytes(payload, "type").String()
		x.reporter.ObserveCodexResponse(payload, eventType)
		if errGuard := x.guard.Observe(payload, false); errGuard != nil {
			if x.session != nil {
				x.executor.invalidateUpstreamConnWithoutDisconnectNotify(x.session, x.conn, "response_guard", errGuard)
			} else {
				_ = x.conn.Close()
			}
			return resp, errGuard
		}
		x.observeUpstream(ctx, payload)
		helps.ObserveResponsesTokenEvent(x.reporter, payload)
		normalized, _, failure := x.decodeResponse(ctx, payload, false)
		if failure != nil {
			x.invalidateRejectedConnection(failure)
			helps.RecordAPIWebsocketError(ctx, x.executor.cfg, failure.reason, failure.err)
			return resp, failure.err
		}
		payload = normalized
		if eventType == "response.created" {
			x.request.instructions.Observe(x.instructionChain(), x.conn, payload)
		}

		if !streamEstablished && eventType != "" && eventType != "error" {
			if !x.guard.Enforces() {
				helps.ReleaseRequestBodyAfterStreamEstablished(ctx, x.opts)
			}
			streamEstablished = true
		}
		if eventType == "response.output_item.done" {
			collectCodexOutputItemDone(payload, outputItemsByIndex, &outputItemsFallback)
		}

		if completed := isCodexSuccessfulCompletion(payload); completed || helps.IsCodexPartialResponse(payload) {
			if !completed {
				x.captured.Terminal("incomplete")
			}
			return x.translateCollected(ctx, patchCodexCompletedOutput(payload, outputItemsByIndex, outputItemsFallback))
		}
	}
}

func (x *codexWSExchange) translateCollected(ctx context.Context, payload []byte) (cliproxyexecutor.Response, error) {
	q := &x.request
	client := applyCodexIdentityExposeResponsePayload(payload, q.identity)
	if q.video != nil {
		restored, err := q.video.RestoreEvent(client)
		if err != nil {
			return cliproxyexecutor.Response{}, err
		}
		client = restored
	}
	if detail, ok := helps.ParseCodexUsage(payload); ok {
		x.reporter.Publish(ctx, detail)
	}
	x.reporter.EnsurePublished(ctx)
	publishCodexImageToolUsage(ctx, x.reporter, x.bodies.client.Bytes(), payload)
	var param any
	client = q.tools.Rewrite(client)
	out := sdktranslator.TranslateNonStream(ctx, q.to, q.from, q.model, x.bodies.original.Bytes(), x.bodies.client.Bytes(), client, &param)
	if q.from == sdktranslator.FormatOpenAIResponse {
		out = helps.EnsureResponsesUsageDetails(out)
	}
	if ctx.Err() == nil {
		x.session.rememberUsageEffort(x.conn, x.reporter, payload)
	}
	if ctx.Err() == nil && isCodexSuccessfulCompletion(payload) {
		q.instructions.Observe(x.instructionChain(), x.conn, payload)
		x.session.commitMultiAgentResponseForConn(x.conn, q.tools)
		q.search.Observe(ctx, payload)
		helps.CacheCodexReasoningReplayFromCompleted(q.replay, payload, ctx)
	}
	q.identity.transform.ObserveReturned(out)
	return cliproxyexecutor.Response{Payload: out, Headers: x.executor.successfulResponseHeaders(x.auth, x.upstreamHeaders)}, nil
}
