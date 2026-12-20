package executor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"net/http"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

// One reader owns the mutable state of an established WebSocket response.
// Steering can advance the reporter and translator without starting a new
// connection. Keep those mutations separate from the opening reporter.
type codexWSStream struct {
	*codexWSExchange
	out                                      chan cliproxyexecutor.StreamChunk
	frames                                   []codexWebsocketRead
	current                                  *helps.UsageReporter
	pendingUsage                             helps.CodexPendingUsage
	reportCtx                                context.Context
	terminateReason                          string
	terminateErr                             error
	established, initialSteer, detachedSteer bool
	unnamedSteeredParent                     *anonymousSteerTerminal
	repairOutputIDs                          bool
	outputIdentities                         map[int64][]byte
	replayOutput                             *helps.CodexReasoningReplayCollector
	translation                              any
	claudeInputTokens                        helps.ClaudeInputTokenState
}

// Keep evidence for one accepted, nameless terminal, never the response body.
type anonymousSteerTerminal struct {
	size int
	sum  [sha256.Size]byte
}

func (x *codexWSExchange) newStream(ctx context.Context) *codexWSStream {
	return &codexWSStream{
		codexWSExchange: x, out: make(chan cliproxyexecutor.StreamChunk, cliproxyexecutor.StreamBufferSize),
		current: x.reporter, reportCtx: ctx, terminateReason: "completed",
		initialSteer:      x.steering && len(x.turn.InitialSteer) != 0,
		repairOutputIDs:   x.request.from != sdktranslator.FormatOpenAIResponse || !metadataBool(x.opts.Metadata, cliproxyexecutor.TrustUpstreamSSEMetadataKey),
		outputIdentities:  make(map[int64][]byte),
		replayOutput:      helps.NewCodexReasoningReplayCollector(x.request.replay),
		claudeInputTokens: helps.ClaudeInputTokenState{Estimate: x.estimateClaudeInput},
	}
}

func (s *codexWSStream) send(ctx context.Context, chunk cliproxyexecutor.StreamChunk) bool {
	if chunk.Err != nil {
		s.captured.Finish(chunk.Err)
	}
	s.guard.Finish(chunk.Err)
	select {
	case s.out <- chunk:
		if chunk.Err == nil && len(chunk.Payload) > 0 {
			s.guard.Commit()
			s.request.identity.transform.ObserveReturned(chunk.Payload)
		}
		return true
	case <-ctx.Done():
		s.current.PublishDeliveryFailure(s.reportCtx, ctx.Err())
		return false
	}
}

func (s *codexWSStream) fail(ctx context.Context, reason string, err error) {
	s.terminateReason, s.terminateErr = reason, err
	s.current.PublishFailure(s.reportCtx, err)
	s.send(ctx, cliproxyexecutor.StreamChunk{Err: err})
}

func (s *codexWSStream) reject(ctx context.Context, reason string, err error) {
	if s.session != nil {
		s.executor.invalidateUpstreamConnWithoutDisconnectNotify(s.session, s.conn, reason, err)
	}
	s.fail(ctx, reason, err)
}

func (s *codexWSStream) next(ctx context.Context) (int, []byte, error) {
	if len(s.frames) > 0 {
		frame := s.frames[0]
		s.frames[0] = codexWebsocketRead{}
		s.frames = s.frames[1:]
		return frame.msgType, frame.payload, frame.err
	}
	kind, payload, err := readCodexWebsocketFrame(ctx, s.session, s.conn, s.readCh, s.captured)
	if !s.steering && err == nil && kind == websocket.TextMessage {
		s.observeUpstream(ctx, payload)
	}
	return kind, payload, err
}

func (s *codexWSStream) run(ctx context.Context) {
	if s.turn != nil {
		defer s.turn.Detach()
	}
	defer close(s.out)
	defer func() { s.captured.Finish(s.terminateErr) }()
	defer func() { s.guard.Finish(s.terminateErr) }()
	defer s.bodies.release()
	defer s.unlockSession()
	defer func() { s.releaseReader(ctx, s.terminateReason, s.terminateErr) }()
	for {
		if err := ctx.Err(); err != nil {
			s.fail(ctx, "context_done", err)
			return
		}
		kind, payload, err := s.next(ctx)
		if err != nil {
			if s.session != nil && ctx.Err() != nil {
				s.fail(ctx, "context_done", ctx.Err())
				return
			}
			s.current.ObserveCodexReadError(s.reportCtx, err)
			mapped := mapCodexWebsocketReadError(err)
			helps.RecordAPIWebsocketError(ctx, s.executor.cfg, "read", mapped)
			s.fail(ctx, "read_error", mapped)
			return
		}
		if kind == websocket.BinaryMessage {
			failure := codexWebsocketBinaryError(len(payload))
			helps.RecordAPIWebsocketError(ctx, s.executor.cfg, "unexpected_binary", failure)
			if s.session != nil {
				s.executor.invalidateUpstreamConn(s.session, s.conn, "unexpected_binary", failure)
			}
			s.fail(ctx, "unexpected_binary", failure)
			return
		}
		if kind != websocket.TextMessage {
			continue
		}
		payload = bytes.TrimSpace(payload)
		if len(payload) > 0 && s.handleFrame(ctx, payload) {
			return
		}
	}
}

// handleFrame returns true once the reader must stop, including on errors.
func (s *codexWSStream) handleFrame(ctx context.Context, payload []byte) bool {
	q := &s.request
	if q.from == sdktranslator.FormatOpenAIResponse {
		event := codexWebsocketEventJSON(payload)
		if event == nil {
			failure := codexStreamStatusErr(http.StatusBadGateway, "invalid JSON in Codex WebSocket message", "invalid_response", "server_error", nil)
			if isCodexCompletionType(helps.CodexResponseEventType(payload)) {
				failure, _ = codexTerminalStreamError(payload)
			}
			failure.skipAuthResult = true
			// Never let a delayed completion reach a later request on this socket.
			s.reject(ctx, "invalid_message", failure)
			return true
		}
		payload = event
	}
	kind := helps.CodexResponseEventType(payload)
	// Check a verbatim replay before ObserveFrame can close a newer child.
	// A new steer may legitimately produce the same unnamed terminal.
	if prior := s.unnamedSteeredParent; prior != nil && len(payload) == prior.size &&
		(kind == "response.incomplete" || isCodexCompletionType(kind)) &&
		sha256.Sum256(payload) == prior.sum && !s.turn.HasActiveSteer() {
		return false
	}
	progress, action := s.turn.ObserveFrame(kind, payload)
	switch action {
	case cliproxyexecutor.WebsocketInterruptAccepted:
		cliproxyexecutor.ObserveWSRecovery(s.reportCtx, 0, cliproxyexecutor.WSInterruptAccepted)
	case cliproxyexecutor.WebsocketInterruptRejected:
		cliproxyexecutor.ObserveWSRecovery(s.reportCtx, 0, cliproxyexecutor.WSInterruptRejected)
	case cliproxyexecutor.WebsocketDuplicateTerminal, cliproxyexecutor.WebsocketUnrelatedFrame:
		return false
	case cliproxyexecutor.WebsocketUnnamedTerminal:
		// Only the previous accepted control can explain an anonymous
		// steered replay. Explicit transport errors still take precedence.
		if s.unnamedSteeredParent != nil && helps.CodexControlTerminal(kind, payload, cliproxyexecutor.WebsocketProgress{Continue: true}) {
			status := gjson.GetBytes(payload, "response.status").Str
			if (status == "" || status == "incomplete") && !gjson.GetBytes(payload, "response_id").Exists() {
				return false
			}
		}
		// An error still belongs to the outstanding control. A success without
		// an ID cannot settle either the parent or a provisional child.
		if _, failed := codexTerminalStreamError(payload); !failed {
			return false
		}
	case cliproxyexecutor.WebsocketForward:
		if s.steering && (isCodexCompletionType(kind) || kind == "response.incomplete") &&
			s.turn.ConflictingSteerTerminal(payload) && (isCodexSuccessfulCompletion(payload) || helps.IsCodexPartialResponse(payload)) {
			return false
		}
	}
	if s.steering {
		s.observeUpstream(ctx, payload)
	}
	if progress.Control {
		return s.handleControl(ctx, kind, payload, progress, action)
	}
	if progress.Successor {
		s.advanceSteer(ctx, progress)
	}
	provisional := action == cliproxyexecutor.WebsocketUnconfirmedBody || action == cliproxyexecutor.WebsocketRejectedCreation
	if action == cliproxyexecutor.WebsocketUnconfirmedBody {
		s.pendingUsage.Observe(kind, payload)
	} else if !provisional && (progress.Successor || s.pendingUsage.ShouldObserve(kind, payload)) {
		s.current.ObserveCodexResponse(payload, kind)
		if progress.Successor {
			s.pendingUsage.Confirm(s.current, payload)
		}
	}
	if err := s.guard.Observe(payload, s.steering && !s.established); err != nil {
		s.reject(ctx, "response_guard", err)
		return true
	}
	if !provisional || s.initialSteer {
		helps.ObserveResponsesTokenEvent(s.current, payload)
	}
	controlEnd := helps.CodexControlTerminal(kind, payload, progress)
	if progress.Continue {
		s.unnamedSteeredParent = nil
		if controlEnd && gjson.GetBytes(payload, "response.id").Str == "" && !gjson.GetBytes(payload, "response_id").Exists() {
			s.unnamedSteeredParent = &anonymousSteerTerminal{size: len(payload), sum: sha256.Sum256(payload)}
		}
	}
	payload, client, failure := s.decodeResponse(ctx, payload, controlEnd)
	if failure != nil {
		s.terminateReason, s.terminateErr = failure.reason, failure.err
		helps.RecordAPIWebsocketError(ctx, s.executor.cfg, failure.reason, failure.err)
		helps.PublishCodexTerminalFailure(s.reportCtx, s.current, failure.body, progress, failure.err)
		s.invalidateRejectedConnection(failure)
		s.send(ctx, cliproxyexecutor.StreamChunk{Err: failure.err})
		return true
	}
	if !provisional {
		q.search.Observe(ctx, payload)
		s.replayOutput.Observe(payload)
		if kind == "response.created" {
			q.instructions.Observe(s.instructionChain(), s.conn, payload)
		}
	}
	if !s.established && kind != "" && kind != "error" {
		helps.ReleaseRequestBodyAfterStreamEstablished(ctx, s.opts)
		s.established = true
	}
	if q.video != nil {
		restored, err := q.video.RestoreEvent(client)
		if err != nil {
			s.reject(ctx, "client_video", err)
			return true
		}
		if restored == nil {
			return false
		}
		client = restored
	}
	terminal := controlEnd || isCodexSuccessfulCompletion(payload) || helps.IsCodexPartialResponse(payload)
	if terminal {
		payload, client = s.settleUsage(payload, client, controlEnd, progress)
	} else if !provisional && s.repairOutputIDs && kind == "response.output_item.done" {
		helps.CollectCodexOutputIdentity(payload, s.outputIdentities)
	}
	if !s.translate(ctx, client) {
		s.terminateReason, s.terminateErr = "context_done", ctx.Err()
		return true
	}
	return terminal && s.finishResponse(ctx, payload, controlEnd, progress)
}

func (s *codexWSStream) handleControl(ctx context.Context, kind string, payload []byte, progress cliproxyexecutor.WebsocketProgress, action cliproxyexecutor.WebsocketFrameAction) bool {
	if action == cliproxyexecutor.WebsocketLateSteerAccepted {
		// Keep response timing. An idle steer owns its dispatcher's diagnostics.
		if s.detachedSteer {
			diagnostics := s.turn.SteerDiagnostics()
			s.reportCtx = cliproxyexecutor.WithRequestExecutionDiagnostics(s.reportCtx, diagnostics)
			s.current.SetExecutionDiagnostics(diagnostics)
		}
		s.current.SetCodexSteer(progress.SteerReasoning)
		s.current.MarkCodexFrameSent()
		s.session.inheritUsageEffort(s.conn, s.current, nil, s.turn.AcceptedSteerParent())
	}
	helps.AppendAPIWebsocketResponse(ctx, s.executor.cfg, payload)
	if progress.Finished && kind == "response.steer.failed" {
		s.captured.Terminal("failed")
	}
	if !s.send(ctx, cliproxyexecutor.StreamChunk{Payload: encodeCodexWebsocketFrame(payload)}) {
		s.terminateErr = ctx.Err()
		return true
	}
	return progress.Finished
}

func (s *codexWSStream) advanceSteer(ctx context.Context, progress cliproxyexecutor.WebsocketProgress) {
	if s.initialSteer {
		s.initialSteer = false
		s.current.SetCodexSteer(progress.SteerReasoning)
	} else {
		s.detachedSteer = true
		s.reportCtx = logging.WithRequestID(ctx, logging.GenerateRequestID())
		s.reportCtx = usage.WithCorrelation(s.reportCtx, progress.CorrelationIDs)
		s.reportCtx = cliproxyexecutor.WithRequestExecutionDiagnostics(s.reportCtx, s.turn.SteerDiagnostics())
		s.current = helps.NewUsageReporter(s.reportCtx, s.executor.Identifier(), s.request.baseModel, s.auth, true)
		s.current.SetRequestUsageOutcome(nil)
		s.current.SetCodexSteerSuccessor(s.bodies.client.Bytes(), progress.SteerReasoning)
		if s.controls.tierSource != "" {
			s.current.SetSteerServiceTier(s.controls.tierSource, progress.SteerTier)
		}
		s.current.StartResponseTTFT()
	}
	s.current.MarkCodexFrameSent()
	if parent := s.turn.AcceptedSteerParent(); parent != "" {
		s.session.inheritUsageEffort(s.conn, s.current, nil, parent)
	}
	clear(s.outputIdentities)
	s.replayOutput = helps.NewCodexReasoningReplayCollector(s.request.replay)
	s.translation = nil
}

func (s *codexWSStream) settleUsage(payload, client []byte, controlEnd bool, progress cliproxyexecutor.WebsocketProgress) ([]byte, []byte) {
	if s.captured != nil && !progress.Continue {
		switch {
		case controlEnd && progress.Interrupted:
			s.captured.Finish(context.Canceled)
		case gjson.GetBytes(payload, "type").Str == "response.incomplete":
			s.captured.Terminal("incomplete")
		}
	}
	if s.repairOutputIDs && s.request.video == nil {
		payload = helps.HydrateCodexOutputItemIDs(payload, s.outputIdentities)
		client = applyCodexIdentityExposeResponsePayload(payload, s.request.identity)
	}
	if controlEnd {
		if progress.Interrupted {
			cliproxyexecutor.ObserveWSRecovery(s.reportCtx, 0, cliproxyexecutor.WSInterruptRequested)
		}
		if detail, ok := helps.ParseCodexUsage(payload); ok {
			s.current.Observe(detail)
		}
		observeCodexImageToolUsage(s.current, s.bodies.client.Bytes(), payload)
		// The upstream has settled even if downstream delivery blocks.
		s.current.EnsurePublished(s.reportCtx)
	} else {
		publishCodexStreamUsage(s.current, s.bodies.client.Bytes(), payload)
	}
	return payload, client
}

func (s *codexWSStream) translate(ctx context.Context, client []byte) bool {
	q := &s.request
	client = q.tools.Rewrite(client)
	var line []byte
	if q.from == sdktranslator.FormatOpenAIResponse {
		if s.repairOutputIDs {
			client = helps.EnsureResponsesUsageDetails(client)
		}
		line = encodeCodexWebsocketFrame(client)
	} else {
		line = encodeCodexWebsocketAsSSE(client)
	}
	chunks := sdktranslator.TranslateStream(ctx, q.to, q.from, q.model, s.bodies.original.Bytes(), s.bodies.client.Bytes(), line, &s.translation)
	for _, chunk := range s.claudeInputTokens.Apply(chunks) {
		if !s.send(ctx, cliproxyexecutor.StreamChunk{Payload: chunk}) {
			return false
		}
	}
	return true
}

func (s *codexWSStream) finishResponse(ctx context.Context, payload []byte, controlEnd bool, progress cliproxyexecutor.WebsocketProgress) bool {
	// An interrupted parent is not reusable. A steered parent may supply
	// the effort or observed deadline to its accepted successor.
	if (!controlEnd || progress.Continue) && ctx.Err() == nil {
		s.session.rememberUsageEffort(s.conn, s.current, payload)
	}
	if ctx.Err() == nil && isCodexSuccessfulCompletion(payload) {
		s.request.instructions.Observe(s.instructionChain(), s.conn, payload)
		s.session.commitMultiAgentResponseForConn(s.conn, s.request.tools)
	}
	if !controlEnd {
		s.current.EnsurePublished(s.reportCtx)
	}
	if progress.Continue {
		return false
	}
	if metadataBool(s.opts.Metadata, cliproxyexecutor.StreamTerminalMarkerMetadataKey) && !s.send(ctx, cliproxyexecutor.SuccessfulStreamTerminalChunk()) {
		s.terminateReason, s.terminateErr = "context_done", ctx.Err()
		return true
	}
	if isCodexSuccessfulCompletion(payload) {
		s.replayOutput.Commit(ctx, payload)
	}
	return true
}
