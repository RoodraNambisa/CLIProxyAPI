package executor

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
)

// Text streaming alone owns the upstream response and accumulator. All
// late work reads attempt-local fields already copied into prepared.
func (e *ChatGPTWebExecutor) streamChatGPTWebConversation(
	ctx context.Context,
	auth *cliproxyauth.Auth,
	client *chatgptwebauth.Client,
	credential *chatgptwebauth.Credential,
	prepared *chatGPTWebPreparedRequest,
	reporter *helps.UsageReporter,
) (*cliproxyexecutor.StreamResult, error) {
	response, accumulator, errOpen := e.openChatGPTWebConversation(ctx, client, credential, prepared)
	if errOpen != nil {
		prepared.discardUsageProjection()
		e.finishChatGPTWebRuntimeClient(ctx, auth, credential, client)
		return nil, errOpen
	}
	headers := cloneChatGPTWebHeaders(response.Header)
	if prepared.requestUsageOutcome != nil {
		prepared.requestUsageOutcome.AcceptStreamAttempt(cliproxyexecutor.RequestUsageAttemptFromContext(ctx))
	}
	out := make(chan cliproxyexecutor.StreamChunk, cliproxyexecutor.StreamBufferSize)
	go func() {
		defer close(out)
		defer prepared.discardUsageProjection()
		defer e.finishChatGPTWebRuntimeClient(ctx, auth, credential, client)
		defer func() {
			if errClose := response.Body.Close(); errClose != nil {
				log.Errorf("chatgpt web executor: close response body: %v", errClose)
			}
		}()
		if !sendChatGPTWebStreamChunk(ctx, out, cliproxyexecutor.BootstrapCommitStreamChunk()) {
			publishChatGPTWebStreamFailure(ctx, reporter, prepared.executionDiagnostics, chatGPTWebStreamDeliveryError(ctx))
			return
		}
		responseID := "resp_" + strings.ReplaceAll(uuid.NewString(), "-", "")
		messageID := "msg_" + strings.ReplaceAll(uuid.NewString(), "-", "")
		sequencer := &chatGPTWebEventSequencer{}
		var param any
		emit := func(event []byte) bool {
			event = sequencer.Next(event)
			chunks := sdktranslator.TranslateStream(ctx, sdktranslator.FormatCodex, prepared.responseFormat, prepared.routeModel,
				prepared.originalPayload, prepared.canonicalBody, append([]byte("data: "), event...), &param)
			for _, chunk := range chunks {
				chunk = chatGPTWebTrustedSSEFrame(chunk, prepared.trustUpstreamSSE)
				if !sendChatGPTWebStreamChunk(ctx, out, cliproxyexecutor.StreamChunk{Payload: chunk}) {
					return false
				}
			}
			return true
		}
		started := false
		emitStart := func() bool {
			if started {
				return true
			}
			if !emit(buildChatGPTWebCreatedEvent(responseID, prepared.routeModel)) {
				return false
			}
			if !emit(buildChatGPTWebInProgressEvent(responseID, prepared.routeModel)) {
				return false
			}
			for _, event := range buildChatGPTWebMessageAddedEvents(responseID, messageID, 0) {
				if !emit(event) {
					return false
				}
			}
			started = true
			return true
		}

		deltaCh := make(chan string)
		resultCh := make(chan error, 1)
		go func() {
			errConsume := consumeChatGPTWebConversation(ctx, response.Body, accumulator, func(delta string) bool {
				if ctx == nil {
					deltaCh <- delta
					return true
				}
				select {
				case deltaCh <- delta:
					return true
				case <-ctx.Done():
					return false
				}
			})
			resultCh <- errConsume
		}()

		heartbeat := time.NewTimer(e.streamInitialWait)
		defer heartbeat.Stop()
		var contextDone <-chan struct{}
		if ctx != nil {
			contextDone = ctx.Done()
		}
		for {
			select {
			case delta := <-deltaCh:
				if !emitStart() || !emit(buildChatGPTWebTextDeltaEvent(responseID, messageID, 0, delta)) {
					publishChatGPTWebStreamFailure(ctx, reporter, prepared.executionDiagnostics, chatGPTWebStreamDeliveryError(ctx))
					return
				}
			case errConsume := <-resultCh:
				if challengeErr := chatGPTWebStreamChallengeError(response); challengeErr != nil {
					errConsume = challengeErr
				}
				if errConsume != nil {
					errConsume = chatGPTWebCommittedRequestError(ctx, chatGPTWebUpstreamProtocolError(ctx, errConsume))
					errConsume = e.handleChatGPTWebRuntimeLifecycleError(ctx, auth, errConsume)
					logChatGPTWebSafeDiagnostic(ctx, auth, errConsume)
					publishChatGPTWebStreamFailure(ctx, reporter, prepared.executionDiagnostics, errConsume)
					_ = sendChatGPTWebStreamChunk(ctx, out, cliproxyexecutor.StreamChunk{Err: errConsume})
					return
				}
				if !emitStart() {
					publishChatGPTWebStreamFailure(ctx, reporter, prepared.executionDiagnostics, chatGPTWebStreamDeliveryError(ctx))
					return
				}
				text := accumulator.Text()
				usage := e.completeChatGPTWebUsage(prepared, text, nil)
				terminalEvents := buildChatGPTWebTerminalEvents(responseID, messageID, prepared.routeModel, text, nil, "", false, usage)
				for _, event := range terminalEvents {
					if !emit(event) {
						publishChatGPTWebStreamFailure(ctx, reporter, prepared.executionDiagnostics, chatGPTWebStreamDeliveryError(ctx))
						return
					}
				}
				publishChatGPTWebTerminalUsage(ctx, reporter, prepared, terminalEvents[len(terminalEvents)-1])
				if prepared.terminalMarker {
					_ = sendChatGPTWebStreamChunk(ctx, out, cliproxyexecutor.SuccessfulStreamTerminalChunk())
				}
				return
			case <-heartbeat.C:
				if !e.sendStreamHeartbeat(ctx, prepared, out, heartbeat) {
					publishChatGPTWebStreamFailure(ctx, reporter, prepared.executionDiagnostics, chatGPTWebStreamDeliveryError(ctx))
					return
				}
			case <-contextDone:
				publishChatGPTWebStreamFailure(ctx, reporter, prepared.executionDiagnostics, chatGPTWebStreamDeliveryError(ctx))
				return
			}
		}
	}()
	return &cliproxyexecutor.StreamResult{Headers: headers, Chunks: out}, nil
}
