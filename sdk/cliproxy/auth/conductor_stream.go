package auth

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

const streamDiscardDrainTimeout = time.Second

func discardStreamChunks(ctx context.Context, ch <-chan cliproxyexecutor.StreamChunk) <-chan struct{} {
	return discardStreamChunksWithin(ctx, ch, streamDiscardDrainTimeout)
}

func discardStreamChunksWithin(ctx context.Context, ch <-chan cliproxyexecutor.StreamChunk, timeout time.Duration) <-chan struct{} {
	done := make(chan struct{})
	if ch == nil {
		close(done)
		return done
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil || timeout <= 0 {
		close(done)
		return done
	}
	go func() {
		defer close(done)
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				return
			case _, ok := <-ch:
				if !ok {
					return
				}
			}
		}
	}()
	return done
}

type streamBootstrapError struct {
	cause   error
	headers http.Header
}

// Stream feedback keeps the provider's public summary and the original 403
// classification. Never collect diagnostic bodies or credential metadata here.
func streamFeedbackError(err error) *Error {
	status := statusCodeFromError(err)
	return &Error{
		HTTPStatus:            status,
		Code:                  executionResultErrorCode(err),
		signatureBlockChecked: status == http.StatusForbidden,
		Message:               err.Error(),
	}
}

func cloneHTTPHeader(headers http.Header) http.Header {
	if headers == nil {
		return nil
	}
	return headers.Clone()
}

func newStreamBootstrapError(err error, headers http.Header) error {
	if err == nil {
		return nil
	}
	return &streamBootstrapError{
		cause:   err,
		headers: cloneHTTPHeader(headers),
	}
}

func (e *streamBootstrapError) Error() string {
	if e == nil || e.cause == nil {
		return ""
	}
	return e.cause.Error()
}

func (e *streamBootstrapError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

func (e *streamBootstrapError) Headers() http.Header {
	if e == nil {
		return nil
	}
	return cloneHTTPHeader(e.headers)
}

func streamErrorResult(headers http.Header, err error) *cliproxyexecutor.StreamResult {
	ch := make(chan cliproxyexecutor.StreamChunk, 1)
	ch <- cliproxyexecutor.StreamChunk{Err: err}
	close(ch)
	return &cliproxyexecutor.StreamResult{
		Headers: cloneHTTPHeader(headers),
		Chunks:  ch,
	}
}

func validateStreamResult(result *cliproxyexecutor.StreamResult, err error) (*cliproxyexecutor.StreamResult, error) {
	if err != nil {
		return result, err
	}
	if result == nil || result.Chunks == nil {
		return result, &Error{Code: "empty_stream", Message: "upstream stream has no source", Retryable: true}
	}
	return result, nil
}

func enqueueTerminalStreamChunk(ctx context.Context, out chan cliproxyexecutor.StreamChunk, chunk cliproxyexecutor.StreamChunk) {
	if ctx == nil {
		out <- chunk
		return
	}
	select {
	case out <- chunk:
	case <-ctx.Done():
	}
}

func readStreamBootstrap(ctx context.Context, ch <-chan cliproxyexecutor.StreamChunk) ([]cliproxyexecutor.StreamChunk, bool, error) {
	const maxBufferedBytes = 64 << 10

	if ch == nil {
		return nil, true, nil
	}
	buffered := make([]cliproxyexecutor.StreamChunk, 0, 1)
	var payload bytes.Buffer
	for {
		var (
			chunk cliproxyexecutor.StreamChunk
			ok    bool
		)
		if ctx != nil {
			select {
			case <-ctx.Done():
				return nil, false, ctx.Err()
			case chunk, ok = <-ch:
			}
		} else {
			chunk, ok = <-ch
		}
		if !ok {
			return buffered, true, nil
		}
		if chunk.Err != nil {
			return nil, false, chunk.Err
		}
		buffered = append(buffered, chunk)
		if cliproxyexecutor.IsSuccessfulStreamTerminalChunk(chunk) {
			return buffered, true, nil
		}
		if cliproxyexecutor.IsBootstrapCommitStreamChunk(chunk) {
			return buffered, false, nil
		}
		if len(chunk.Payload) > maxBufferedBytes-payload.Len() {
			buffered = append(buffered, cliproxyexecutor.BootstrapCommitStreamChunk())
			return buffered, false, nil
		}
		appendStreamBootstrapPayload(&payload, chunk.Payload)
		if streamBootstrapPayloadHasSemanticPayload(payload.Bytes()) {
			return buffered, false, nil
		}
	}
}

func streamBootstrapHasSemanticPayload(chunks []cliproxyexecutor.StreamChunk) bool {
	var payload bytes.Buffer
	for _, chunk := range chunks {
		appendStreamBootstrapPayload(&payload, chunk.Payload)
	}
	return streamBootstrapPayloadHasSemanticPayload(payload.Bytes())
}

func streamBootstrapHasSuccessfulTerminal(chunks []cliproxyexecutor.StreamChunk) bool {
	for _, chunk := range chunks {
		if cliproxyexecutor.IsSuccessfulStreamTerminalChunk(chunk) {
			return true
		}
	}
	return false
}

func appendStreamBootstrapPayload(payload *bytes.Buffer, chunk []byte) {
	if payload == nil || len(chunk) == 0 {
		return
	}
	if streamBootstrapNeedsLineBreak(payload.Bytes(), chunk) {
		payload.WriteByte('\n')
	}
	payload.Write(chunk)
}

func streamBootstrapNeedsLineBreak(pending, chunk []byte) bool {
	if len(pending) == 0 || len(chunk) == 0 ||
		bytes.HasSuffix(pending, []byte("\n")) || bytes.HasSuffix(pending, []byte("\r")) ||
		chunk[0] == '\n' || chunk[0] == '\r' {
		return false
	}
	trimmed := bytes.TrimLeft(chunk, " \t")
	for _, prefix := range [][]byte{[]byte("data:"), []byte("event:"), []byte("id:"), []byte("retry:"), []byte(":")} {
		if bytes.HasPrefix(trimmed, prefix) {
			return true
		}
	}
	return false
}

func streamBootstrapPayloadHasSemanticPayload(payload []byte) bool {
	for _, line := range bytes.Split(payload, []byte{'\n'}) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 || line[0] == ':' {
			continue
		}
		return true
	}
	return false
}

func (m *Manager) wrapStreamResult(ctx, resultCtx context.Context, auth *Auth, affinityProviders []string, provider, routeModel, resultModel string, opts cliproxyexecutor.Options, headers http.Header, buffered []cliproxyexecutor.StreamChunk, remaining <-chan cliproxyexecutor.StreamChunk, aliasResult OAuthModelAliasResult, onDone func() bool) *cliproxyexecutor.StreamResult {
	finishAdmission := opts.AuthRequestSlot.TransferReservation()
	releaseLogicalStream := retainLogicalStream(resultCtx)
	out := make(chan cliproxyexecutor.StreamChunk, cliproxyexecutor.StreamBufferSize)
	releaseProducer := claimResultPersistenceProducer(resultCtx)
	go func() {
		defer releaseLogicalStream()
		defer finishManagedLogical(resultCtx)
		defer finishAdmission()
		defer releaseProducer()
		if resultCtx == nil {
			resultCtx = context.Background()
		}
		var runtimeDone <-chan struct{}
		if ctx != nil {
			runtimeDone = ctx.Done()
		}
		released := false
		retiredAtRelease := false
		finishLease := func() bool {
			if !released {
				released = true
				if onDone != nil {
					retiredAtRelease = onDone()
				}
			}
			return retiredAtRelease
		}
		retiredErrorSent := false
		terminalSent := false
		emitRetiredError := func() {
			if retiredErrorSent {
				return
			}
			retiredErrorSent = true
			publishErrorResponseSourceMetadata(opts.Metadata, errorResponseSourceForAuth(auth, provider))
			enqueueTerminalStreamChunk(resultCtx, out, cliproxyexecutor.StreamChunk{Err: runtimeAuthInstanceRetiredError()})
		}
		defer func() {
			retiredAtFinish := finishLease()
			if timeout := cliproxyexecutor.ImageRequestContextError(ctx, nil); timeout != nil {
				requestcapture.StreamFailed(ctx, timeout)
				timeout = withAuthErrorResponseSource(timeout, auth, provider)
				m.recordExecutionResultMetrics(opts, timeout)
				opts.UsageOutcome.FinalizeFailure()
				select {
				case out <- cliproxyexecutor.StreamChunk{Err: timeout}:
				default:
				}
			}
			if !terminalSent && (retiredAtFinish || runtimeAuthInstanceRetiredContext(ctx)) {
				emitRetiredError()
			}
			close(out)
		}()
		var failed bool
		forward := true
		var rewriter *StreamRewriter
		if !cliproxyexecutor.SingleAttempt(ctx) && aliasResult.ForceMapping && strings.TrimSpace(aliasResult.OriginalAlias) != "" {
			rewriter = NewStreamRewriter(StreamRewriteOptions{RewriteModel: aliasResult.OriginalAlias, OnRewrite: func(string) { opts.ResponseGuard.SetClientModel(aliasResult.OriginalAlias, false, 0) }})
		}
		if rewrite := m.responseModelRewriteOptions(ctx, auth, opts, true); rewrite != nil {
			rewriter = NewStreamRewriter(*rewrite)
		}
		var guardModelObserver *StreamRewriter
		if _, active := opts.ResponseGuard.Snapshot(); active {
			guardModelObserver = NewStreamRewriter(StreamRewriteOptions{StrictModelFields: true, OnModel: func(model string) { opts.ResponseGuard.SetClientModel(model, false, 0) }})
		}
		send := func(chunk cliproxyexecutor.StreamChunk, retiredChunk bool) bool {
			select {
			case <-resultCtx.Done():
				forward = false
				return false
			case out <- chunk:
				if guardModelObserver != nil && chunk.Err == nil {
					_ = guardModelObserver.RewriteChunk(chunk.Payload)
				}
				if retiredChunk {
					retiredErrorSent = true
				}
				return true
			}
		}
		emit := func(chunk cliproxyexecutor.StreamChunk) bool {
			chunk.Err = cliproxyexecutor.ImageRequestContextError(ctx, chunk.Err)
			if cliproxyexecutor.IsSuccessfulStreamTerminalChunk(chunk) {
				if tail := finishForceMappedStreamChunks(rewriter); len(tail) > 0 {
					rewriter = nil
					if !send(cliproxyexecutor.StreamChunk{Payload: tail}, false) {
						return false
					}
				}
				terminalSent = true
				return true
			}
			retiredChunk := false
			if chunk.Err != nil && !failed {
				requestcapture.StreamFailed(ctx, chunk.Err)
				failed = true
				if runtimeAuthInstanceRetiredContext(ctx) {
					retiredChunk = true
					chunk.Err = runtimeAuthInstanceRetiredError()
				} else {
					chunk.Err = m.reportProxyFailure(resultCtx, auth, chunk.Err)
					chunk.Err = recordExecutionAttemptError(ctx, auth, provider, chunk.Err)
					if strings.EqualFold(strings.TrimSpace(provider), "chatgpt-web") && isChatGPTWebAuthenticationRecoveryError(chunk.Err) {
						chunk.Err = m.wrapChatGPTWebUnauthorizedRequestError(resultCtx, auth, chunk.Err)
						triggerChatGPTWebUnauthorizedRequestRefresh(chunk.Err)
					}
				}
				m.projectFailedImageGenerationQuota(
					resultCtx,
					auth,
					provider,
					executionResultModelForError(resultModel, chunk.Err),
					opts,
				)
				if !runtimeAuthInstanceRetiredContext(ctx) && !videoRoute(opts).stopped(ctx, chunk.Err) && !skipAuthResultForError(chunk.Err) {
					result := resultForAuth(auth, provider, executionResultModelForError(resultModel, chunk.Err), false)
					result.Error = streamFeedbackError(chunk.Err)
					result.RetryAfter = retryAfterFromError(chunk.Err)
					result.availabilityNeutral = isResponsesCompactAvailabilityNeutralError(opts, chunk.Err)
					action, matchedAction := m.matchRequestScopedErrorAction(ctx, auth, opts, chunk.Err)
					applyRequestScopedActionToResult(action, matchedAction, &result)
					m.markExecutionResult(resultCtx, result, opts)
					chunk.Err = wrapRequestScopedAction(chunk.Err, action, matchedAction)
					if cliproxyexecutor.DownstreamWebsocket(ctx) {
						m.observeWebsocketFailure(ctx, affinityProviders, routeModel, opts, auth.ID, chunk.Err, m.strictSessionAffinityForRequest(ctx, cliproxyexecutor.Request{Model: routeModel}, opts))
					}
				}
			}
			if !forward {
				return false
			}
			if chunk.Err != nil {
				publishErrorResponseSourceMetadata(opts.Metadata, errorResponseSourceForAuth(auth, provider))
			}
			if chunk.Err == nil && len(chunk.Payload) > 0 {
				payload := rewriteForceMappedStreamChunk(rewriter, chunk.Payload)
				if len(payload) == 0 {
					return true
				}
				chunk.Payload = payload
			}
			if chunk.Err != nil {
				terminalSent = true
			}
			return send(chunk, retiredChunk)
		}
		for _, chunk := range buffered {
			if ok := emit(chunk); !ok {
				discardStreamChunks(resultCtx, remaining)
				return
			}
			if terminalSent {
				discardStreamChunks(resultCtx, remaining)
				goto streamDone
			}
		}
		for {
			var (
				chunk cliproxyexecutor.StreamChunk
				ok    bool
			)
			select {
			case chunk, ok = <-remaining:
			default:
				select {
				case <-resultCtx.Done():
					discardStreamChunks(resultCtx, remaining)
					return
				case <-runtimeDone:
					select {
					case chunk, ok = <-remaining:
					default:
						discardStreamChunks(resultCtx, remaining)
						return
					}
				case chunk, ok = <-remaining:
				}
			}
			if !ok {
				break
			}
			if ok := emit(chunk); !ok {
				discardStreamChunks(resultCtx, remaining)
				return
			}
			if terminalSent {
				discardStreamChunks(resultCtx, remaining)
				goto streamDone
			}
		}
		if tail := finishForceMappedStreamChunks(rewriter); len(tail) > 0 {
			rewriter = nil
			if ok := emit(cliproxyexecutor.StreamChunk{Payload: tail}); !ok {
				return
			}
		}
	streamDone:
		ctxErr := error(nil)
		if ctx != nil {
			ctxErr = ctx.Err()
		}
		retiredAtFinish := finishLease()
		if !terminalSent && (retiredAtFinish || runtimeAuthInstanceRetiredContext(ctx)) {
			emitRetiredError()
			return
		}
		if ctxErr != nil {
			return
		}
		if !failed && !retiredAtFinish && !runtimeAuthInstanceRetiredContext(ctx) {
			m.markExecutionResult(resultCtx, successfulExecutionResultForAuth(auth, provider, resultModel, opts))
			m.bindSessionAffinity(resultCtx, affinityProviders, routeModel, opts, auth)
		}
	}()
	return &cliproxyexecutor.StreamResult{Headers: headers, Chunks: out}
}

func (m *Manager) executeStreamWithModelPool(ctx, resultCtx context.Context, executor ProviderExecutor, auth *Auth, affinityProviders []string, provider string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, routeModel string, execModels []string, pooled bool, aliasResult OAuthModelAliasResult, onDone func() bool, snapshots ...*modelRoutingSnapshot) (*cliproxyexecutor.StreamResult, error) {
	if executor == nil {
		return nil, &Error{Code: "executor_not_found", Message: "executor not registered"}
	}
	routing := m.modelRoutingForAttempt(snapshots)
	var lastErr error
	for idx, execModel := range execModels {
		if !requestBodyReplayable(ctx, opts) {
			if lastErr != nil {
				return nil, lastErr
			}
			return nil, &Error{Code: "request_body_released", Message: "request body released; retry disabled"}
		}
		if idx > 0 {
			if errLimit := m.acquireAdditionalAuthRequest(auth, executor, opts.AuthRequestSlot); errLimit != nil {
				return nil, errLimit
			}
		}
		resultModel := m.modelResolver(routing).stateModelForExecution(auth, routeModel, execModel, pooled)
		execReq := req
		execReq.Model = execModel
		execReq = attachResolvedAPIKeyModelInfo(m.scope, routing, execReq, auth, effectiveExecutionRouteModel(routeModel, opts), execModel)
		releaseMu := sync.Mutex{}
		execOpts := opts
		replayOpts := cliproxyexecutor.Options{Alt: opts.Alt, Metadata: opts.Metadata}
		unregisterRelease := registerRequestBodyReleaseCallback(ctx, opts, func([]byte) {
			releaseMu.Lock()
			defer releaseMu.Unlock()
			req.Payload = nil
			execReq.Payload = nil
			opts.OriginalRequest = nil
			execOpts.OriginalRequest = nil
		})
		if !requestBodyReplayable(ctx, replayOpts) {
			unregisterRelease()
			if lastErr != nil {
				return nil, lastErr
			}
			return nil, &Error{Code: "request_body_released", Message: "request body released; retry disabled"}
		}
		attemptCtx, usageAttempt := cliproxyexecutor.WithRequestUsageAttempt(ctx)
		attemptCtx = cliproxyexecutor.WithUpstreamAttemptSlot(attemptCtx, execOpts.AuthRequestSlot)
		execOpts = m.withResponseGuardAttempt(attemptCtx, auth, execReq, execOpts)
		attemptCtx = cliproxyexecutor.WithResponseGuardAttempt(attemptCtx, execOpts.ResponseGuard)
		opts.ResponseGuard = execOpts.ResponseGuard
		if turn := cliproxyexecutor.WebsocketTurnFromContext(attemptCtx); turn != nil {
			recovery := ""
			if turn.PreviousAuthID != "" && turn.PreviousAuthID != auth.ID {
				recovery = "switched"
			}
			cliproxyexecutor.ObserveWSTransport(attemptCtx, "websocket", "", turn.Transfer, "", recovery)
			cliproxyexecutor.ObserveWSRecovery(attemptCtx, turn.RecoveryReason, 0)
		}
		attemptCtx, captureAttempt := requestcapture.WithAttempt(attemptCtx, auth.Index, auth.Provider, execReq.Model)
		streamResult, errStream := executeProviderStream(attemptCtx, executor, auth, execReq, execOpts)
		streamResult, errStream = validateStreamResult(streamResult, errStream)
		captureAttempt.End(errStream)
		errStream = recordExecutionAttemptError(attemptCtx, auth, provider, errStream)
		if errStream != nil {
			unregisterRelease()
			if videoRoute(opts).stopped(ctx, errStream) {
				return nil, errStream
			}
			if errCtx := ctx.Err(); errCtx != nil {
				return nil, errCtx
			}
			if cliproxyexecutor.IsImageExecutionCapacityError(errStream) {
				return nil, errStream
			}
			errStream = m.reportProxyFailure(ctx, auth, errStream)
			m.projectFailedImageGenerationQuota(ctx, auth, provider, executionResultModelForError(resultModel, errStream), opts)
			result := resultForAuth(auth, provider, executionResultModelForError(resultModel, errStream), false)
			result.Error = streamFeedbackError(errStream)
			result.RetryAfter = retryAfterFromError(errStream)
			result.availabilityNeutral = isResponsesCompactAvailabilityNeutralError(opts, errStream)
			action, matchedAction := m.matchRequestScopedErrorAction(ctx, auth, replayOpts, errStream)
			applyRequestScopedActionToResult(action, matchedAction, &result)
			if !skipAuthResultForError(errStream) && (matchedAction || !deferUnauthorizedStreamResult(auth, errStream)) {
				m.markExecutionResult(ctx, result, replayOpts)
			}
			errStream = wrapRequestScopedAction(errStream, action, matchedAction)
			if cliproxyexecutor.SingleAttempt(ctx) || isResponsesCompactRequestFaultError(opts, errStream) || m.isRequestInvalidError(errStream, ctx) {
				return nil, errStream
			}
			lastErr = errStream
			if cliproxyexecutor.IsResponseGuardError(errStream) || (provider == "chatgpt-web" && isUnauthorizedError(errStream)) {
				return nil, errStream
			}
			if !requestBodyReplayable(ctx, replayOpts) {
				return nil, errStream
			}
			continue
		}
		buffered, closed, bootstrapErr := readStreamBootstrap(ctx, streamResult.Chunks)
		requestcapture.StreamFailed(attemptCtx, bootstrapErr)
		bootstrapErr = recordExecutionAttemptError(attemptCtx, auth, provider, bootstrapErr, streamResult.Headers)
		unregisterRelease()
		releaseMu.Lock()
		wrapOpts := opts
		releaseMu.Unlock()
		if bootstrapErr != nil {
			if videoRoute(opts).stopped(ctx, bootstrapErr) {
				discardStreamChunks(ctx, streamResult.Chunks)
				return nil, bootstrapErr
			}
			if errCtx := ctx.Err(); errCtx != nil {
				discardStreamChunks(ctx, streamResult.Chunks)
				return nil, errCtx
			}
			bootstrapErr = m.reportProxyFailure(ctx, auth, bootstrapErr)
			m.projectFailedImageGenerationQuota(ctx, auth, provider, executionResultModelForError(resultModel, bootstrapErr), opts)
			action, matchedAction := m.matchRequestScopedErrorAction(ctx, auth, replayOpts, bootstrapErr)
			bootstrapErr = wrapRequestScopedAction(bootstrapErr, action, matchedAction)
			if cliproxyexecutor.SingleAttempt(ctx) || isResponsesCompactRequestFaultError(opts, bootstrapErr) || m.isRequestInvalidError(bootstrapErr, ctx) {
				result := resultForAuth(auth, provider, executionResultModelForError(resultModel, bootstrapErr), false)
				result.Error = streamFeedbackError(bootstrapErr)
				result.RetryAfter = retryAfterFromError(bootstrapErr)
				result.availabilityNeutral = isResponsesCompactAvailabilityNeutralError(opts, bootstrapErr)
				applyRequestScopedActionToResult(action, matchedAction, &result)
				if !skipAuthResultForError(bootstrapErr) && (matchedAction || !deferUnauthorizedStreamResult(auth, bootstrapErr)) {
					m.markExecutionResult(ctx, result, replayOpts)
				}
				discardStreamChunks(ctx, streamResult.Chunks)
				if matchedAction {
					return nil, newStreamBootstrapError(bootstrapErr, streamResult.Headers)
				}
				return nil, bootstrapErr
			}
			if idx < len(execModels)-1 && requestBodyReplayable(ctx, replayOpts) && !(provider == "chatgpt-web" && isUnauthorizedError(bootstrapErr)) {
				result := resultForAuth(auth, provider, executionResultModelForError(resultModel, bootstrapErr), false)
				result.Error = streamFeedbackError(bootstrapErr)
				result.RetryAfter = retryAfterFromError(bootstrapErr)
				result.availabilityNeutral = isResponsesCompactAvailabilityNeutralError(opts, bootstrapErr)
				applyRequestScopedActionToResult(action, matchedAction, &result)
				if !skipAuthResultForError(bootstrapErr) && (matchedAction || !deferUnauthorizedStreamResult(auth, bootstrapErr)) {
					m.markExecutionResult(ctx, result, replayOpts)
				}
				discardStreamChunks(ctx, streamResult.Chunks)
				lastErr = bootstrapErr
				continue
			}
			result := resultForAuth(auth, provider, executionResultModelForError(resultModel, bootstrapErr), false)
			result.Error = streamFeedbackError(bootstrapErr)
			result.RetryAfter = retryAfterFromError(bootstrapErr)
			result.availabilityNeutral = isResponsesCompactAvailabilityNeutralError(opts, bootstrapErr)
			applyRequestScopedActionToResult(action, matchedAction, &result)
			if !skipAuthResultForError(bootstrapErr) && (matchedAction || !deferUnauthorizedStreamResult(auth, bootstrapErr)) {
				m.markExecutionResult(ctx, result, replayOpts)
			}
			discardStreamChunks(ctx, streamResult.Chunks)
			return nil, newStreamBootstrapError(bootstrapErr, streamResult.Headers)
		}

		if closed && !streamBootstrapHasSemanticPayload(buffered) && !streamBootstrapHasSuccessfulTerminal(buffered) {
			if errCtx := ctx.Err(); errCtx != nil {
				return nil, errCtx
			}
			emptyErr := &Error{Code: "empty_stream", Message: "upstream stream closed before first payload", Retryable: true}
			result := resultForAuth(auth, provider, resultModel, false)
			result.Error = emptyErr
			result.availabilityNeutral = isResponsesCompactAvailabilityNeutralError(opts, emptyErr)
			m.markExecutionResult(ctx, result, replayOpts)
			requestcapture.StreamFailed(attemptCtx, emptyErr)
			observedEmptyErr := recordExecutionAttemptError(attemptCtx, auth, provider, emptyErr, streamResult.Headers)
			if idx < len(execModels)-1 && requestBodyReplayable(ctx, replayOpts) {
				lastErr = observedEmptyErr
				continue
			}
			return nil, newStreamBootstrapError(observedEmptyErr, streamResult.Headers)
		}

		remaining := streamResult.Chunks
		if closed {
			closedCh := make(chan cliproxyexecutor.StreamChunk)
			close(closedCh)
			remaining = closedCh
		}
		opts.UsageOutcome.AcceptStreamAttempt(usageAttempt)
		return m.wrapStreamResult(attemptCtx, resultCtx, auth.Clone(), affinityProviders, provider, routeModel, resultModel, wrapOpts, streamResult.Headers, buffered, remaining, aliasResult, onDone), nil
	}
	if lastErr == nil {
		lastErr = &Error{Code: "auth_not_found", Message: "no upstream model available"}
	}
	return nil, lastErr
}
