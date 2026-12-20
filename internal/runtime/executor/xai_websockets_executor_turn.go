package executor

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func (e *XAIWebsocketsExecutor) executeStreamWithPolicy(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	runtimeCtx, releaseExecution, active := auth.BeginRuntimeExecution(ctx)
	if !active {
		return nil, errXAIWebsocketSessionTerminated
	}
	result, err := e.executeStream(runtimeCtx, auth, req, opts)
	if err != nil || result == nil || result.Chunks == nil {
		if releaseExecution() {
			return nil, errXAIWebsocketSessionTerminated
		}
		return result, err
	}
	out := make(chan cliproxyexecutor.StreamChunk, cliproxyexecutor.StreamBufferSize)
	go relayXAIWebsocketStream(ctx, runtimeCtx, auth, result.Chunks, out, releaseExecution)
	return &cliproxyexecutor.StreamResult{Headers: result.Headers, Chunks: out}, nil
}

func relayXAIWebsocketStream(ctx context.Context, runtimeCtx context.Context, auth *cliproxyauth.Auth, in <-chan cliproxyexecutor.StreamChunk, out chan cliproxyexecutor.StreamChunk, releaseExecution func() bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	if runtimeCtx == nil {
		runtimeCtx = ctx
	}
	retiredErrorSent := false
	terminalSent := false
	defer func() {
		retiredAtRelease := false
		if releaseExecution != nil {
			retiredAtRelease = releaseExecution()
		}
		if (retiredAtRelease || auth.RuntimeInstanceRetired()) && !retiredErrorSent && !terminalSent {
			enqueueXAIWebsocketTerminalChunk(ctx, out, cliproxyexecutor.StreamChunk{Err: errXAIWebsocketSessionTerminated})
		}
		close(out)
	}()

	runtimeDone := runtimeCtx.Done()
	for {
		var (
			chunk cliproxyexecutor.StreamChunk
			ok    bool
		)
		select {
		case chunk, ok = <-in:
		default:
			select {
			case <-ctx.Done():
				discardXAIWebsocketStreamChunks(in)
				return
			case <-runtimeDone:
				select {
				case chunk, ok = <-in:
				default:
					discardXAIWebsocketStreamChunks(in)
					return
				}
			case chunk, ok = <-in:
			}
		}
		if !ok {
			return
		}
		if cliproxyexecutor.IsSuccessfulStreamTerminalChunk(chunk) {
			if !enqueueXAIWebsocketTerminalChunk(ctx, out, chunk) {
				discardXAIWebsocketStreamChunks(in)
				return
			}
			terminalSent = true
			discardXAIWebsocketStreamChunks(in)
			return
		}
		retiredChunk := false
		if chunk.Err != nil && auth.RuntimeInstanceRetired() {
			chunk.Err = errXAIWebsocketSessionTerminated
			retiredChunk = true
		}
		select {
		case out <- chunk:
			terminalSent = chunk.Err != nil
			if retiredChunk {
				retiredErrorSent = true
			}
			if terminalSent {
				discardXAIWebsocketStreamChunks(in)
				return
			}
		case <-ctx.Done():
			discardXAIWebsocketStreamChunks(in)
			return
		}
	}
}

func (e *XAIWebsocketsExecutor) executeStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (_ *cliproxyexecutor.StreamResult, err error) {
	if e == nil || e.XAIExecutor == nil {
		return nil, fmt.Errorf("xai websockets executor: executor is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if selectedAuthInstanceRetired(opts) {
		return nil, errXAIWebsocketSessionTerminated
	}
	if helps.IsXAISpeechModel(req.Model) || opts.SourceFormat.String() == "openai-speech" {
		return nil, statusErr{code: http.StatusBadRequest, skipAuthResult: true, msg: "Grok speech requires /v1/audio/speech"}
	}
	if opts.Alt == "responses/compact" {
		return nil, statusErr{code: http.StatusBadRequest, msg: "streaming not supported for /responses/compact"}
	}
	executionSessionID := executionSessionIDFromOptions(opts)
	turn := cliproxyexecutor.WebsocketTurnFromContext(ctx)
	required := e.requiresConnection(ctx, req, opts)
	if required {
		if executionSessionID == "" || auth == nil || strings.TrimSpace(auth.ID) == "" ||
			turn != nil && turn.PreviousAuthID != "" && turn.PreviousAuthID != auth.ID ||
			xaiInputHasItemType(req.Payload, "compaction_trigger") {
			return nil, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
		}
		ctx = cliproxyexecutor.WithRequiredUpstreamWebsocket(ctx)
	}
	// Keep websocket on the selected API region or relay. The CLI gateway
	// returns 405 for upgrades, so CLI selections use the official API here.
	token, _ := xaiCreds(auth)
	baseURL, err := helps.XAIModelAPIOnlyBaseURL(auth, e.cfg, req.Model)
	if err != nil {
		return nil, statusErr{code: http.StatusBadRequest, msg: err.Error()}
	}

	httpURL := strings.TrimSuffix(baseURL, "/") + "/responses"
	wsURL, err := buildXAIResponsesWebsocketURL(httpURL)
	if err != nil {
		return nil, err
	}
	sess, state, releaseTurn, err := e.acquireWebsocketTurn(ctx, executionSessionID, req, auth, wsURL)
	if err != nil {
		return nil, err
	}
	turnTransferred := false
	defer func() {
		if !turnTransferred {
			releaseTurn()
		}
	}()
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	idMapper := newXAIWebsocketRequestIDMapperForState(state, req.Payload)
	var previousAuthID string
	if sess != nil {
		sess.connMu.Lock()
		previousAuthID = sess.authID
		generation := sess.dialGeneration
		sess.connMu.Unlock()
		if required && (idMapper == nil || generation == 0 || state.responseGeneration(idMapper.downstreamPreviousID) != generation) {
			return nil, cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
		}
	}
	if xaiInputHasItemType(req.Payload, "compaction_trigger") {
		return e.executeCompactionTriggerFromWebsocketContext(ctx, auth, req, opts, idMapper)
	}

	prepared, err := e.prepareResponsesWebsocketRequest(ctx, auth, req, opts)
	if err != nil {
		return nil, err
	}
	reporter := helps.NewExecutorUsageReporter(ctx, e, prepared.baseModel, auth)
	defer reporter.TrackFailure(ctx, &err)
	reporter.SetRequestServiceTierFromPayload(prepared.body)

	wsHeaders := applyXAIWebsocketRequestHeaders(ctx, httpURL, http.Header{}, auth, token, prepared.sessionID, e.cfg)
	helps.NoteXAICompression(ctx, helps.XAICompressionDiagnostic{Enabled: e.cfg != nil && e.cfg.XAI.RequestCompression == "auto", Reason: "websocket"})
	wsHeaders.Set("x-grok-model-override", prepared.baseModel)
	e.applyPreparedXAIHeaders(ctx, auth, wsHeaders, prepared, opts)

	var authID, authLabel, authType, authValue string
	if auth != nil {
		authID = auth.ID
		authLabel = auth.Label
		authType, authValue = auth.AccountInfo()
	}
	if selectedAuthInstanceRetired(opts) {
		return nil, errXAIWebsocketSessionTerminated
	}
	if idMapper != nil {
		prepared.body = idMapper.upstreamRequestPayload(prepared.body)
	}
	wsReqBody := buildXAIWebsocketRequestBody(prepared.body)
	warmupRequest := xaiWebsocketGenerateFalse(wsReqBody)

	wsReqLog := helps.UpstreamRequestLog{
		URL:       wsURL,
		Method:    "WEBSOCKET",
		Headers:   wsHeaders.Clone(),
		Body:      wsReqBody,
		Provider:  e.Identifier(),
		AuthID:    authID,
		AuthLabel: authLabel,
		AuthType:  authType,
		AuthValue: authValue,
	}
	helps.RecordAPIWebsocketRequest(ctx, e.cfg, wsReqLog)
	logXAIWebsocketRequest(ctx, executionSessionID, authID, wsURL, wsReqBody)

	conn, respHS, errDial := e.ensureUpstreamConn(ctx, auth, sess, authID, wsURL, wsHeaders)
	var upstreamHeaders http.Header
	if respHS != nil {
		upstreamHeaders = respHS.Header.Clone()
	}
	if errDial != nil {
		bodyErr := websocketHandshakeBody(respHS)
		if respHS != nil {
			helps.RecordAPIWebsocketUpgradeRejection(ctx, e.cfg, websocketUpgradeRequestLog(wsReqLog), respHS.StatusCode, respHS.Header.Clone(), bodyErr)
		}
		if respHS != nil && respHS.StatusCode > 0 {
			return nil, xaiStatusErrFromResponse(respHS.StatusCode, bodyErr, respHS.Header, time.Now())
		}
		helps.RecordAPIWebsocketError(ctx, e.cfg, "dial", errDial)
		return nil, errDial
	}
	recordAPIWebsocketHandshake(ctx, e.cfg, respHS)
	reporter.StartResponseTTFT()

	var closeSessionless func()
	if sess == nil {
		logXAIWebsocketConnected(executionSessionID, authID, wsURL)
		closeConn := sync.OnceFunc(func() {
			if errClose := conn.Close(); errClose != nil {
				log.WithError(errClose).Debug("xai websockets executor: close request socket")
			}
		})
		stop := context.AfterFunc(ctx, closeConn)
		closeSessionless = func() {
			stop()
			closeConn()
		}
		defer func() {
			if !turnTransferred {
				closeSessionless()
			}
		}()
	}

	var readCh chan codexWebsocketRead
	if sess != nil {
		readCh = make(chan codexWebsocketRead, 4096)
		sess.setActiveForConn(readCh, conn)
	}

	errSend := writeCurrentXAIWebsocketMessage(ctx, auth, sess, conn, wsReqBody)
	if errSend != nil {
		helps.RecordAPIWebsocketError(ctx, e.cfg, "send", errSend)
		if sess != nil {
			sess.clearActiveForConn(readCh, conn)
			if required {
				e.invalidateUpstreamConnWithoutDisconnectNotify(sess, conn, "send_error", errSend)
				return nil, helps.CodexWebsocketReplayError(ctx, errSend)
			}
			e.invalidateUpstreamConn(sess, conn, "send_error", errSend)
			if cliproxyexecutor.SingleAttempt(ctx) {
				return nil, errSend
			}
			if plan := helps.XAIPlanFromOptions(opts); plan != nil {
				plan.ApplyAttemptHeader(wsHeaders)
			}
			connRetry, respHSRetry, errDialRetry := e.ensureUpstreamConn(ctx, auth, sess, authID, wsURL, wsHeaders)
			if errDialRetry != nil || connRetry == nil {
				bodyErrRetry := websocketHandshakeBody(respHSRetry)
				closeHTTPResponseBody(respHSRetry, "xai websockets executor: close handshake response body error")
				helps.RecordAPIWebsocketError(ctx, e.cfg, "dial_retry", errDialRetry)
				sess.clearActive(readCh)
				if respHSRetry != nil && respHSRetry.StatusCode > 0 {
					return nil, xaiStatusErrFromResponse(respHSRetry.StatusCode, bodyErrRetry, respHSRetry.Header, time.Now())
				}
				return nil, errDialRetry
			}
			readCh = make(chan codexWebsocketRead, 4096)
			sess.setActiveForConn(readCh, connRetry)
			wsReqBodyRetry := buildXAIWebsocketRequestBody(prepared.body)
			helps.RecordAPIWebsocketRequest(ctx, e.cfg, helps.UpstreamRequestLog{
				URL:       wsURL,
				Method:    "WEBSOCKET",
				Headers:   wsHeaders.Clone(),
				Body:      wsReqBodyRetry,
				Provider:  e.Identifier(),
				AuthID:    authID,
				AuthLabel: authLabel,
				AuthType:  authType,
				AuthValue: authValue,
			})
			logXAIWebsocketRequest(ctx, executionSessionID, authID, wsURL, wsReqBodyRetry)
			recordAPIWebsocketHandshake(ctx, e.cfg, respHSRetry)
			reporter.StartResponseTTFT()
			if errSendRetry := writeCurrentXAIWebsocketMessage(ctx, auth, sess, connRetry, wsReqBodyRetry); errSendRetry != nil {
				helps.RecordAPIWebsocketError(ctx, e.cfg, "send_retry", errSendRetry)
				e.invalidateUpstreamConn(sess, connRetry, "send_error", errSendRetry)
				sess.clearActive(readCh)
				return nil, errSendRetry
			}
			conn = connRetry
			wsReqBody = wsReqBodyRetry
		} else {
			logXAIWebsocketDisconnected(executionSessionID, authID, wsURL, "send_error", errSend)
			return nil, errSend
		}
	}

	connection, recovery := "reused", ""
	if respHS != nil || errSend != nil || sess == nil {
		connection = "new"
		turn.MarkConnectionChanged()
		if turn != nil && turn.PreviousAuthID != "" {
			previousAuthID = turn.PreviousAuthID
		}
		if (previousAuthID != "" && previousAuthID == authID) || (errSend != nil && previousAuthID == "") {
			recovery = "reconnected"
		}
	}
	cliproxyexecutor.ObserveWSTransport(ctx, "websocket", "websocket", "", connection, recovery)
	var sentGeneration uint64
	if sess != nil {
		sess.connMu.Lock()
		sentGeneration = sess.dialGeneration
		sess.connMu.Unlock()
	}
	out := make(chan cliproxyexecutor.StreamChunk)
	turnTransferred = true
	go e.forwardWebsocketTurn(ctx, out, &xaiWebsocketStreamTurn{
		sess: sess, state: state, conn: conn, readCh: readCh, sentGeneration: sentGeneration,
		idMapper: idMapper, closeSessionless: closeSessionless, releaseTurn: releaseTurn,
		executionSessionID: executionSessionID, authID: authID, wsURL: wsURL,
		warmupRequest: warmupRequest, wsReqBody: wsReqBody, prepared: prepared, reporter: reporter,
		metadata: opts.Metadata, model: req.Model,
	})
	return &cliproxyexecutor.StreamResult{Headers: upstreamHeaders, Chunks: out}, nil
}

// A stream owns the active read channel and reservation until its terminal event or cancellation.
type xaiWebsocketStreamTurn struct {
	sess                              *codexWebsocketSession
	state                             *xaiWebsocketIDState
	conn                              *websocket.Conn
	readCh                            chan codexWebsocketRead
	sentGeneration                    uint64
	idMapper                          *xaiWebsocketRequestIDMapper
	closeSessionless, releaseTurn     func()
	executionSessionID, authID, wsURL string
	warmupRequest                     bool
	wsReqBody                         []byte
	prepared                          *xaiPreparedRequest
	reporter                          *helps.UsageReporter
	metadata                          map[string]any
	model                             string
}

func (e *XAIWebsocketsExecutor) forwardWebsocketTurn(ctx context.Context, out chan cliproxyexecutor.StreamChunk, turn *xaiWebsocketStreamTurn) {
	terminateReason := "completed"
	var terminateErr error

	defer close(out)
	defer turn.releaseTurn()
	defer func() {
		if turn.sess != nil {
			turn.sess.clearActiveForConn(turn.readCh, turn.conn)
			return
		}
		turn.closeSessionless()
		logXAIWebsocketDisconnected(turn.executionSessionID, turn.authID, turn.wsURL, terminateReason, terminateErr)
	}()

	send := func(chunk cliproxyexecutor.StreamChunk) bool {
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
	emitSuccessfulTerminal := func() {
		if turn.sentGeneration != 0 && turn.idMapper != nil {
			turn.state.rememberResponse(turn.idMapper.downstreamResponseID, turn.sentGeneration)
		}
		turn.reporter.EnsurePublished(ctx)
		if metadataBool(turn.metadata, cliproxyexecutor.StreamTerminalMarkerMetadataKey) {
			if !send(cliproxyexecutor.SuccessfulStreamTerminalChunk()) {
				terminateReason = "context_done"
				terminateErr = ctx.Err()
			}
		}
	}

	var param any
	outputItemsByIndex := make(map[int64][]byte)
	var outputItemsFallback [][]byte
	recordedTranscript := false
	for {
		if ctx != nil && ctx.Err() != nil {
			terminateReason = "context_done"
			terminateErr = ctx.Err()
			turn.reporter.PublishFailure(ctx, ctx.Err())
			_ = send(cliproxyexecutor.StreamChunk{Err: ctx.Err()})
			return
		}
		msgType, payload, errRead := readXAIWebsocketMessage(ctx, turn.sess, turn.conn, turn.readCh)
		if errRead != nil {
			if turn.sess != nil && ctx != nil && ctx.Err() != nil {
				terminateReason = "context_done"
				terminateErr = ctx.Err()
				turn.reporter.PublishFailure(ctx, ctx.Err())
				_ = send(cliproxyexecutor.StreamChunk{Err: ctx.Err()})
				return
			}
			terminateReason = "read_error"
			terminateErr = errRead
			helps.RecordAPIWebsocketError(ctx, e.cfg, "read", errRead)
			turn.reporter.PublishFailure(ctx, errRead)
			_ = send(cliproxyexecutor.StreamChunk{Err: errRead})
			return
		}
		if msgType != websocket.TextMessage {
			if msgType == websocket.BinaryMessage {
				errBinary := fmt.Errorf("xai websockets executor: unexpected binary message")
				terminateReason = "unexpected_binary"
				terminateErr = errBinary
				helps.RecordAPIWebsocketError(ctx, e.cfg, "unexpected_binary", errBinary)
				turn.reporter.PublishFailure(ctx, errBinary)
				if turn.sess != nil {
					e.invalidateUpstreamConn(turn.sess, turn.conn, "unexpected_binary", errBinary)
				}
				_ = send(cliproxyexecutor.StreamChunk{Err: errBinary})
				return
			}
			continue
		}

		payload = bytes.TrimSpace(payload)
		if len(payload) == 0 {
			continue
		}
		turn.reporter.MarkFirstResponseByte()
		helps.AppendAPIWebsocketResponse(ctx, e.cfg, payload)

		if wsErr, ok := parseXAIWebsocketError(payload); ok {
			statusCode := http.StatusInternalServerError
			if statusProvider, okStatus := wsErr.(interface{ StatusCode() int }); okStatus && statusProvider.StatusCode() > 0 {
				statusCode = statusProvider.StatusCode()
			}
			clearXAIReasoningReplayOnInvalidSignature(ctx, turn.prepared.replayScope, statusCode, payload)
			terminateReason = "upstream_error"
			terminateErr = wsErr
			helps.RecordAPIWebsocketError(ctx, e.cfg, "upstream_error", wsErr)
			turn.reporter.PublishFailure(ctx, wsErr)
			if turn.sess != nil {
				e.invalidateUpstreamConnWithoutDisconnectNotify(turn.sess, turn.conn, "upstream_error", wsErr)
			}
			_ = send(cliproxyexecutor.StreamChunk{Err: wsErr})
			return
		}

		for _, payload := range xaiNormalizeReasoningSummaryDataEvents(payload) {
			turn.reporter.ObserveResponseMetadata(payload)
			payload = xaiNormalizeResponseDone(payload)
			eventType := gjson.GetBytes(payload, "type").String()
			if terminalErr, ok := xaiTerminalStreamError(payload); ok {
				clearXAIReasoningReplayOnInvalidSignature(ctx, turn.prepared.replayScope, terminalErr.code, payload)
				terminateReason = "upstream_error"
				terminateErr = terminalErr
				helps.RecordAPIWebsocketError(ctx, e.cfg, "upstream_error", terminalErr)
				turn.reporter.PublishFailure(ctx, terminalErr)
				_ = send(cliproxyexecutor.StreamChunk{Err: terminalErr})
				return
			}
			isTerminalEvent := eventType == "response.completed" || eventType == "response.done" || eventType == "error"
			isSuccessfulTerminalEvent := eventType == "response.completed" || eventType == "response.done"
			warmupCompletedPayload := []byte(nil)
			switch eventType {
			case "response.created":
				if turn.warmupRequest {
					warmupCompletedPayload = buildXAIWebsocketWarmupCompletedPayload(payload)
					logXAIWebsocketWarmupCompleted(ctx, turn.executionSessionID, turn.authID, turn.wsURL, payload)
				}
			case "response.output_item.done":
				xaiCollectOutputItemDone(payload, outputItemsByIndex, &outputItemsFallback)
			case "response.completed":
				logXAIWebsocketTerminalResponse(ctx, turn.executionSessionID, turn.authID, turn.wsURL, eventType, payload)
				if detail, ok := helps.ParseCodexUsage(payload); ok {
					turn.reporter.Observe(detail)
				}
				payload = xaiPatchCompletedOutput(payload, outputItemsByIndex, outputItemsFallback)
				payload = xaiNormalizeReasoningSummaryData(payload)
				cacheXAIReasoningReplayFromCompleted(ctx, turn.prepared.replayScope, payload)
				if !turn.warmupRequest && turn.idMapper != nil && turn.idMapper.state != nil && !recordedTranscript {
					turn.idMapper.state.recordTranscriptTurn(turn.wsReqBody, payload)
					recordedTranscript = true
				}
			}

			if cliproxyexecutor.DownstreamWebsocket(ctx) {
				downstreamPayload := payload
				downstreamWarmupCompletedPayload := warmupCompletedPayload
				if turn.idMapper != nil {
					downstreamPayload = turn.idMapper.downstreamResponsePayload(payload)
					if len(warmupCompletedPayload) > 0 {
						downstreamWarmupCompletedPayload = turn.idMapper.downstreamResponsePayload(warmupCompletedPayload)
					}
				}
				for _, chunk := range turn.prepared.outputPolicy.RewriteWebsocket(downstreamPayload) {
					if !send(cliproxyexecutor.StreamChunk{Payload: chunk}) {
						terminateReason = "context_done"
						terminateErr = ctx.Err()
						turn.reporter.PublishFailure(ctx, terminateErr)
						return
					}
				}
				if len(downstreamWarmupCompletedPayload) > 0 {
					for _, chunk := range turn.prepared.outputPolicy.RewriteWebsocket(downstreamWarmupCompletedPayload) {
						if !send(cliproxyexecutor.StreamChunk{Payload: chunk}) {
							terminateReason = "context_done"
							terminateErr = ctx.Err()
							turn.reporter.PublishFailure(ctx, terminateErr)
							return
						}
					}
					emitSuccessfulTerminal()
					return
				}
				if isTerminalEvent {
					if isSuccessfulTerminalEvent {
						emitSuccessfulTerminal()
					}
					return
				}
				continue
			}

			payload = normalizeCodexWebsocketCompletion(payload)
			line := encodeCodexWebsocketAsSSE(payload)
			chunks := turn.prepared.outputPolicy.TranslateStream(ctx, turn.prepared.to, turn.prepared.responseFormat, turn.model, turn.prepared.originalPayload, turn.prepared.body, line, &param)
			for i := range chunks {
				if !send(cliproxyexecutor.StreamChunk{Payload: chunks[i]}) {
					terminateReason = "context_done"
					terminateErr = ctx.Err()
					turn.reporter.PublishFailure(ctx, terminateErr)
					return
				}
			}
			if len(warmupCompletedPayload) > 0 {
				line = encodeCodexWebsocketAsSSE(warmupCompletedPayload)
				chunks = turn.prepared.outputPolicy.TranslateStream(ctx, turn.prepared.to, turn.prepared.responseFormat, turn.model, turn.prepared.originalPayload, turn.prepared.body, line, &param)
				for i := range chunks {
					if !send(cliproxyexecutor.StreamChunk{Payload: chunks[i]}) {
						terminateReason = "context_done"
						terminateErr = ctx.Err()
						turn.reporter.PublishFailure(ctx, terminateErr)
						return
					}
				}
				emitSuccessfulTerminal()
				return
			}
			if eventType == "response.completed" || eventType == "response.done" {
				emitSuccessfulTerminal()
				return
			}
		}
	}
}

func (e *XAIWebsocketsExecutor) executeCompactionTriggerFromWebsocketContext(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, idMapper *xaiWebsocketRequestIDMapper) (*cliproxyexecutor.StreamResult, error) {
	if idMapper == nil || idMapper.state == nil {
		return nil, statusErr{code: http.StatusBadRequest, skipAuthResult: true, msg: "xai websocket compaction context is unavailable"}
	}
	transcriptInput := idMapper.state.snapshotTranscriptInput()
	var compactPayload []byte
	var inputItemsCount int
	keepPreviousResponseID := false
	if len(transcriptInput) > 0 {
		var errBuild error
		compactPayload, errBuild = buildXAIWebsocketCompactionPayload(req.Payload, transcriptInput)
		if errBuild != nil {
			return nil, errBuild
		}
		inputItemsCount = len(gjson.ParseBytes(transcriptInput).Array())
	} else {
		filteredPayload := xaiRemoveInputItemsByType(req.Payload, "compaction_trigger")
		payloadInput := gjson.GetBytes(filteredPayload, "input")
		if payloadInput.IsArray() && len(payloadInput.Array()) > 0 {
			var errBuild error
			compactPayload, errBuild = buildXAIWebsocketCompactionPayload(filteredPayload, []byte(payloadInput.Raw))
			if errBuild != nil {
				return nil, errBuild
			}
			inputItemsCount = len(payloadInput.Array())
		} else {
			prevID := idMapper.upstreamPreviousID
			if prevID == "" {
				prevID = strings.TrimSpace(gjson.GetBytes(req.Payload, "previous_response_id").String())
			}
			if prevID != "" {
				keepPreviousResponseID = true
				compactPayload = bytes.Clone(req.Payload)
				compactPayload = xaiRemoveInputItemsByType(compactPayload, "compaction_trigger")
				compactPayload, _ = sjson.SetBytes(compactPayload, "previous_response_id", prevID)
			} else {
				return nil, statusErr{code: http.StatusBadRequest, skipAuthResult: true, msg: "xai websocket compaction context is empty"}
			}
		}
	}
	authID := ""
	if auth != nil {
		authID = auth.ID
	}
	log.Infof(
		"xai websockets: compact fallback session=%s auth=%s input_items=%d keep_previous_response_id=%t",
		xaiExecutionSessionID(req, opts),
		strings.TrimSpace(authID),
		inputItemsCount,
		keepPreviousResponseID,
	)
	compactReq := req
	compactReq.Payload = compactPayload

	if err := e.observeHTTP(ctx, req, opts); err != nil {
		return nil, err
	}
	prepared, data, headers, err := e.XAIExecutor.executeCompactRequest(ctx, auth, compactReq, opts)
	if err != nil {
		return nil, err
	}

	responseID := xaiCompactionResponseID(data)
	idMapper.state.replaceTranscriptWithItems(xaiCompactionOutputItem(data, responseID))
	idMapper.state.mapDownstreamToUpstream(responseID, "")

	headers = headers.Clone()
	if headers == nil {
		headers = make(http.Header)
	}
	headers.Set("Content-Type", "text/event-stream")

	chunks := xaiBuildCompactionTriggerStreamChunks(prepared, data)
	markerEnabled := metadataBool(opts.Metadata, cliproxyexecutor.StreamTerminalMarkerMetadataKey)
	bufferSize := len(chunks)
	if markerEnabled {
		bufferSize++
	}
	if bufferSize == 0 {
		bufferSize = 1
	}
	out := make(chan cliproxyexecutor.StreamChunk, bufferSize)
	for _, chunk := range chunks {
		out <- cliproxyexecutor.StreamChunk{Payload: chunk}
	}
	if markerEnabled {
		enqueueXAIWebsocketTerminalChunk(ctx, out, cliproxyexecutor.SuccessfulStreamTerminalChunk())
	}
	close(out)
	return &cliproxyexecutor.StreamResult{Headers: headers, Chunks: out}, nil
}

func buildXAIWebsocketCompactionPayload(payload []byte, transcriptInput []byte) ([]byte, error) {
	if len(payload) == 0 {
		payload = []byte(`{}`)
	}
	if len(transcriptInput) == 0 {
		transcriptInput = []byte("[]")
	}
	out := bytes.Clone(payload)
	var err error
	out, err = sjson.SetRawBytes(out, "input", transcriptInput)
	if err != nil {
		return nil, err
	}
	out, _ = sjson.DeleteBytes(out, "previous_response_id")
	return out, nil
}

func xaiWebsocketGenerateFalse(payload []byte) bool {
	generate := gjson.GetBytes(payload, "generate")
	return generate.Exists() && !generate.Bool()
}

func buildXAIWebsocketWarmupCompletedPayload(createdPayload []byte) []byte {
	completed := []byte(`{"type":"response.completed","response":{"output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}`)
	if sequence := gjson.GetBytes(createdPayload, "sequence_number"); sequence.Exists() {
		completed, _ = sjson.SetBytes(completed, "sequence_number", sequence.Int()+1)
	}
	if response := gjson.GetBytes(createdPayload, "response"); response.Exists() && response.IsObject() {
		responsePayload := []byte(response.Raw)
		responsePayload, _ = sjson.SetBytes(responsePayload, "status", "completed")
		if !gjson.GetBytes(responsePayload, "output").Exists() {
			responsePayload, _ = sjson.SetRawBytes(responsePayload, "output", []byte("[]"))
		}
		if !gjson.GetBytes(responsePayload, "usage").Exists() {
			responsePayload, _ = sjson.SetRawBytes(responsePayload, "usage", []byte(`{"input_tokens":0,"output_tokens":0,"total_tokens":0}`))
		}
		completed, _ = sjson.SetRawBytes(completed, "response", responsePayload)
	}
	return completed
}

func parseXAIWebsocketError(payload []byte) (error, bool) {
	if wsErr, ok := parseCodexWebsocketError(payload); ok {
		if statusError, okStatus := wsErr.(statusErrWithHeaders); okStatus {
			xaiError := xaiStatusErrFromResponse(statusError.code, payload, statusError.headers, time.Now())
			if xaiError.retryAfter != nil {
				statusError.retryAfter = xaiError.retryAfter
			}
			return statusError, true
		}
		return wsErr, true
	}
	if len(payload) == 0 || !gjson.GetBytes(payload, "error").Exists() {
		return nil, false
	}
	status := int(gjson.GetBytes(payload, "status").Int())
	if status <= 0 {
		status = int(gjson.GetBytes(payload, "status_code").Int())
	}
	if status <= 0 {
		status = xaiBareWebsocketErrorStatus(payload)
	}
	out := []byte(`{}`)
	out, _ = sjson.SetBytes(out, "type", "error")
	out, _ = sjson.SetBytes(out, "status", status)
	if errNode := gjson.GetBytes(payload, "error"); errNode.Exists() {
		out, _ = sjson.SetRawBytes(out, "error", []byte(errNode.Raw))
	}
	return xaiStatusErrFromResponse(status, out, parseCodexWebsocketErrorHeaders(payload), time.Now()), true
}

func xaiBareWebsocketErrorStatus(payload []byte) int {
	for _, path := range []string{"error.code", "error.status", "code"} {
		raw := strings.TrimSpace(gjson.GetBytes(payload, path).String())
		if raw == "" {
			continue
		}
		status, errAtoi := strconv.Atoi(raw)
		if errAtoi == nil && status > 0 {
			return status
		}
	}
	message := strings.TrimSpace(gjson.GetBytes(payload, "error.message").String())
	if strings.Contains(message, `"code":"400"`) || strings.Contains(message, "Request validation error") {
		return http.StatusBadRequest
	}
	return http.StatusInternalServerError
}
