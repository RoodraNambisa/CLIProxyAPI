package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
	"github.com/google/uuid"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelcompat"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
)

const (
	chatGPTWebClientVersion         = "prod-a194cd50d4416d3c0b47c740f206b12ce60f5887"
	chatGPTWebClientBuildNumber     = "6708908"
	chatGPTWebSearchModel           = "gpt-5-5"
	chatGPTWebSSEMaxFrameBytes      = 50 << 20
	chatGPTWebMaxErrorBodyBytes     = 1 << 20
	chatGPTWebMaxJSONBodyBytes      = 32 << 20
	chatGPTWebMaxHTMLBodyBytes      = 16 << 20
	chatGPTWebMaxBootstrapRedirects = 5
	chatGPTWebChallengeInspectBytes = 64 << 10
)

type chatGPTWebChallengeInspectingBody struct {
	io.ReadCloser
	status  int
	path    string
	headers fhttp.Header
	prefix  []byte
}

func (body *chatGPTWebChallengeInspectingBody) Read(payload []byte) (int, error) {
	read, errRead := body.ReadCloser.Read(payload)
	if read > 0 && len(body.prefix) < chatGPTWebChallengeInspectBytes {
		remaining := chatGPTWebChallengeInspectBytes - len(body.prefix)
		if read < remaining {
			remaining = read
		}
		body.prefix = append(body.prefix, payload[:remaining]...)
	}
	return read, errRead
}

func (body *chatGPTWebChallengeInspectingBody) challengeError() error {
	if body == nil {
		return nil
	}
	return newChatGPTWebChallengeResponseError(body.status, body.path, body.prefix, body.headers)
}

type chatGPTWebPreparedRequest struct {
	sentinelPolicy         *sentinelcompat.Policy
	bootstrapPolicy        cliproxyexecutor.ImageBootstrapPolicy
	imageUpstreamModel     string
	imageThinkingEffort    string
	baseModel              string
	routeModel             string
	responseFormat         sdktranslator.Format
	originalPayload        []byte
	canonicalBody          []byte
	request                helps.ChatGPTWebRequest
	terminalMarker         bool
	trustUpstreamSSE       bool
	maxImageResults        int
	usageProjection        *helps.ChatGPTWebUsageProjection
	usageProjectionOn      bool
	usageProjectionOpts    helps.ChatGPTWebUsageCacheOptions
	imageFallbackUsage     config.ResolvedChatGPTWebImageFallbackUsageConfig
	imageUsageProfile      string
	imageConfigSnapshot    cliproxyexecutor.ChatGPTWebImageConfigSnapshot
	imageSizeMatch         *helps.ChatGPTWebImageSizeMatch
	bodyRelease            *cliproxyexecutor.RequestBodyReleaseController
	imageResultState       *cliproxyexecutor.ImageGenerationResultState
	executionDiagnostics   *cliproxyexecutor.RequestExecutionDiagnostics
	requestUsageOutcome    *cliproxyexecutor.RequestUsageOutcome
	imageMemoryLeases      *helps.ChatGPTWebImageMemoryLeaseSet
	imageMemoryLeasesOwned bool
	phaseObserver          cliproxyexecutor.RequestPhaseObserver
}

// RequiresUpload is evaluated once during credential-independent preflight.
func (prepared *chatGPTWebPreparedRequest) RequiresUpload() bool {
	return len(chatGPTWebPreparedImageReferences(prepared)) > 0
}

type chatGPTWebRequirements struct {
	Token          string
	ProofToken     string
	TurnstileToken string
	SOToken        string
}

type chatGPTWebTextResult struct {
	Text    string
	Query   string
	Sources []chatGPTWebSearchSource
	Search  bool
	Usage   map[string]any
}

type chatGPTWebSearchSource struct {
	Title string `json:"title,omitempty"`
	URL   string `json:"url"`
}

func commitChatGPTWebAuthRequestSlot(opts cliproxyexecutor.Options) {
	if opts.AuthRequestSlot != nil {
		opts.AuthRequestSlot.Commit()
	}
}

func (e *ChatGPTWebExecutor) currentChatGPTWebImageConfig() config.ResolvedChatGPTWebImageConfig {
	if cfg := e.configSnapshot(); cfg != nil {
		return cfg.Images.ChatGPTWeb.Resolved()
	}
	return config.ChatGPTWebImageConfig{}.Resolved()
}

func (e *ChatGPTWebExecutor) acquireChatGPTWebImageLifecycle(ctx context.Context, prepared *chatGPTWebPreparedRequest) (func(), error) {
	resolved := e.currentChatGPTWebImageConfig()
	admissionWait, errWait := config.ChatGPTWebImageAdmissionWaitDuration(resolved.AdmissionWaitMilliseconds)
	if errWait != nil {
		return nil, cliproxyexecutor.NewImageExecutionCapacityError("invalid_admission_wait")
	}
	started := time.Now()
	releaseExecution, err := cliproxyexecutor.AcquireChatGPTWebImageExecution(
		ctx,
		admissionWait,
	)
	cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhaseExecutionAdmission, started)
	if err != nil {
		return nil, err
	}
	reserveBytes, errReserve := config.ChatGPTWebImageMegabytesToBytes(resolved.CompletionReserveMegabytes)
	if errReserve != nil {
		releaseExecution()
		return nil, cliproxyexecutor.NewImageExecutionCapacityError("invalid_completion_reserve")
	}
	if prepared != nil && prepared.imageMemoryLeases != nil && !prepared.imageMemoryLeases.TryReserveCompletion(reserveBytes) {
		releaseExecution()
		return nil, cliproxyexecutor.NewImageExecutionCapacityError("completion_memory")
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			if prepared != nil && prepared.imageMemoryLeasesOwned && prepared.imageMemoryLeases != nil {
				prepared.imageMemoryLeases.Release()
			}
			releaseExecution()
		})
	}, nil
}

type chatGPTWebFailureStageProvider interface {
	ChatGPTWebFailureStage() string
}

type chatGPTWebFailureStageError struct {
	stage string
	cause error
}

func (e *chatGPTWebFailureStageError) Error() string {
	if e == nil || e.cause == nil {
		return ""
	}
	return e.cause.Error()
}

func (e *chatGPTWebFailureStageError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

func (e *chatGPTWebFailureStageError) ChatGPTWebFailureStage() string {
	if e == nil {
		return ""
	}
	return e.stage
}

func withChatGPTWebFailureStage(stage string, err error) error {
	if err == nil {
		return nil
	}
	var existing chatGPTWebFailureStageProvider
	if errors.As(err, &existing) && strings.TrimSpace(existing.ChatGPTWebFailureStage()) != "" {
		return err
	}
	return &chatGPTWebFailureStageError{stage: strings.TrimSpace(stage), cause: err}
}

func preserveChatGPTWebFailureStage(original, normalized error) error {
	if normalized == nil {
		return nil
	}
	var originalStage chatGPTWebFailureStageProvider
	if !errors.As(original, &originalStage) {
		return normalized
	}
	stage := strings.TrimSpace(originalStage.ChatGPTWebFailureStage())
	if stage == "" {
		return normalized
	}
	var normalizedStage chatGPTWebFailureStageProvider
	if errors.As(normalized, &normalizedStage) && strings.TrimSpace(normalizedStage.ChatGPTWebFailureStage()) == stage {
		return normalized
	}
	return &chatGPTWebFailureStageError{stage: stage, cause: normalized}
}

func recordChatGPTWebExecutionFailure(diagnostics *cliproxyexecutor.RequestExecutionDiagnostics, err error) {
	if diagnostics == nil || err == nil {
		return
	}
	stage := "selection"
	if diagnostics.CurrentAttemptCommitted() {
		stage = "upstream"
	} else if !diagnostics.Snapshot().CredentialSelected {
		stage = "preflight"
	}
	var stageProvider chatGPTWebFailureStageProvider
	if errors.As(err, &stageProvider) {
		if value := strings.TrimSpace(stageProvider.ChatGPTWebFailureStage()); value != "" {
			stage = value
		}
	}
	code := "chatgpt_web_request_failed"
	var authError *chatgptwebauth.AuthError
	if errors.As(err, &authError) && authError != nil {
		// Authentication lifecycle stages are provider-internal diagnostics.
		// Usage exposes only the request contract stages selected above, while an
		// explicit outer image stage must take precedence over the wrapped error.
		safeCode := authError.DiagnosticCode
		if strings.TrimSpace(safeCode) == "" {
			safeCode = authError.Code
		}
		if value := strings.TrimSpace(chatgptwebauth.SafeDiagnosticCode(safeCode)); value != "" {
			code = value
		}
	} else {
		var coded interface{ ExecutionResultErrorCode() string }
		if errors.As(err, &coded) && coded != nil && strings.TrimSpace(coded.ExecutionResultErrorCode()) != "" {
			code = strings.TrimSpace(coded.ExecutionResultErrorCode())
			diagnostics.SetFailure(stage, code)
			return
		}
		var status interface{ StatusCode() int }
		if errors.As(err, &status) {
			code = fmt.Sprintf("http_%d", status.StatusCode())
		}
	}
	diagnostics.SetFailure(stage, code)
}

func publishChatGPTWebStreamFailure(ctx context.Context, reporter *helps.UsageReporter, diagnostics *cliproxyexecutor.RequestExecutionDiagnostics, err error) {
	if reporter == nil || err == nil {
		return
	}
	recordChatGPTWebExecutionFailure(diagnostics, err)
	reporter.PublishFailure(ctx, err)
}

func chatGPTWebStreamDeliveryError(ctx context.Context) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return errors.New("chatgpt web downstream stream closed")
}

func (e *ChatGPTWebExecutor) executeRuntime(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (resp cliproxyexecutor.Response, err error) {
	var outcomePersona chatgptwebauth.Persona
	var reporter *helps.UsageReporter
	defer func() {
		recordChatGPTWebExecutionFailure(opts.ExecutionDiagnostics, err)
		if reporter != nil && err != nil {
			reporter.PublishFailure(ctx, err)
		}
		logChatGPTWebSafeDiagnostic(ctx, auth, err)
		e.recordPersonaOutcome(auth, outcomePersona, err)
	}()
	if selectedAuthInstanceRetired(opts) {
		return resp, errXAIWebsocketSessionTerminated
	}
	prepared, err := e.prepareRuntimeRequest(ctx, auth, req, opts, false)
	if err != nil {
		return resp, err
	}
	defer prepared.discardUsageProjection()
	hasRemoteImages := chatGPTWebPreparedRequestHasRemoteImages(prepared)
	if (prepared.request.Image != nil || hasRemoteImages) && prepared.imageMemoryLeases == nil {
		prepared.imageMemoryLeases = helps.NewChatGPTWebImageMemoryLeaseSet()
		prepared.imageMemoryLeasesOwned = true
	}
	if prepared.request.Image == nil && prepared.imageMemoryLeasesOwned && prepared.imageMemoryLeases != nil {
		defer prepared.imageMemoryLeases.Release()
	}
	ctx = helps.WithChatGPTWebImageMemoryLeaseSet(ctx, prepared.imageMemoryLeases)
	ctx = cliproxyexecutor.WithRequestPhaseObserver(ctx, prepared.phaseObserver)
	reporter = helps.NewExecutorUsageReporter(ctx, e, prepared.routeModel, auth)
	reporter.SetExecutionDiagnostics(opts.ExecutionDiagnostics)
	reporter.SetRequestUsageOutcome(opts.UsageOutcome)
	reporter.SetTranslatedReasoningEffort(prepared.canonicalBody, e.Identifier())
	var releaseImageLifecycle func()
	var imageTask *chatGPTWebImageTaskHandle
	if prepared.request.Image != nil {
		releaseImageLifecycle, err = e.acquireChatGPTWebImageLifecycle(ctx, prepared)
		if err != nil {
			return resp, err
		}
		defer releaseImageLifecycle()
		ctx, imageTask = beginChatGPTWebImageTask(ctx, auth.ID)
		defer imageTask.finish()
		defer func() { err = normalizeChatGPTWebImageTaskCancellation(ctx, err) }()
	}
	if hasRemoteImages {
		setChatGPTWebImageTaskStage(ctx, "materializing_inputs")
		if err = e.materializeChatGPTWebRemoteImages(ctx, auth, prepared); err != nil {
			return resp, err
		}
	}

	setChatGPTWebImageTaskStage(ctx, "creating_client")
	client, credential, err := e.newRuntimeClientForRequest(ctx, auth)
	if err != nil {
		return resp, err
	}
	client.SetBeforeRequestHook(func() {
		cliproxyexecutor.MarkUpstreamAttempt(ctx)
		commitChatGPTWebAuthRequestSlot(opts)
	})
	outcomePersona = credential.Persona
	defer e.finishChatGPTWebRuntimeClient(ctx, auth, credential, client)

	if prepared.request.Image != nil {
		completed, headers, errImage := e.executeChatGPTWebImage(ctx, client, credential, prepared)
		if errImage != nil {
			e.scheduleChatGPTWebLibraryCleanup(ctx, auth, prepared, errImage)
			return resp, e.handleChatGPTWebImageRequestError(auth.ID, errImage)
		}
		publishChatGPTWebTerminalUsage(ctx, reporter, prepared, completed)
		var param any
		out := sdktranslator.TranslateNonStream(ctx, sdktranslator.FormatCodex, prepared.responseFormat, prepared.routeModel,
			prepared.originalPayload, prepared.canonicalBody, completed, &param)
		return cliproxyexecutor.Response{Payload: out, Headers: headers}, nil
	}

	result, headers, errText := e.executeChatGPTWebText(ctx, client, credential, prepared)
	if errText != nil {
		return resp, errText
	}
	result.Usage = e.completeChatGPTWebUsage(prepared, result.Text, nil)
	completed := buildChatGPTWebCompletedEvent(prepared.routeModel, result)
	publishChatGPTWebTerminalUsage(ctx, reporter, prepared, completed)
	var param any
	out := sdktranslator.TranslateNonStream(ctx, sdktranslator.FormatCodex, prepared.responseFormat, prepared.routeModel,
		prepared.originalPayload, prepared.canonicalBody, completed, &param)
	return cliproxyexecutor.Response{Payload: out, Headers: headers}, nil
}

func (e *ChatGPTWebExecutor) executeRuntimeStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (_ *cliproxyexecutor.StreamResult, err error) {
	var outcomePersona chatgptwebauth.Persona
	defer func() {
		logChatGPTWebSafeDiagnostic(ctx, auth, err)
		e.recordPersonaOutcome(auth, outcomePersona, err)
	}()
	if selectedAuthInstanceRetired(opts) {
		return nil, errXAIWebsocketSessionTerminated
	}
	prepared, err := e.prepareRuntimeRequest(ctx, auth, req, opts, true)
	if err != nil {
		return nil, err
	}
	hasRemoteImages := chatGPTWebPreparedRequestHasRemoteImages(prepared)
	if (prepared.request.Image != nil || hasRemoteImages) && prepared.imageMemoryLeases == nil {
		prepared.imageMemoryLeases = helps.NewChatGPTWebImageMemoryLeaseSet()
		prepared.imageMemoryLeasesOwned = true
	}
	if prepared.request.Image == nil && prepared.imageMemoryLeasesOwned && prepared.imageMemoryLeases != nil {
		defer prepared.imageMemoryLeases.Release()
	}
	ctx = helps.WithChatGPTWebImageMemoryLeaseSet(ctx, prepared.imageMemoryLeases)
	ctx = cliproxyexecutor.WithRequestPhaseObserver(ctx, prepared.phaseObserver)
	reporter := helps.NewExecutorUsageReporter(ctx, e, prepared.routeModel, auth)
	reporter.SetExecutionDiagnostics(opts.ExecutionDiagnostics)
	reporter.SetRequestUsageOutcome(opts.UsageOutcome)
	reporter.SetTranslatedReasoningEffort(prepared.canonicalBody, e.Identifier())
	defer func() {
		if err != nil {
			recordChatGPTWebExecutionFailure(opts.ExecutionDiagnostics, err)
			reporter.PublishFailure(ctx, err)
		}
	}()
	passthroughState, _ := opts.Metadata[cliproxyexecutor.ImageGenerationStreamPassthroughStateMetadataKey].(*cliproxyexecutor.ImageGenerationStreamPassthroughState)
	if passthroughState != nil {
		passthroughState.SetEnabled(false)
	}
	var releaseImageLifecycle func()
	var releaseImageWork func()
	if prepared.request.Image != nil {
		releaseImageLifecycle, err = e.acquireChatGPTWebImageLifecycle(ctx, prepared)
		if err != nil {
			prepared.discardUsageProjection()
			return nil, err
		}
		var imageTask *chatGPTWebImageTaskHandle
		ctx, imageTask = beginChatGPTWebImageTask(ctx, auth.ID)
		defer func() { err = normalizeChatGPTWebImageTaskCancellation(ctx, err) }()
		var cleanupOnce sync.Once
		releaseImageWork = func() {
			cleanupOnce.Do(func() {
				imageTask.finish()
				releaseImageLifecycle()
			})
		}
	}
	if hasRemoteImages {
		setChatGPTWebImageTaskStage(ctx, "materializing_inputs")
		if err = e.materializeChatGPTWebRemoteImages(ctx, auth, prepared); err != nil {
			if releaseImageWork != nil {
				releaseImageWork()
			}
			prepared.discardUsageProjection()
			return nil, err
		}
	}
	setChatGPTWebImageTaskStage(ctx, "creating_client")
	client, credential, err := e.newRuntimeClientForRequest(ctx, auth)
	if err != nil {
		if releaseImageWork != nil {
			releaseImageWork()
		}
		prepared.discardUsageProjection()
		return nil, err
	}
	client.SetBeforeRequestHook(func() {
		cliproxyexecutor.MarkUpstreamAttempt(ctx)
		commitChatGPTWebAuthRequestSlot(opts)
	})
	outcomePersona = credential.Persona

	if prepared.request.Image != nil {
		imageStreamPassthrough := metadataBool(opts.Metadata, cliproxyexecutor.ImageGenerationStreamPassthroughMetadataKey)
		execution, errImage := e.beginChatGPTWebImage(ctx, client, credential, prepared)
		if errImage != nil {
			e.scheduleChatGPTWebLibraryCleanup(ctx, auth, prepared, errImage)
			releaseImageWork()
			prepared.discardUsageProjection()
			e.finishChatGPTWebRuntimeClient(ctx, auth, credential, client)
			return nil, e.handleChatGPTWebImageRequestError(auth.ID, errImage)
		}
		return e.streamDeferredChatGPTWebResponse(ctx, auth, credential, prepared, client, reporter, execution.headers, passthroughState, imageStreamPassthrough, releaseImageWork, func() ([]byte, error) {
			completed, errFinish := e.finishChatGPTWebImage(ctx, client, credential, prepared, execution)
			errFinish = normalizeChatGPTWebImageTaskCancellation(ctx, errFinish)
			return completed, chatGPTWebCommittedRequestError(ctx, e.handleChatGPTWebImageRequestError(auth.ID, errFinish))
		}), nil
	}

	if chatGPTWebRequestUsesSearch(prepared) {
		execution, errSearch := e.beginChatGPTWebSearch(ctx, client, credential, prepared)
		if errSearch != nil {
			prepared.discardUsageProjection()
			e.finishChatGPTWebRuntimeClient(ctx, auth, credential, client)
			return nil, errSearch
		}
		return e.streamDeferredChatGPTWebResponse(ctx, auth, credential, prepared, client, reporter, execution.headers, nil, false, nil, func() ([]byte, error) {
			result, errFinish := e.finishChatGPTWebSearch(ctx, client, credential, execution)
			if errFinish != nil {
				return nil, chatGPTWebCommittedRequestError(ctx, errFinish)
			}
			result.Usage = e.completeChatGPTWebUsage(prepared, result.Text, nil)
			return buildChatGPTWebCompletedEvent(prepared.routeModel, result), nil
		}), nil
	}

	response, accumulator, errOpen := e.openChatGPTWebConversation(ctx, client, credential, prepared)
	if errOpen != nil {
		prepared.discardUsageProjection()
		e.finishChatGPTWebRuntimeClient(ctx, auth, credential, client)
		return nil, errOpen
	}
	headers := cloneChatGPTWebHeaders(response.Header)
	if opts.UsageOutcome != nil {
		opts.UsageOutcome.AcceptStreamAttempt(cliproxyexecutor.RequestUsageAttemptFromContext(ctx))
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
			publishChatGPTWebStreamFailure(ctx, reporter, opts.ExecutionDiagnostics, chatGPTWebStreamDeliveryError(ctx))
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
		sendHeartbeat := func() bool {
			return sendChatGPTWebStreamChunk(ctx, out, cliproxyexecutor.StreamChunk{Payload: chatGPTWebDeferredHeartbeat(prepared, "", 0)})
		}

		for {
			select {
			case delta := <-deltaCh:
				if !emitStart() || !emit(buildChatGPTWebTextDeltaEvent(responseID, messageID, 0, delta)) {
					publishChatGPTWebStreamFailure(ctx, reporter, opts.ExecutionDiagnostics, chatGPTWebStreamDeliveryError(ctx))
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
					publishChatGPTWebStreamFailure(ctx, reporter, opts.ExecutionDiagnostics, errConsume)
					_ = sendChatGPTWebStreamChunk(ctx, out, cliproxyexecutor.StreamChunk{Err: errConsume})
					return
				}
				if !emitStart() {
					publishChatGPTWebStreamFailure(ctx, reporter, opts.ExecutionDiagnostics, chatGPTWebStreamDeliveryError(ctx))
					return
				}
				text := accumulator.Text()
				usage := e.completeChatGPTWebUsage(prepared, text, nil)
				terminalEvents := buildChatGPTWebTerminalEvents(responseID, messageID, prepared.routeModel, text, nil, "", false, usage)
				for _, event := range terminalEvents {
					if !emit(event) {
						publishChatGPTWebStreamFailure(ctx, reporter, opts.ExecutionDiagnostics, chatGPTWebStreamDeliveryError(ctx))
						return
					}
				}
				publishChatGPTWebTerminalUsage(ctx, reporter, prepared, terminalEvents[len(terminalEvents)-1])
				if metadataBool(opts.Metadata, cliproxyexecutor.StreamTerminalMarkerMetadataKey) {
					_ = sendChatGPTWebStreamChunk(ctx, out, cliproxyexecutor.SuccessfulStreamTerminalChunk())
				}
				return
			case <-initialTimer.C:
				if !sendHeartbeat() {
					publishChatGPTWebStreamFailure(ctx, reporter, opts.ExecutionDiagnostics, chatGPTWebStreamDeliveryError(ctx))
					return
				}
				if e.streamHeartbeat > 0 {
					heartbeatTicker = time.NewTicker(e.streamHeartbeat)
					heartbeat = heartbeatTicker.C
				}
			case <-heartbeat:
				if !sendHeartbeat() {
					publishChatGPTWebStreamFailure(ctx, reporter, opts.ExecutionDiagnostics, chatGPTWebStreamDeliveryError(ctx))
					return
				}
			case <-contextDone:
				publishChatGPTWebStreamFailure(ctx, reporter, opts.ExecutionDiagnostics, chatGPTWebStreamDeliveryError(ctx))
				return
			}
		}
	}()
	return &cliproxyexecutor.StreamResult{Headers: headers, Chunks: out}, nil
}
