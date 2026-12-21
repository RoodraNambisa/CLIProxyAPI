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
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/imagetasks"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelcompat"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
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

// The hook lives as long as the stream. Hold only the attempt slot, never
// the full Options (which can include the original request body).
func bindChatGPTWebRequestSlot(ctx context.Context, client *chatgptwebauth.Client, slot *cliproxyexecutor.AuthRequestSlot) {
	client.SetBeforeRequestHook(func() {
		cliproxyexecutor.MarkUpstreamAttempt(ctx)
		if slot != nil {
			slot.Commit()
		}
	})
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
	resources := e.ImageResources()
	if prepared != nil && prepared.imageMemoryLeases != nil {
		resources = prepared.imageMemoryLeases.Resources()
	}
	releaseExecution, err := resources.Admissions.AcquireExecution(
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
		prepared.imageMemoryLeases = e.ImageResources().NewLeaseSet()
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
	var imageTask *imagetasks.Handle
	if prepared.request.Image != nil {
		releaseImageLifecycle, err = e.acquireChatGPTWebImageLifecycle(ctx, prepared)
		if err != nil {
			return resp, err
		}
		defer releaseImageLifecycle()
		ctx, imageTask = e.imageTaskRegistry().Begin(ctx, auth.ID)
		defer imageTask.Finish()
		defer func() { err = normalizeChatGPTWebImageTaskCancellation(ctx, err) }()
	}
	if hasRemoteImages {
		imagetasks.SetStage(ctx, "materializing_inputs")
		if err = e.materializeChatGPTWebRemoteImages(ctx, auth, prepared); err != nil {
			return resp, err
		}
	}

	imagetasks.SetStage(ctx, "creating_client")
	client, credential, err := e.newRuntimeClientForRequest(ctx, auth)
	if err != nil {
		return resp, err
	}
	bindChatGPTWebRequestSlot(ctx, client, opts.AuthRequestSlot)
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
		prepared.imageMemoryLeases = e.ImageResources().NewLeaseSet()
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
		var imageTask *imagetasks.Handle
		ctx, imageTask = e.imageTaskRegistry().Begin(ctx, auth.ID)
		defer func() { err = normalizeChatGPTWebImageTaskCancellation(ctx, err) }()
		var cleanupOnce sync.Once
		releaseImageWork = func() {
			cleanupOnce.Do(func() {
				imageTask.Finish()
				releaseImageLifecycle()
			})
		}
	}
	if hasRemoteImages {
		imagetasks.SetStage(ctx, "materializing_inputs")
		if err = e.materializeChatGPTWebRemoteImages(ctx, auth, prepared); err != nil {
			if releaseImageWork != nil {
				releaseImageWork()
			}
			prepared.discardUsageProjection()
			return nil, err
		}
	}
	imagetasks.SetStage(ctx, "creating_client")
	client, credential, err := e.newRuntimeClientForRequest(ctx, auth)
	if err != nil {
		if releaseImageWork != nil {
			releaseImageWork()
		}
		prepared.discardUsageProjection()
		return nil, err
	}
	bindChatGPTWebRequestSlot(ctx, client, opts.AuthRequestSlot)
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

	return e.streamChatGPTWebConversation(ctx, auth, client, credential, prepared, reporter)
}
