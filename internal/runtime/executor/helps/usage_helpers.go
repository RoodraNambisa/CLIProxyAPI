package helps

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

type UsageReporter struct {
	manager              *usage.Manager
	correlation          usage.CorrelationIDs
	requestID            string
	provider             string
	model                string
	authID               string
	authIndex            string
	authName             string
	apiKey               string
	source               string
	requestServiceTier   string
	serviceTierSource    string
	effectiveServiceTier string
	effort               string
	persistent           usage.PersistentInfo // Request settings and transport evidence.
	link                 *responseDeadlineLink
	execution            usage.ExecutionInfo // Final request settings before the upstream attempt.
	responseExecution    usage.ExecutionInfo // Protected by mu, independent of terminal usage.
	httpIdentity         httpResponseIdentity
	requestedAt          time.Time
	timing               usageResponseTiming
	observedDetail       usage.Detail
	claudeUsage          claudeStreamUsage
	mu                   sync.Mutex
	effortUpdate         bool
	previousEffort       usage.Effort
	upstreamTransport    usage.Transport
	newUserTurn          bool
	stream               bool
	sourceIsAccount      bool
	generate             bool
	published            bool
	observed             bool
	steered              bool // An accepted steer can continue an incomplete response.
	responseProtocol     usage.PersistentProtocol
	upstreamStatusCode   uint16 // Valid three-digit HTTP code, or zero if unknown.
	observedAdditional   []observedModelUsage
	executionDiagnostics *cliproxyexecutor.RequestExecutionDiagnostics
	requestUsageOutcome  *cliproxyexecutor.RequestUsageOutcome
	requestUsageAttempt  *cliproxyexecutor.RequestUsageAttempt
	diagnosticSecrets    []string
	upstreamRequestID    string
}

type observedModelUsage struct {
	model  string
	detail usage.Detail
}

type usageExecutor interface {
	Identifier() string
}

// NewExecutorUsageReporter constructs a reporter from a provider executor.
func NewExecutorUsageReporter(ctx context.Context, executor usageExecutor, model string, auth *cliproxyauth.Auth, stream ...bool) *UsageReporter {
	provider := ""
	if executor != nil {
		provider = executor.Identifier()
	}
	return NewUsageReporter(ctx, provider, model, auth, stream...)
}

// NewUsageReporter snapshots usage metadata. The optional stream argument is
// an entry-point fallback. An existing client
// mode in ctx takes precedence over the transport used by an executor.
func NewUsageReporter(ctx context.Context, provider, model string, auth *cliproxyauth.Auth, stream ...bool) *UsageReporter {
	if len(stream) > 0 {
		ctx = usage.WithStreamDefault(ctx, stream[0])
	}
	apiKey := APIKeyFromContext(ctx)
	source, sourceIsAccount := resolveUsageSource(auth, apiKey)
	reporter := &UsageReporter{
		manager:              usage.ManagerFromContext(ctx),
		correlation:          usage.CorrelationFromContext(ctx),
		requestID:            logging.GetRequestID(ctx),
		provider:             provider,
		model:                model,
		requestedAt:          time.Now(),
		apiKey:               apiKey,
		source:               source,
		sourceIsAccount:      sourceIsAccount,
		requestServiceTier:   usage.ClientServiceTier(ctx),
		stream:               usage.StreamFromContext(ctx),
		generate:             usage.GenerateFromContext(ctx),
		requestUsageOutcome:  cliproxyexecutor.RequestUsageOutcomeFromContext(ctx),
		requestUsageAttempt:  cliproxyexecutor.RequestUsageAttemptFromContext(ctx),
		executionDiagnostics: cliproxyexecutor.RequestExecutionDiagnosticsFromContext(ctx),
	}
	if auth != nil {
		reporter.authID = auth.ID
		reporter.authIndex = auth.EnsureIndex()
		reporter.authName = auth.LogIdentity().Name
		for _, name := range []string{"api_key", "access_token", "refresh_token", "id_token"} {
			if value := auth.Attributes[name]; value != "" {
				reporter.diagnosticSecrets = append(reporter.diagnosticSecrets, value)
			}
			if value, ok := auth.Metadata[name].(string); ok && value != "" {
				reporter.diagnosticSecrets = append(reporter.diagnosticSecrets, value)
			}
		}
	}
	return reporter
}

// SetExecutionDiagnostics attaches request-scoped execution ownership metadata.
func (r *UsageReporter) SetExecutionDiagnostics(diagnostics *cliproxyexecutor.RequestExecutionDiagnostics) {
	if r != nil {
		r.executionDiagnostics = diagnostics
	}
}

// ObserveHTTPResponse records transport evidence for this attempt, not session-wide headers.
func (r *UsageReporter) ObserveHTTPResponse(status int, headers http.Header) {
	if r == nil {
		return
	}
	requestID := ""
	for _, name := range []string{"X-Request-Id", "Request-Id", "Openai-Request-Id"} {
		if value := headers.Get(name); value != "" && len(value) <= 512 {
			requestID = value
			break
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.published {
		r.upstreamStatusCode = 0
		if status >= 100 && status <= 999 {
			r.upstreamStatusCode = uint16(status)
		}
		r.upstreamRequestID = requestID
	}
}

// SetRequestUsageOutcome coordinates primary records across internal auth
// attempts that belong to one downstream request.
func (r *UsageReporter) SetRequestUsageOutcome(outcome *cliproxyexecutor.RequestUsageOutcome) {
	if r != nil {
		r.requestUsageOutcome = outcome
	}
}

// SetSteerServiceTier records a successor independently of the opening frame.
func (r *UsageReporter) SetSteerServiceTier(source string, tier *cliproxyexecutor.SteerServiceTier) {
	if r == nil {
		return
	}
	r.serviceTierSource = source
	if tier != nil {
		r.requestServiceTier = tier.Client
		r.effectiveServiceTier = tier.Effective
	}
}

// SetRequestServiceTierFromPayload snapshots the final outbound tier and reasoning setting.
func (r *UsageReporter) SetRequestServiceTierFromPayload(payload []byte) {
	if r == nil {
		return
	}
	r.effectiveServiceTier = usage.PayloadServiceTier(payload)
	r.SetTranslatedReasoningEffort(payload, r.provider)
}

func (r *UsageReporter) Publish(ctx context.Context, detail usage.Detail) {
	r.publishWithOutcome(ctx, detail, false, true)
}

// Observe stores usage seen before a stream reaches a successful terminal
// event. A later failure can still win without emitting a second record.
func (r *UsageReporter) Observe(detail usage.Detail) {
	if r == nil {
		return
	}
	detail = normalizeUsageDetailTotal(detail)
	r.mu.Lock()
	if !r.published {
		r.observedDetail = mergeObservedUsageDetail(r.observedDetail, detail, reportsReasoningSeparately(r.provider))
		r.observed = true
	}
	r.mu.Unlock()
}

func mergeObservedUsageDetail(current, next usage.Detail, reasoningSeparate bool) usage.Detail {
	merged := current
	merged.ModalityTokens.Overlay(next.ModalityTokens)
	if next.InputTokens != 0 {
		merged.InputTokens = next.InputTokens
	}
	if reasoningSeparate {
		baseOutput := merged.OutputTokens - merged.ReasoningTokens
		if baseOutput < 0 {
			baseOutput = 0
		}
		if next.OutputTokens != 0 {
			nextBaseOutput := next.OutputTokens - next.ReasoningTokens
			if nextBaseOutput < 0 {
				nextBaseOutput = 0
			}
			if nextBaseOutput > 0 || next.ReasoningTokens == 0 {
				baseOutput = nextBaseOutput
			}
		}
		if next.ReasoningTokens != 0 {
			merged.ReasoningTokens = next.ReasoningTokens
		}
		merged.OutputTokens = sumUsageTokens(baseOutput, merged.ReasoningTokens)
	} else {
		if next.OutputTokens != 0 {
			merged.OutputTokens = next.OutputTokens
		}
		if next.ReasoningTokens != 0 {
			merged.ReasoningTokens = next.ReasoningTokens
		}
	}
	if next.CachedTokens != 0 {
		merged.CachedTokens = next.CachedTokens
	}
	if next.CacheCreationTokens != 0 {
		merged.CacheCreationTokens = next.CacheCreationTokens
	}
	if next.ResponseModel != "" {
		merged.ResponseModel = next.ResponseModel
	}
	if tier := strings.TrimSpace(next.ResponseServiceTier); tier != "" {
		merged.ResponseServiceTier = tier
	}
	total := sumUsageTokens(merged.InputTokens, merged.OutputTokens)
	if next.TotalTokens > total {
		total = next.TotalTokens
	}
	if current.TotalTokens > total {
		total = current.TotalTokens
	}
	merged.TotalTokens = total
	return merged
}

func reportsReasoningSeparately(provider string) bool {
	switch strings.ToLower(strings.TrimSpace(provider)) {
	case "aistudio", "antigravity", "gemini", "gemini-interactions", "google-ultra", "vertex":
		return true
	default:
		return false
	}
}

func (r *UsageReporter) PublishAdditionalModel(ctx context.Context, model string, detail usage.Detail) {
	record, ok := r.buildAdditionalModelRecord(model, detail)
	if !ok {
		return
	}
	usage.PublishRecord(usage.WithManager(ctx, r.manager), record)
}

// ObserveAdditionalModel stages secondary-model usage until the primary
// stream reaches a successful terminal event.
func (r *UsageReporter) ObserveAdditionalModel(model string, detail usage.Detail) {
	if r == nil {
		return
	}
	model = strings.TrimSpace(model)
	detail = normalizeUsageDetailTotal(detail)
	if model == "" || !hasNonZeroTokenUsage(detail) {
		return
	}
	r.mu.Lock()
	if !r.published {
		r.observedAdditional = append(r.observedAdditional, observedModelUsage{model: model, detail: detail})
	}
	r.mu.Unlock()
}

func (r *UsageReporter) buildAdditionalModelRecord(model string, detail usage.Detail) (usage.Record, bool) {
	if r == nil {
		return usage.Record{}, false
	}
	model = strings.TrimSpace(model)
	if model == "" {
		return usage.Record{}, false
	}
	detail = normalizeUsageDetailTotal(detail)
	if !hasNonZeroTokenUsage(detail) {
		return usage.Record{}, false
	}
	record := r.buildRecordForModel(model, detail, false)
	record.Auxiliary = true
	return record, true
}

func (r *UsageReporter) PublishFailure(ctx context.Context, causes ...error) {
	r.publishWithOutcome(ctx, usage.Detail{}, true, true, causes...)
}

// PublishDeliveryFailure reports a downstream interruption. Only a settled
// upstream response can contribute tokens; intermediate estimates are discarded.
func (r *UsageReporter) PublishDeliveryFailure(ctx context.Context, cause error) {
	r.publishWithOutcome(ctx, usage.Detail{}, true, false, cause)
}

// PublishFailureWithUsage preserves token counts explicitly reported by an
// upstream error response while retaining the final request failure outcome.
func (r *UsageReporter) PublishFailureWithUsage(ctx context.Context, detail usage.Detail, causes ...error) {
	r.publishWithOutcome(ctx, detail, true, true, causes...)
}

func (r *UsageReporter) TrackFailure(ctx context.Context, errPtr *error) {
	if r == nil || errPtr == nil {
		return
	}
	if *errPtr != nil {
		r.PublishFailure(ctx, *errPtr)
	}
}

func (r *UsageReporter) publishWithOutcome(ctx context.Context, detail usage.Detail, failed, explicitDetail bool, causes ...error) {
	if r == nil {
		return
	}
	ctx = usage.WithManager(ctx, r.manager)
	detail = normalizeUsageDetailTotal(detail)
	r.mu.Lock()
	if r.published {
		r.mu.Unlock()
		return
	}
	r.published = true
	settled := r.responseExecution.Status == usage.StatusCompleted || r.responseExecution.Status == usage.StatusIncomplete
	if !explicitDetail && r.observed && (!failed || settled) {
		detail = r.observedDetail
	} else if r.observed {
		preserveResponseMetadata(&detail, r.observedDetail)
		if !failed {
			media := r.observedDetail.ModalityTokens
			media.Overlay(detail.ModalityTokens)
			detail.ModalityTokens = media
		}
	}
	additional := r.observedAdditional
	responseStatus := int(r.upstreamStatusCode)
	r.observedAdditional = nil
	r.mu.Unlock()

	if !failed && r.executionDiagnostics != nil {
		r.executionDiagnostics.ClearFailureForAttempt(ctx)
	}
	primaryRecord := r.buildUsageRecord(ctx, r.model, detail, failed, true)
	target, transport := cliproxyexecutor.DispatchedEndpoint(ctx)
	primaryRecord.UpstreamTarget = target
	// A bare WS fallback observation only identifies the HTTP carrier.
	// Preserve a reporter-provided SSE classification without a wire target.
	if transport != "" && (target != "" || transport != "http" || primaryRecord.UpstreamTransport == usage.TransportUnset) {
		primaryRecord.UpstreamTransport = usage.ParseTransport(transport)
	}
	if primaryRecord.Execution.ClientTransport == usage.WSTransportWebSocket {
		if turn := cliproxyexecutor.WebsocketTurnFromContext(ctx); turn != nil {
			applyWSOutcome(&primaryRecord, turn)
		}
	}
	var cause error
	if failed {
		for _, candidate := range causes {
			if candidate != nil {
				cause = candidate
				break
			}
		}
		if cliproxyexecutor.DownstreamWebsocket(ctx) && isWebsocketReplayFailure(cause) {
			primaryRecord.Execution.WSTransfer = usage.WSTransferReplayRequired
			primaryRecord.Execution.WSRecovery = usage.WSRecoveryReplayRequested
			if primaryRecord.Execution.WSRecoveryReason == 0 {
				primaryRecord.Execution.WSRecoveryReason = cliproxyexecutor.WSRecoveryReasonParentMissing
			}
		}
		// Stage the reporting attempt's failure, even after a local retry
		// has rebound the request diagnostics to a different credential.
		var prior *cliproxyexecutor.AttemptHistory
		primaryRecord.FailureStage, primaryRecord.ErrorCode, prior = r.executionDiagnostics.FailureForAttempt(ctx, cause)
		populateUsageFailure(ctx, &primaryRecord, cause, r.diagnosticSecrets...)
		if primaryRecord.Execution.ClientTransport == usage.WSTransportWebSocket && primaryRecord.ErrorCode == "previous_response_not_found" {
			primaryRecord.Execution.WSRecovery = usage.WSRecoveryReplayRequested
			if primaryRecord.Execution.WSRecoveryReason == 0 || primaryRecord.Execution.WSRecoveryReason == cliproxyexecutor.WSRecoveryReasonInterrupted {
				primaryRecord.Execution.WSRecoveryReason = cliproxyexecutor.WSRecoveryReasonParentMissing
			}
		}
		primaryRecord.AttemptDetails = cliproxyexecutor.FinishUpstreamUsage(ctx, r.authIndex, true, primaryRecord.StatusCode, primaryRecord.UpstreamStatusCode, primaryRecord.ErrorCode)
		if primaryRecord.AttemptDetails == nil {
			primaryRecord.AttemptDetails = prior
		}
		logUsageAttemptFailure(ctx, primaryRecord, r.authName, logging.LocalPolicyReason(cause))
	} else if primaryRecord.Execution.Attempts > 1 {
		primaryRecord.AttemptDetails = cliproxyexecutor.FinishUpstreamUsage(ctx, r.authIndex, false, responseStatus, 0, "")
	}
	if !failed {
		additionalRecords := make([]usage.Record, 0, len(additional))
		for i := range additional {
			record := r.buildRecordForModel(additional[i].model, additional[i].detail, false)
			record.Auxiliary = true
			additionalRecords = append(additionalRecords, record)
		}
		publish := usage.StreamSuccessPublisher(ctx, primaryRecord, additionalRecords, responseStatus)
		r.requestUsageOutcome.PublishSuccessForAttempt(r.requestUsageAttempt, publish)
		return
	}
	publish := func() {
		if cliproxyexecutor.DownstreamWebsocket(ctx) {
			if turn := cliproxyexecutor.WebsocketTurnFromContext(ctx); turn != nil && turn.TrackDelivery {
				turn.ReportAfterDelivery(func(replay bool) {
					if replay {
						primaryRecord.Execution.WSRecovery = usage.WSRecoveryReplayRequested
						if primaryRecord.Execution.WSRecoveryReason == 0 {
							primaryRecord.Execution.WSRecoveryReason = cliproxyexecutor.WSRecoveryReasonOverload
						}
					}
					usage.PublishRecord(ctx, primaryRecord)
				})
				return
			}
		}
		usage.PublishRecord(ctx, primaryRecord)
	}
	if r.requestUsageOutcome == nil {
		publish()
		return
	}
	r.requestUsageOutcome.StageExecutionFailure(ctx, r.requestUsageAttempt, cause, publish)
}

func normalizeUsageDetailTotal(detail usage.Detail) usage.Detail {
	if detail.TotalTokens == 0 {
		input := maxUsageTokens(detail.InputTokens, detail.CachedTokens, detail.CacheCreationTokens)
		output := maxUsageTokens(detail.OutputTokens, detail.ReasoningTokens)
		total := sumUsageTokens(input, output)
		if total > 0 {
			detail.TotalTokens = total
		}
	}
	return detail
}

func hasNonZeroTokenUsage(detail usage.Detail) bool {
	return detail.InputTokens != 0 ||
		detail.OutputTokens != 0 ||
		detail.ReasoningTokens != 0 ||
		detail.CachedTokens != 0 ||
		detail.CacheCreationTokens != 0 ||
		detail.TotalTokens != 0
}

// EnsurePublished guarantees that a successful usage record is emitted once.
// Any usage observed before the terminal event is included in that record.
// This is used to ensure request counting even when upstream responses do not
// include any usage fields (tokens), especially for streaming paths.
func (r *UsageReporter) EnsurePublished(ctx context.Context) {
	if r == nil {
		return
	}
	r.publishWithOutcome(ctx, usage.Detail{}, false, false)
}

func (r *UsageReporter) buildRecord(detail usage.Detail, failed bool) usage.Record {
	if r == nil {
		return usage.Record{Detail: detail, Failed: failed, Generate: usage.GenerateFlag(true)}
	}
	return r.buildUsageRecord(nil, r.model, detail, failed, true)
}

func (r *UsageReporter) buildRecordForModel(model string, detail usage.Detail, failed bool) usage.Record {
	return r.buildUsageRecord(nil, model, detail, failed, false)
}

func (r *UsageReporter) buildUsageRecord(ctx context.Context, model string, detail usage.Detail, failed, primary bool) usage.Record {
	if r == nil {
		return usage.Record{Model: model, Detail: detail, Failed: failed, Generate: usage.GenerateFlag(true)}
	}
	ttft, firstPacket := r.responseTimings()
	record := usage.Record{
		CorrelationIDs:       r.correlation,
		RequestID:            r.requestID,
		Provider:             r.provider,
		Model:                model,
		Source:               r.source,
		SourceIsAccount:      r.sourceIsAccount,
		APIKey:               r.apiKey,
		AuthID:               r.authID,
		AuthIndex:            r.authIndex,
		RequestServiceTier:   r.requestServiceTier,
		ServiceTierSource:    r.serviceTierSource,
		EffectiveServiceTier: r.effectiveServiceTier,
		ResponseModel:        detail.ResponseModel,
		Stream:               r.stream,
		Generate:             usage.GenerateFlag(r.generate),
		ResponseServiceTier:  strings.TrimSpace(detail.ResponseServiceTier),
		RequestedAt:          r.requestedAt,
		Latency:              r.latency(),
		TTFT:                 ttft,
		FirstPacketLatency:   firstPacket,
		Failed:               failed,
		Detail:               detail,
	}
	record.ReasoningEffort, record.WorkMode = r.usageReasoning()
	// Secondary billing allocations do not own an execution or a response.
	if primary || failed {
		r.mu.Lock()
		if primary {
			record.Execution = combineExecution(r.execution, r.responseExecution)
			record.Persistent = r.persistent
			record.Persistent.Response = r.responseProtocol
			if r.link != nil && !failed {
				r.link.settle(&record.Execution, r.requestedAt)
			}
			if record.Persistent != (usage.PersistentInfo{}) && r.upstreamTransport != usage.TransportWebSocket && r.upstreamStatusCode > 0 {
				record.Persistent.Sent = true
			}
			record.UpstreamTransport = r.upstreamTransport
			record.PreviousEffort = r.previousEffort
		}
		if failed {
			record.UpstreamStatusCode = int(r.upstreamStatusCode)
			record.UpstreamRequestID = r.upstreamRequestID
		}
		r.mu.Unlock()
	}
	if r.executionDiagnostics != nil {
		diagnostics := r.executionDiagnostics.SnapshotForAttempt(ctx)
		if primary {
			record.Execution.Attempts = diagnostics.Attempts
			record.Execution.CredentialSwitches = diagnostics.CredentialSwitches
			record.Execution.ClientTransport = diagnostics.ClientTransport
			record.Execution.UpstreamTransport = diagnostics.UpstreamTransport
			record.Execution.WSTransfer = diagnostics.WSTransfer
			record.Execution.WSConnection = diagnostics.WSConnection
			record.Execution.WSRecovery = diagnostics.WSRecovery
			record.Execution.WSRecoveryReason = diagnostics.WSRecoveryReason
			record.Execution.WSInterrupt = diagnostics.WSInterrupt
			if diagnostics.ClientTransport == usage.WSTransportWebSocket && diagnostics.CredentialSwitches > 0 && diagnostics.WSRecovery == usage.WSRecoveryUnset {
				record.Execution.WSRecovery = usage.WSRecoverySwitched
			}
		}
		record.FailureStage = diagnostics.FailureStage
		record.ErrorCode = diagnostics.ErrorCode
		record.CredentialSelected = diagnostics.CredentialSelected
		record.UpstreamCommitted = diagnostics.UpstreamCommitted
		record.AuthRequestSlotConsumed = diagnostics.AuthRequestSlotConsumed
	}
	return record
}

// Keep inferred request settings separate from the upstream reply. Only
// a newly observed cutoff can replace one inherited on the same response chain.
func combineExecution(request, reply usage.ExecutionInfo) usage.ExecutionInfo {
	request.ResponseEffort = reply.ResponseEffort
	request.ResponsePersistent = reply.ResponsePersistent
	request.Status = reply.Status
	request.IncompleteReason = reply.IncompleteReason
	if reply.DeadlineAt > 0 && !(reply.DeadlineReason == usage.DeadlineUpdated && request.DeadlineReason == usage.DeadlineInherited && request.DeadlineAt == reply.DeadlineAt) {
		request.DeadlineAt, request.DeadlineReason = reply.DeadlineAt, reply.DeadlineReason
	}
	return request
}

func (r *UsageReporter) latency() time.Duration {
	if r == nil || r.requestedAt.IsZero() {
		return 0
	}
	latency := time.Since(r.requestedAt)
	if latency < 0 {
		return 0
	}
	return latency
}

func APIKeyFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	ginCtx, ok := ctx.Value("gin").(*gin.Context)
	if !ok || ginCtx == nil {
		return ""
	}
	if v, exists := ginCtx.Get("apiKey"); exists {
		switch value := v.(type) {
		case string:
			return value
		case fmt.Stringer:
			return value.String()
		default:
			return fmt.Sprintf("%v", value)
		}
	}
	return ""
}

func resolveUsageSource(auth *cliproxyauth.Auth, ctxAPIKey string) (string, bool) {
	if auth != nil {
		provider := strings.TrimSpace(auth.Provider)
		if strings.EqualFold(provider, "vertex") {
			if auth.Metadata != nil {
				if projectID, ok := auth.Metadata["project_id"].(string); ok {
					if trimmed := strings.TrimSpace(projectID); trimmed != "" {
						return trimmed, false
					}
				}
				if project, ok := auth.Metadata["project"].(string); ok {
					if trimmed := strings.TrimSpace(project); trimmed != "" {
						return trimmed, false
					}
				}
			}
		}
		if kind, value := auth.AccountInfo(); value != "" {
			source := strings.TrimSpace(value)
			return source, kind == "oauth" && auth.AllowsUsageAccountSource(source, ctxAPIKey)
		}
		if auth.Metadata != nil {
			if email, ok := auth.Metadata["email"].(string); ok {
				if trimmed := strings.TrimSpace(email); trimmed != "" {
					return trimmed, auth.AllowsUsageAccountSource(trimmed, ctxAPIKey)
				}
			}
		}
		if auth.Attributes != nil {
			if key := strings.TrimSpace(auth.Attributes["api_key"]); key != "" {
				return key, false
			}
		}
	}
	if trimmed := strings.TrimSpace(ctxAPIKey); trimmed != "" {
		return trimmed, false
	}
	return "", false
}

func isWebsocketReplayFailure(cause error) bool {
	_, ok := errors.AsType[*cliproxyexecutor.UpstreamWebsocketReplayRequiredError](cause)
	return ok
}
