package helps

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	geministream "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/gemini/stream"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

type UsageReporter struct {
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
	reporter := &UsageReporter{
		correlation:          usage.CorrelationFromContext(ctx),
		requestID:            logging.GetRequestID(ctx),
		provider:             provider,
		model:                model,
		requestedAt:          time.Now(),
		apiKey:               apiKey,
		source:               resolveUsageSource(auth, apiKey),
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
	usage.PublishRecord(ctx, record)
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
		}
		// Stage the reporting attempt's failure, even after a local retry
		// has rebound the request diagnostics to a different credential.
		var prior *cliproxyexecutor.AttemptHistory
		primaryRecord.FailureStage, primaryRecord.ErrorCode, prior = r.executionDiagnostics.FailureForAttempt(ctx, cause)
		populateUsageFailure(ctx, &primaryRecord, cause, r.diagnosticSecrets...)
		primaryRecord.AttemptDetails = cliproxyexecutor.FinishUpstreamUsage(ctx, r.authIndex, true, primaryRecord.StatusCode, primaryRecord.UpstreamStatusCode, primaryRecord.ErrorCode)
		if primaryRecord.AttemptDetails == nil {
			primaryRecord.AttemptDetails = prior
		}
		logUsageAttemptFailure(ctx, primaryRecord, r.authName, logging.LocalPolicyReason(cause))
	} else if primaryRecord.Execution.Attempts > 1 {
		primaryRecord.AttemptDetails = cliproxyexecutor.FinishUpstreamUsage(ctx, r.authIndex, false, responseStatus, 0, "")
	}
	additionalRecords := make([]usage.Record, 0, len(additional))
	if !failed {
		for i := range additional {
			record := r.buildRecordForModel(additional[i].model, additional[i].detail, false)
			record.Auxiliary = true
			additionalRecords = append(additionalRecords, record)
		}
	}
	publish := func() {
		if failed && cliproxyexecutor.DownstreamWebsocket(ctx) {
			if turn := cliproxyexecutor.WebsocketTurnFromContext(ctx); turn != nil && turn.TrackDelivery {
				turn.ReportAfterDelivery(func(replay bool) {
					if replay {
						primaryRecord.Execution.WSRecovery = usage.WSRecoveryReplayRequested
					}
					usage.PublishRecord(ctx, primaryRecord)
				})
				return
			}
		}
		usage.PublishRecord(ctx, primaryRecord)
		if failed {
			return
		}
		for i := range additionalRecords {
			usage.PublishRecord(ctx, additionalRecords[i])
		}
	}
	if r.requestUsageOutcome == nil {
		publish()
		return
	}
	if failed {
		r.requestUsageOutcome.StageExecutionFailure(ctx, r.requestUsageAttempt, cause, publish)
		return
	}
	r.requestUsageOutcome.PublishSuccessForAttempt(r.requestUsageAttempt, publish)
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

func resolveUsageSource(auth *cliproxyauth.Auth, ctxAPIKey string) string {
	if auth != nil {
		provider := strings.TrimSpace(auth.Provider)
		if strings.EqualFold(provider, "vertex") {
			if auth.Metadata != nil {
				if projectID, ok := auth.Metadata["project_id"].(string); ok {
					if trimmed := strings.TrimSpace(projectID); trimmed != "" {
						return trimmed
					}
				}
				if project, ok := auth.Metadata["project"].(string); ok {
					if trimmed := strings.TrimSpace(project); trimmed != "" {
						return trimmed
					}
				}
			}
		}
		if _, value := auth.AccountInfo(); value != "" {
			return strings.TrimSpace(value)
		}
		if auth.Metadata != nil {
			if email, ok := auth.Metadata["email"].(string); ok {
				if trimmed := strings.TrimSpace(email); trimmed != "" {
					return trimmed
				}
			}
		}
		if auth.Attributes != nil {
			if key := strings.TrimSpace(auth.Attributes["api_key"]); key != "" {
				return key
			}
		}
	}
	if trimmed := strings.TrimSpace(ctxAPIKey); trimmed != "" {
		return trimmed
	}
	return ""
}

// StreamUsageBuffer keeps the final token usage while retaining a service tier
// reported on an earlier stream event.
type StreamUsageBuffer struct {
	claude *claudeStreamUsage
	detail usage.Detail
	ok     bool
}

var (
	openAIStreamModelMarker       = []byte(`"model"`)
	openAIStreamUsageMarker       = []byte(`"usage"`)
	openAIStreamServiceTierMarker = []byte(`"service_tier"`)
)

// Observe records a candidate usage detail.
func (b *StreamUsageBuffer) Observe(detail usage.Detail, ok bool) {
	if b == nil || (!ok && detail.ResponseModel == "" && detail.ResponseServiceTier == "") {
		return
	}
	media := b.detail.ModalityTokens
	media.Overlay(detail.ModalityTokens)
	if (detail.ResponseServiceTier != "" || detail.ResponseModel != "" || detail.ModalityTokens != (usage.ModalityTokens{})) && !hasNonZeroTokenUsage(detail) {
		preserveResponseMetadata(&detail, b.detail)
		b.detail.ResponseServiceTier, b.detail.ResponseModel = detail.ResponseServiceTier, detail.ResponseModel
	} else {
		preserveResponseMetadata(&detail, b.detail)
		b.detail = detail
	}
	b.detail.ModalityTokens = media
	b.ok = true
}

// ObserveOpenAIStream skips repeated metadata on ordinary chat deltas.
func (b *StreamUsageBuffer) ObserveOpenAIStream(line []byte) {
	if b == nil {
		return
	}
	if b.detail.ResponseModel != "" && !bytes.Contains(line, []byte(`\u`)) &&
		!bytes.Contains(line, []byte(`"modelVersion"`)) &&
		unchangedStreamField(line, openAIStreamModelMarker, b.detail.ResponseModel) &&
		unchangedStreamField(line, openAIStreamServiceTierMarker, b.detail.ResponseServiceTier) &&
		unchangedStreamField(line, openAIStreamUsageMarker, "") {
		return
	}
	b.Observe(ParseOpenAIStreamUsage(line))
}

// Publish stages the buffered usage detail until the reporter records a
// successful terminal event. The method name is retained for compatibility.
func (b *StreamUsageBuffer) Publish(_ context.Context, reporter *UsageReporter) bool {
	if b == nil || !b.ok || reporter == nil {
		return false
	}
	reporter.Observe(b.detail)
	return true
}

// Detail returns the buffered usage detail.
func (b *StreamUsageBuffer) Detail() (usage.Detail, bool) {
	if b == nil || !b.ok {
		return usage.Detail{}, false
	}
	return b.detail, true
}

func ParseCodexUsage(data []byte) (usage.Detail, bool) {
	if !gjson.ValidBytes(data) {
		return usage.Detail{}, false
	}
	node := gjson.GetBytes(data, "response.usage")
	hasTokens := hasOpenAIStyleUsageTokenFields(node)
	var detail usage.Detail
	if hasTokens {
		detail = parseOpenAIStyleUsageNode(node)
	}
	detail = responseMetadata(data, detail)
	return detail, hasTokens || detail.ResponseModel != "" || detail.ResponseServiceTier != ""
}

func ParseCodexImageToolUsage(data []byte) (usage.Detail, bool) {
	usageNode := gjson.ParseBytes(data).Get("response.tool_usage.image_gen")
	if !hasOpenAIStyleUsageTokenFields(usageNode) {
		return usage.Detail{}, false
	}
	detail := parseOpenAIStyleUsageNode(usageNode)
	detail.ResponseModel = usageString([]byte(usageNode.Raw), 512, "model")
	return detail, true
}

func ParseOpenAIUsage(data []byte) usage.Detail {
	if !gjson.ValidBytes(data) {
		return usage.Detail{}
	}
	node := gjson.GetBytes(data, "usage")
	var detail usage.Detail
	if hasOpenAIStyleUsageTokenFields(node) {
		detail = parseOpenAIStyleUsageNode(node)
	}
	return responseMetadata(data, detail)
}

func hasOpenAIStyleUsageTokenFields(usageNode gjson.Result) bool {
	if !usageNode.Exists() || !usageNode.IsObject() {
		return false
	}
	return usageNode.Get("prompt_tokens").Exists() ||
		usageNode.Get("input_tokens").Exists() ||
		usageNode.Get("completion_tokens").Exists() ||
		usageNode.Get("output_tokens").Exists() ||
		usageNode.Get("total_tokens").Exists() ||
		usageNode.Get("prompt_tokens_details.cached_tokens").Exists() ||
		openAIUsageCacheCreationNode(usageNode).Exists() ||
		usageNode.Get("input_tokens_details.cached_tokens").Exists() ||
		usageNode.Get("completion_tokens_details.reasoning_tokens").Exists() ||
		usageNode.Get("output_tokens_details.reasoning_tokens").Exists() || usageNode.Get("reasoning_tokens").Exists() || openAIModalities(usageNode) != (usage.ModalityTokens{})
}

func parseOpenAIStyleUsageNode(usageNode gjson.Result) usage.Detail {
	inputNode := usageNode.Get("prompt_tokens")
	if !inputNode.Exists() {
		inputNode = usageNode.Get("input_tokens")
	}
	outputNode := usageNode.Get("completion_tokens")
	if !outputNode.Exists() {
		outputNode = usageNode.Get("output_tokens")
	}
	detail := usage.Detail{
		ModalityTokens: openAIModalities(usageNode),
		InputTokens:    inputNode.Int(),
		OutputTokens:   outputNode.Int(),
		TotalTokens:    usageNode.Get("total_tokens").Int(),
	}
	cached := usageNode.Get("prompt_tokens_details.cached_tokens")
	if !cached.Exists() {
		cached = usageNode.Get("input_tokens_details.cached_tokens")
	}
	if cached.Exists() {
		detail.CachedTokens = cached.Int()
	}
	cacheCreation := openAIUsageCacheCreationNode(usageNode)
	if cacheCreation.Exists() {
		detail.CacheCreationTokens = cacheCreation.Int()
	}
	reasoning := usageNode.Get("completion_tokens_details.reasoning_tokens")
	if !reasoning.Exists() {
		reasoning = usageNode.Get("output_tokens_details.reasoning_tokens")
	}
	if !reasoning.Exists() {
		reasoning = usageNode.Get("reasoning_tokens")
	}
	if reasoning.Exists() {
		detail.ReasoningTokens = reasoning.Int()
	}
	return detail
}

func ParseOpenAIStreamUsage(line []byte) (usage.Detail, bool) {
	if !bytes.Contains(line, openAIStreamUsageMarker) && !bytes.Contains(line, openAIStreamServiceTierMarker) && !bytes.Contains(line, []byte(`"model`)) && !bytes.Contains(line, []byte(`\u`)) {
		return usage.Detail{}, false
	}
	payload := jsonPayload(line)
	if len(payload) == 0 || !gjson.ValidBytes(payload) {
		return usage.Detail{}, false
	}
	usageNode := gjson.GetBytes(payload, "usage")
	hasTokens := hasOpenAIStyleUsageTokenFields(usageNode)
	if !hasTokens {
		usageNode = gjson.GetBytes(payload, "response.usage")
		hasTokens = hasOpenAIStyleUsageTokenFields(usageNode)
	}
	var detail usage.Detail
	if hasTokens {
		detail = parseOpenAIStyleUsageNode(usageNode)
	}
	detail = responseMetadata(payload, detail)
	return detail, hasTokens || detail.ResponseModel != "" || detail.ResponseServiceTier != ""
}

func openAIUsageCacheCreationNode(node gjson.Result) gjson.Result {
	// Keep the existing local aliases first when an upstream sends conflicting fields.
	for _, path := range []string{
		"input_tokens_details.cache_write_tokens",
		"prompt_tokens_details.cached_creation_tokens",
		"input_tokens_details.cache_creation_tokens",
		"prompt_tokens_details.cache_creation_tokens",
		"prompt_tokens_details.cache_write_tokens",
	} {
		if value := node.Get(path); value.Exists() {
			return value
		}
	}
	return gjson.Result{}
}

func ParseClaudeUsage(data []byte) usage.Detail {
	var value translatorcommon.ClaudeUsage
	value.Merge(gjson.ParseBytes(data).Get("usage"))
	return responseMetadata(data, claudeUsageDetail(value))
}

func ParseClaudeStreamUsage(line []byte) (usage.Detail, bool) {
	node, _ := claudeStreamUsageNode(line)
	var value translatorcommon.ClaudeUsage
	valid := value.Merge(node)
	return claudeUsageDetail(value), valid
}

// ObserveGeminiUsage accepts frame counters before estimating a missing total.
// Only an explicit terminal total can disprove earlier thought tokens.
func (r *UsageReporter) ObserveGeminiUsage(detail usage.Detail, terminal bool) {
	if r == nil {
		return
	}
	if !terminal || detail.InputTokens <= 0 || detail.OutputTokens <= 0 || detail.TotalTokens != sumUsageTokens(detail.InputTokens, detail.OutputTokens) {
		r.Observe(detail)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.published {
		return
	}
	preserveResponseMetadata(&detail, r.observedDetail)
	media := r.observedDetail.ModalityTokens
	media.Overlay(detail.ModalityTokens)
	detail.ModalityTokens = media
	r.observedDetail = detail
	r.observed = true
}

func parseGeminiFamilyUsageDetail(node gjson.Result) usage.Detail {
	return withGoogleUsageTotal(geminiFrameCounters(node))
}

func withGoogleUsageTotal(detail usage.Detail) usage.Detail {
	if detail.TotalTokens == 0 {
		detail.TotalTokens = sumUsageTokens(detail.InputTokens, detail.OutputTokens)
	}
	return detail
}

func geminiFrameCounters(node gjson.Result) usage.Detail {
	reasoningTokens := firstInteractionsUsageNode(node, "thoughtsTokenCount", "thoughts_token_count").Int()
	detail := usage.Detail{
		ModalityTokens:  geminiModalities(node),
		InputTokens:     sumUsageTokens(firstInteractionsUsageNode(node, "promptTokenCount", "prompt_token_count").Int(), firstInteractionsUsageNode(node, "toolUsePromptTokenCount", "tool_use_prompt_token_count").Int()),
		OutputTokens:    sumUsageTokens(firstInteractionsUsageNode(node, "candidatesTokenCount", "candidates_token_count").Int(), reasoningTokens),
		ReasoningTokens: reasoningTokens,
		TotalTokens:     firstInteractionsUsageNode(node, "totalTokenCount", "total_token_count").Int(),
		CachedTokens:    firstInteractionsUsageNode(node, "cachedContentTokenCount", "cached_content_token_count").Int(),
	}
	detail.ResponseServiceTier = usageString([]byte(node.Raw), 128, "serviceTier", "service_tier", "trafficType")
	return detail
}

// interactionsModalities overlays native modality breakdowns without adding
// them to the inclusive input, output or cached totals.
func interactionsModalities(node gjson.Result) usage.ModalityTokens {
	m := openAIModalities(node)
	if !strings.Contains(node.Raw, "_tokens_by_modality") {
		return m
	}
	var native usage.ModalityTokens
	read := func(key string, text, image, audio **int64) {
		list := node.Get(key)
		if !list.IsArray() {
			return
		}
		list.ForEach(func(_, item gjson.Result) bool {
			n := reportedCount(firstInteractionsUsageNode(item, "tokens", "token_count", "tokenCount"))
			if n == nil {
				return true
			}
			var dst **int64
			switch strings.ToLower(item.Get("modality").Str) {
			case "image":
				dst = image
			case "audio":
				dst = audio
			case "text":
				dst = text
			default:
				return true
			}
			if *dst != nil {
				*n = sumUsageTokens(**dst, *n)
			}
			*dst = n
			return true
		})
	}
	read("input_tokens_by_modality", &native.TextInputTokens, &native.ImageInputTokens, &native.AudioInputTokens)
	read("tool_use_tokens_by_modality", &native.TextInputTokens, &native.ImageInputTokens, &native.AudioInputTokens)
	read("output_tokens_by_modality", &native.TextOutputTokens, &native.ImageOutputTokens, &native.AudioOutputTokens)
	read("cached_tokens_by_modality", &native.CachedTextTokens, &native.CachedImageTokens, &native.CachedAudioTokens)
	m.Overlay(native)
	return m
}

func parseInteractionsUsageDetail(node gjson.Result) usage.Detail {
	cacheReadTokens := firstInteractionsUsageNode(node, "cache_read_tokens", "cacheReadTokens").Int()
	cachedTokens := firstInteractionsUsageNode(node, "cached_tokens", "cachedContentTokenCount", "total_cached_tokens").Int()
	if cachedTokens == 0 {
		cachedTokens = cacheReadTokens
	}
	reasoningTokens := firstInteractionsUsageNode(node, "reasoning_tokens", "thoughtsTokenCount", "total_thought_tokens").Int()
	input, _ := translatorcommon.InteractionsInputTokens(node)
	output, _ := translatorcommon.InteractionsOutputTokens(node)
	return usage.Detail{
		ModalityTokens:      interactionsModalities(node),
		InputTokens:         input,
		OutputTokens:        output,
		ReasoningTokens:     reasoningTokens,
		TotalTokens:         firstInteractionsUsageNode(node, "total_tokens", "totalTokenCount").Int(),
		CachedTokens:        cachedTokens,
		CacheCreationTokens: firstInteractionsUsageNode(node, "cache_creation_tokens", "cacheCreationTokens", "cache_write_tokens", "cacheWriteTokens").Int(),
	}
}

func sumUsageTokens(values ...int64) int64 {
	var total int64
	for _, value := range values {
		if value <= 0 {
			continue
		}
		if total > math.MaxInt64-value {
			return math.MaxInt64
		}
		total += value
	}
	return total
}

func maxUsageTokens(values ...int64) int64 {
	var maximum int64
	for _, value := range values {
		if value > maximum {
			maximum = value
		}
	}
	return maximum
}

func firstInteractionsUsageNode(root gjson.Result, paths ...string) gjson.Result {
	for _, path := range paths {
		if value := root.Get(path); value.Exists() {
			return value
		}
	}
	return gjson.Result{}
}

func hasUsageDetail(detail usage.Detail) bool {
	return hasNonZeroTokenUsage(detail)
}

// ParseInteractionsUsage extracts usage from native Interactions response envelopes.
func ParseInteractionsUsage(data []byte) usage.Detail {
	node := translatorcommon.InteractionsUsage(gjson.ParseBytes(data))
	return withGoogleUsageTotal(interactionsFrameCounters(data, node))
}

func interactionsFrameCounters(data []byte, node gjson.Result) usage.Detail {
	if !node.Exists() {
		node, _ = geminiUsageNode(data)
	}
	if !node.Exists() {
		return responseMetadata(data, usage.Detail{})
	}
	if firstInteractionsUsageNode(node, "promptTokenCount", "candidatesTokenCount", "prompt_token_count", "candidates_token_count", "thoughts_token_count").Exists() {
		detail := geminiFrameCounters(node)
		return responseMetadata(data, detail)
	}
	detail := parseInteractionsUsageDetail(node)
	return responseMetadata(data, detail)
}

// ParseInteractionsStreamUsage extracts usage from a native Interactions stream event.
func ParseInteractionsStreamUsage(line []byte) (usage.Detail, bool) {
	payload := jsonPayload(line)
	if len(payload) == 0 {
		payload = line
	}
	if len(payload) == 0 || !gjson.ValidBytes(payload) {
		return usage.Detail{}, false
	}
	detail := ParseInteractionsUsage(payload)
	if !hasUsageDetail(detail) && detail.ResponseModel == "" && detail.ResponseServiceTier == "" {
		return usage.Detail{}, false
	}
	return detail, true
}

// ObserveInteractionsStreamUsage merges a validated event before estimating
// its total. Only translated terminal events receive missing native counters.
func (r *UsageReporter) ObserveInteractionsStreamUsage(payload []byte, terminal, translate bool) []byte {
	if r == nil || len(payload) == 0 || payload[0] != '{' {
		return payload
	}
	node, path := translatorcommon.InteractionsUsageWithPath(gjson.ParseBytes(payload))
	frame := interactionsFrameCounters(payload, node)
	if !hasUsageDetail(frame) && frame.ResponseModel == "" && frame.ResponseServiceTier == "" {
		return payload
	}
	r.ObserveGeminiUsage(frame, terminal)
	if !terminal || !translate || !node.Get("total_output_tokens").Exists() {
		return payload
	}
	r.mu.Lock()
	detail := r.observedDetail
	r.mu.Unlock()
	if detail.TotalTokens == 0 {
		return payload
	}
	raw := node.Raw
	if detail.ReasoningTokens > 0 && !firstInteractionsUsageNode(node, "total_thought_tokens", "reasoning_tokens", "thoughtsTokenCount").Exists() {
		raw, _ = sjson.Set(raw, "total_thought_tokens", detail.ReasoningTokens)
	}
	if !firstInteractionsUsageNode(node, "total_tokens", "totalTokenCount").Exists() {
		raw, _ = sjson.Set(raw, "total_tokens", detail.TotalTokens)
	}
	if raw == node.Raw {
		return payload
	}
	out, _ := sjson.SetRawBytes(payload, path, []byte(raw))
	return out
}

// geminiUsageNode returns the source key only for metadata with counters.
func geminiUsageNode(payload []byte) (gjson.Result, string) {
	if !bytes.Contains(payload, []byte("Metadata")) && !bytes.Contains(payload, []byte("_metadata")) && !bytes.Contains(payload, []byte(`\u`)) {
		return gjson.Result{}, ""
	}
	var metadata gjson.Result
	for _, key := range []string{"usageMetadata", "usage_metadata", "cpaUsageMetadata", "cpa_usage_metadata"} {
		if node := gjson.GetBytes(payload, key); node.IsObject() {
			if geministream.HasCounters(node) {
				return node, key
			}
			if !metadata.Exists() {
				metadata = node
			}
		}
	}
	return metadata, ""
}

func ParseGeminiUsage(data []byte) usage.Detail {
	node, _ := geminiUsageNode(data)
	if !node.Exists() {
		return responseMetadata(data, usage.Detail{})
	}
	return responseMetadata(data, parseGeminiFamilyUsageDetail(node))
}

func ParseGeminiStreamUsage(line []byte) (usage.Detail, bool) {
	detail, present, _ := ParseGeminiStreamUsageFrame(line)
	return withGoogleUsageTotal(detail), present
}

// ParseGeminiStreamUsageFrame keeps raw counters without inferring a total.
// Only an unfiltered usage report can complete a split terminal event early.
func ParseGeminiStreamUsageFrame(line []byte) (detail usage.Detail, present, unfiltered bool) {
	payload := jsonPayload(line)
	if len(payload) == 0 || !gjson.ValidBytes(payload) {
		return usage.Detail{}, false, false
	}
	node, key := geminiUsageNode(payload)
	if !node.Exists() {
		return responseMetadata(payload, usage.Detail{}), false, false
	}
	return responseMetadata(payload, geminiFrameCounters(node)), key != "", key == "usageMetadata" || key == "usage_metadata"
}

func ParseAntigravityUsage(data []byte) usage.Detail {
	usageNode := gjson.ParseBytes(data)
	node := usageNode.Get("response.usageMetadata")
	if !node.Exists() {
		node = usageNode.Get("response.usage_metadata")
	}
	if !node.Exists() {
		node = usageNode.Get("usageMetadata")
	}
	if !node.Exists() {
		node = usageNode.Get("usage_metadata")
	}
	if !node.Exists() {
		return responseMetadata(data, usage.Detail{})
	}
	return responseMetadata(data, parseGeminiFamilyUsageDetail(node))
}

func ParseAntigravityStreamUsage(line []byte) (usage.Detail, bool) {
	payload := jsonPayload(line)
	if len(payload) == 0 || !gjson.ValidBytes(payload) {
		return usage.Detail{}, false
	}
	node := gjson.GetBytes(payload, "response.usageMetadata")
	if !node.Exists() {
		node = gjson.GetBytes(payload, "response.usage_metadata")
	}
	if !node.Exists() {
		node = gjson.GetBytes(payload, "usageMetadata")
	}
	if !node.Exists() {
		node = gjson.GetBytes(payload, "usage_metadata")
	}
	if !node.Exists() {
		return responseMetadata(payload, usage.Detail{}), false
	}
	return responseMetadata(payload, parseGeminiFamilyUsageDetail(node)), true
}

var stopChunkWithoutUsage sync.Map

func rememberStopWithoutUsage(traceID string) {
	stopChunkWithoutUsage.Store(traceID, struct{}{})
	time.AfterFunc(10*time.Minute, func() { stopChunkWithoutUsage.Delete(traceID) })
}

// GeminiTerminalAwaitsUsage reports whether a terminal stop event omits usage
// that may arrive in a follow-up event.
func GeminiTerminalAwaitsUsage(payload []byte) bool {
	if len(payload) == 0 || !gjson.ValidBytes(payload) {
		return false
	}
	if gjson.GetBytes(payload, "candidates.0.finishReason").String() != "" || gjson.GetBytes(payload, "candidates.0.finish_reason").String() != "" {
		return !geministream.HasCounters(gjson.GetBytes(payload, "usageMetadata")) && !geministream.HasCounters(gjson.GetBytes(payload, "usage_metadata"))
	}
	return isStopChunkWithoutUsage(payload)
}

// FilterGeminiStreamUsage keeps a trailing usage frame intact even without a
// trace ID. Terminal state belongs to this request only.
func FilterGeminiStreamUsage(payload []byte, terminalSeen bool) []byte {
	if terminalSeen || gjson.GetBytes(payload, "candidates.0.finish_reason").String() != "" {
		return payload
	}
	filtered, _ := StripUsageMetadataFromJSON(payload)
	return filtered
}

// FilterSSEUsageMetadata removes usageMetadata from SSE events that are not
// terminal (finishReason != "stop"). Stop chunks are left untouched. This
// function is shared between aistudio and antigravity executors.
func FilterSSEUsageMetadata(payload []byte) []byte {
	if len(payload) == 0 {
		return payload
	}

	lines := bytes.Split(payload, []byte("\n"))
	modified := false
	foundData := false
	for idx, line := range lines {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 || !bytes.HasPrefix(trimmed, []byte("data:")) {
			continue
		}
		foundData = true
		dataIdx := bytes.Index(line, []byte("data:"))
		if dataIdx < 0 {
			continue
		}
		rawJSON := bytes.TrimSpace(line[dataIdx+5:])
		traceID := gjson.GetBytes(rawJSON, "traceId").String()
		if isStopChunkWithoutUsage(rawJSON) && traceID != "" {
			rememberStopWithoutUsage(traceID)
			continue
		}
		if traceID != "" {
			if _, ok := stopChunkWithoutUsage.Load(traceID); ok && hasUsageMetadata(rawJSON) {
				stopChunkWithoutUsage.Delete(traceID)
				continue
			}
		}

		cleaned, changed := StripUsageMetadataFromJSON(rawJSON)
		if !changed {
			continue
		}
		var rebuilt []byte
		rebuilt = append(rebuilt, line[:dataIdx]...)
		rebuilt = append(rebuilt, []byte("data:")...)
		if len(cleaned) > 0 {
			rebuilt = append(rebuilt, ' ')
			rebuilt = append(rebuilt, cleaned...)
		}
		lines[idx] = rebuilt
		modified = true
	}
	if !modified {
		if !foundData {
			// Handle payloads that are raw JSON without SSE data: prefix.
			trimmed := bytes.TrimSpace(payload)
			cleaned, changed := StripUsageMetadataFromJSON(trimmed)
			if !changed {
				return payload
			}
			return cleaned
		}
		return payload
	}
	return bytes.Join(lines, []byte("\n"))
}

// StripUsageMetadataFromJSON drops usageMetadata unless finishReason is present (terminal).
// It handles both formats:
// - Aistudio: candidates.0.finishReason
// - Antigravity: response.candidates.0.finishReason
func StripUsageMetadataFromJSON(rawJSON []byte) ([]byte, bool) {
	jsonBytes := bytes.TrimSpace(rawJSON)
	if len(jsonBytes) == 0 || !gjson.ValidBytes(jsonBytes) {
		return rawJSON, false
	}

	// Check for finishReason in both aistudio and antigravity formats
	finishReason := gjson.GetBytes(jsonBytes, "candidates.0.finishReason")
	if !finishReason.Exists() {
		finishReason = gjson.GetBytes(jsonBytes, "response.candidates.0.finishReason")
	}
	terminalReason := finishReason.Exists() && strings.TrimSpace(finishReason.String()) != ""

	// Terminal chunk: keep as-is.
	if terminalReason {
		return rawJSON, false
	}

	if !hasUsageMetadata(jsonBytes) {
		return rawJSON, false
	}

	cleaned := jsonBytes
	var changed bool
	for _, item := range []struct {
		source string
		target string
	}{
		{source: "usageMetadata", target: "cpaUsageMetadata"},
		{source: "usage_metadata", target: "cpaUsageMetadata"},
		{source: "response.usageMetadata", target: "response.cpaUsageMetadata"},
		{source: "response.usage_metadata", target: "response.cpaUsageMetadata"},
	} {
		usageMetadata := gjson.GetBytes(cleaned, item.source)
		if !usageMetadata.Exists() {
			continue
		}
		cleaned, _ = sjson.SetRawBytes(cleaned, item.target, []byte(usageMetadata.Raw))
		cleaned, _ = sjson.DeleteBytes(cleaned, item.source)
		changed = true
	}

	return cleaned, changed
}

func hasUsageMetadata(jsonBytes []byte) bool {
	if len(jsonBytes) == 0 || !gjson.ValidBytes(jsonBytes) {
		return false
	}
	if gjson.GetBytes(jsonBytes, "usageMetadata").Exists() {
		return true
	}
	if gjson.GetBytes(jsonBytes, "response.usageMetadata").Exists() {
		return true
	}
	if gjson.GetBytes(jsonBytes, "usage_metadata").Exists() {
		return true
	}
	if gjson.GetBytes(jsonBytes, "response.usage_metadata").Exists() {
		return true
	}
	return false
}

func isStopChunkWithoutUsage(jsonBytes []byte) bool {
	if len(jsonBytes) == 0 || !gjson.ValidBytes(jsonBytes) {
		return false
	}
	finishReason := gjson.GetBytes(jsonBytes, "candidates.0.finishReason")
	if !finishReason.Exists() {
		finishReason = gjson.GetBytes(jsonBytes, "response.candidates.0.finishReason")
	}
	trimmed := strings.TrimSpace(finishReason.String())
	if !finishReason.Exists() || trimmed == "" {
		return false
	}
	return !hasUsageMetadata(jsonBytes)
}

func JSONPayload(line []byte) []byte {
	return jsonPayload(line)
}

func jsonPayload(line []byte) []byte {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return nil
	}
	if bytes.Equal(trimmed, []byte("[DONE]")) {
		return nil
	}
	if bytes.HasPrefix(trimmed, []byte("event:")) {
		return nil
	}
	if bytes.HasPrefix(trimmed, []byte("data:")) {
		trimmed = bytes.TrimSpace(trimmed[len("data:"):])
	}
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil
	}
	return trimmed
}

func isWebsocketReplayFailure(cause error) bool {
	_, ok := errors.AsType[*cliproxyexecutor.UpstreamWebsocketReplayRequiredError](cause)
	return ok
}
