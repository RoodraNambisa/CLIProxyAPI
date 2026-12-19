package executor

import (
	"context"
	"errors"
	"hash/maphash"
	"math"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

const providerPreparedRequestsMetadataKey = "provider_prepared_requests"

// ChatGPTWebUploadRequiredMetadataKey is a preflight-derived capability flag,
// not a client-supplied value. It does not affect other providers.
const ChatGPTWebUploadRequiredMetadataKey = "chatgpt_web_upload_required"

func ChatGPTWebUploadRequired(opts Options) bool {
	required, _ := opts.Metadata[ChatGPTWebUploadRequiredMetadataKey].(bool)
	return required
}

// RequestOperation identifies the Manager entrypoint preparing a provider request.
type RequestOperation uint8

const (
	RequestOperationExecute RequestOperation = iota
	RequestOperationCount
	RequestOperationStream
)

// ProviderRequestPreparationScope describes whether a deterministic preflight
// failure applies to the whole client request or only to one provider.
type ProviderRequestPreparationScope string

const (
	ProviderRequestPreparationGlobalInvalid        ProviderRequestPreparationScope = "global_invalid"
	ProviderRequestPreparationProviderIncompatible ProviderRequestPreparationScope = "provider_incompatible"
)

type providerRequestPreparationError struct {
	scope ProviderRequestPreparationScope
	cause error
}

func (e *providerRequestPreparationError) Error() string {
	if e == nil || e.cause == nil {
		return "provider request preparation failed"
	}
	return e.cause.Error()
}

func (e *providerRequestPreparationError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

func (e *providerRequestPreparationError) ProviderRequestPreparationScope() ProviderRequestPreparationScope {
	if e == nil {
		return ProviderRequestPreparationGlobalInvalid
	}
	return e.scope
}

// NewGlobalProviderRequestPreparationError marks an error as applying to the
// entire client request. Manager must not silently try another provider.
func NewGlobalProviderRequestPreparationError(err error) error {
	if err == nil {
		return nil
	}
	return &providerRequestPreparationError{scope: ProviderRequestPreparationGlobalInvalid, cause: err}
}

// NewProviderIncompatibleRequestPreparationError marks an otherwise valid
// request as unsupported by one provider, allowing provider-level fallback.
func NewProviderIncompatibleRequestPreparationError(err error) error {
	if err == nil {
		return nil
	}
	return &providerRequestPreparationError{scope: ProviderRequestPreparationProviderIncompatible, cause: err}
}

// ProviderRequestPreparationScopeOf returns the explicit preflight scope.
// Unclassified errors are global failures by default.
func ProviderRequestPreparationScopeOf(err error) ProviderRequestPreparationScope {
	var classified interface {
		ProviderRequestPreparationScope() ProviderRequestPreparationScope
	}
	if errors.As(err, &classified) && classified != nil {
		return classified.ProviderRequestPreparationScope()
	}
	return ProviderRequestPreparationGlobalInvalid
}

// WithProviderPreparedRequest returns an Options copy carrying one immutable,
// provider-owned preflight result. The nested maps are copied so one request
// cannot mutate another provider's prepared state.
func WithProviderPreparedRequest(opts Options, provider string, prepared any) Options {
	provider = strings.ToLower(strings.TrimSpace(provider))
	if provider == "" || prepared == nil {
		return opts
	}
	metadata := make(map[string]any, len(opts.Metadata)+1)
	for key, value := range opts.Metadata {
		metadata[key] = value
	}
	preparedByProvider := make(map[string]any)
	if existing, ok := metadata[providerPreparedRequestsMetadataKey].(map[string]any); ok {
		preparedByProvider = make(map[string]any, len(existing)+1)
		for key, value := range existing {
			preparedByProvider[key] = value
		}
	}
	preparedByProvider[provider] = prepared
	metadata[providerPreparedRequestsMetadataKey] = preparedByProvider
	opts.Metadata = metadata
	return opts
}

// ProviderPreparedRequest returns the immutable preflight result for provider.
func ProviderPreparedRequest(opts Options, provider string) (any, bool) {
	provider = strings.ToLower(strings.TrimSpace(provider))
	if provider == "" || opts.Metadata == nil {
		return nil, false
	}
	preparedByProvider, ok := opts.Metadata[providerPreparedRequestsMetadataKey].(map[string]any)
	if !ok {
		return nil, false
	}
	prepared, ok := preparedByProvider[provider]
	return prepared, ok && prepared != nil
}

// RequestedModelMetadataKey stores the client-requested model name in Options.Metadata.
const RequestedModelMetadataKey = "requested_model"

// GenerateMetadataKey records explicit client generation intent for usage sinks.
const GenerateMetadataKey = "generate"

// RequestPathMetadataKey stores the inbound HTTP request path in Options.Metadata.
const RequestPathMetadataKey = "request_path"

// ExecutionModelOverrideMetadataKey overrides the upstream execution model while
// keeping auth selection bound to Request.Model.
const ExecutionModelOverrideMetadataKey = "execution_model_override"

// InteractionsAPIVersionMetadataKey stores the trusted Interactions route version.
const InteractionsAPIVersionMetadataKey = "interactions_api_version"

// InteractionsAPIRevisionMetadataKey stores the client-supplied Interactions revision.
const InteractionsAPIRevisionMetadataKey = "interactions_api_revision"

const (
	// StreamBufferSize bounds per-stream buffering between executor layers.
	StreamBufferSize = 16

	// PinnedAuthMetadataKey locks execution to a specific auth ID.
	PinnedAuthMetadataKey = "pinned_auth_id"
	// ImageGenerationStreamPassthroughMetadataKey requests low-overhead passthrough for
	// streaming Responses image_generation events.
	ImageGenerationStreamPassthroughMetadataKey = "image_generation_stream_passthrough"
	// ImageGenerationStreamPassthroughStateMetadataKey carries the effective passthrough
	// state after provider policy has transformed the request.
	ImageGenerationStreamPassthroughStateMetadataKey = "image_generation_stream_passthrough_state"
	// ImageGenerationMaxResultsMetadataKey limits provider-side image result
	// materialization for compatibility image endpoints.
	ImageGenerationMaxResultsMetadataKey = "image_generation_max_results"
	// ChatGPTWebIgnoreUnsupportedImageParamsMetadataKey pins the compatibility
	// endpoint's unsupported image parameter policy for one execution.
	ChatGPTWebIgnoreUnsupportedImageParamsMetadataKey = "chatgpt_web_ignore_unsupported_image_params"
	// ChatGPTWebImageConfigSnapshotMetadataKey pins Web image adaptation settings
	// after compatibility routing has accepted a request.
	ChatGPTWebImageConfigSnapshotMetadataKey = "chatgpt_web_image_config_snapshot"
	// ImageGenerationResultStateMetadataKey carries provider-confirmed image
	// generation success back to the auth result recorder.
	ImageGenerationResultStateMetadataKey = "image_generation_result_state"
	// TrustUpstreamSSEMetadataKey requests direct forwarding of trusted upstream SSE frames.
	TrustUpstreamSSEMetadataKey = "trust_upstream_sse"
	// SelectionAttemptMetadataKey stores the outer retry attempt index for auth selection.
	SelectionAttemptMetadataKey = "selection_attempt"
	// SelectedAuthMetadataKey stores the auth ID selected by the scheduler.
	SelectedAuthMetadataKey = "selected_auth_id"
	// SelectedAuthInstanceMetadataKey stores the immutable runtime instance selected by the scheduler.
	SelectedAuthInstanceMetadataKey = "selected_auth_instance_id"
	// SelectedAuthInstanceRetirementMetadataKey carries the selected instance retirement state.
	SelectedAuthInstanceRetirementMetadataKey = "selected_auth_instance_retirement"
	// StreamTerminalMarkerMetadataKey asks compatible executors to emit an internal
	// zero-payload completion marker before closing a successful stream.
	StreamTerminalMarkerMetadataKey = "stream_terminal_marker"
	// SelectedAuthCallbackMetadataKey carries an optional callback invoked with the selected auth ID.
	SelectedAuthCallbackMetadataKey = "selected_auth_callback"
	// SelectedAuthSourceCallbackMetadataKey carries an optional callback invoked with the selected provider and priority.
	SelectedAuthSourceCallbackMetadataKey = "selected_auth_source_callback"
	// ExecutionSessionMetadataKey identifies a long-lived downstream execution session.
	ExecutionSessionMetadataKey = "execution_session_id"
	// CallerScopeMetadataKey is supplied only by trusted SDK integrations and must
	// include both caller identity and its authorization scope. Never populate it
	// from an unverified client header or body field.
	CallerScopeMetadataKey = "caller_scope"
)

// ChatGPTWebImageConfigSnapshot contains request-scoped Web image adaptation settings.
type ChatGPTWebImageConfigSnapshot struct {
	UsageEstimationProfile        string
	UsageModelProfiles            map[string]string
	UsageAutoOutputQuality        string
	DefaultImageModel             string
	ModelOutputFormats            map[string][]string
	UpstreamModel                 string
	ReasoningMode                 string
	AutoCleanupLibraryOnFull      bool
	RemoteImageURLEnabled         bool
	RemoteImageURLDownloadMode    string
	NormalizeMismatchedImageMIME  bool
	NormalizeRemoteImageMIME      bool
	AdaptSizeToAspectRatio        bool
	StrictSize                    bool
	GIFAllowAspectRatioMismatch   bool
	AspectRatioMaxErrorPercent    float64
	GIFAspectRatioMaxErrorPercent *float64
	MaxResizeEdgePixels           int
	ResizeToRequestedSize         bool
	ResizeFilter                  string
	MaxImageResponseBytes         int
	MaxN                          int
	NAggregationConcurrency       int
	NAggregationMaxRetries        int
	NAggregationReturnPartial     bool
}

// OutputAspectRatioTolerance selects only the requested output format's tolerance.
func (s ChatGPTWebImageConfigSnapshot) OutputAspectRatioTolerance(format string) float64 {
	if strings.EqualFold(strings.TrimSpace(format), "gif") && s.GIFAspectRatioMaxErrorPercent != nil {
		return *s.GIFAspectRatioMaxErrorPercent
	}
	return s.AspectRatioMaxErrorPercent
}

// Clone keeps request policies independent of later metadata or config edits.
func (s ChatGPTWebImageConfigSnapshot) Clone() ChatGPTWebImageConfigSnapshot {
	if s.UsageModelProfiles != nil {
		cloned := make(map[string]string, len(s.UsageModelProfiles))
		for k, v := range s.UsageModelProfiles {
			cloned[k] = v
		}
		s.UsageModelProfiles = cloned
	}
	if s.GIFAspectRatioMaxErrorPercent != nil {
		value := *s.GIFAspectRatioMaxErrorPercent
		s.GIFAspectRatioMaxErrorPercent = &value
	}
	if s.ModelOutputFormats != nil {
		cloned := make(map[string][]string, len(s.ModelOutputFormats))
		for k, v := range s.ModelOutputFormats {
			cloned[k] = append([]string(nil), v...)
		}
		s.ModelOutputFormats = cloned
	}
	return s
}

// ImageGenerationStreamPassthroughState reports whether the selected upstream request
// still contains an image generation tool after provider policy is applied.
type ImageGenerationStreamPassthroughState struct {
	enabled atomic.Bool
}

// SetEnabled updates the effective image stream passthrough state.
func (s *ImageGenerationStreamPassthroughState) SetEnabled(enabled bool) {
	if s != nil {
		s.enabled.Store(enabled)
	}
}

// Enabled returns the effective image stream passthrough state.
func (s *ImageGenerationStreamPassthroughState) Enabled() bool {
	return s != nil && s.enabled.Load()
}

// ImageGenerationResultState records how many completed images an upstream
// provider returned. Merely accepting a request with an image tool is not success.
type ImageGenerationResultState struct {
	succeededCount atomic.Int64
	producedCount  atomic.Int64
}

// MarkSucceeded records provider-confirmed image output.
func (s *ImageGenerationResultState) MarkSucceeded() {
	s.AddSucceeded(1)
}

// AddSucceeded records provider-confirmed image output.
func (s *ImageGenerationResultState) AddSucceeded(count int) {
	if s != nil && count > 0 {
		s.succeededCount.Add(int64(count))
	}
}

// Succeeded reports whether provider-confirmed image output was produced.
func (s *ImageGenerationResultState) Succeeded() bool {
	return s.SucceededCount() > 0
}

// SucceededCount returns the number of provider-confirmed image outputs.
func (s *ImageGenerationResultState) SucceededCount() int64 {
	if s == nil {
		return 0
	}
	return s.succeededCount.Load()
}

// AddProduced records images that were generated and downloaded even if local
// post-processing later prevents them from reaching the client.
func (s *ImageGenerationResultState) AddProduced(count int) {
	if s != nil && count > 0 {
		s.producedCount.Add(int64(count))
	}
}

// ProducedCount returns the number of generated and downloaded images.
func (s *ImageGenerationResultState) ProducedCount() int64 {
	if s == nil {
		return 0
	}
	return s.producedCount.Load()
}

// TakeProducedCount atomically consumes generated images for quota projection.
func (s *ImageGenerationResultState) TakeProducedCount() int64 {
	if s == nil {
		return 0
	}
	return s.producedCount.Swap(0)
}

// AuthInstanceRetirement reports whether a selected runtime auth instance was retired.
type AuthInstanceRetirement interface {
	Retired() bool
}

// AuthRequestReservation represents one per-auth request-limit reservation.
// Implementations must make Commit and Release idempotent and concurrency-safe.
type AuthRequestReservation interface {
	Commit() bool
	Release() bool
	Reserved() bool
	Committed() bool
	Consumed() bool
}

// RequestExecutionDiagnostics records request ownership and upstream commit
// boundaries without attaching provider secrets to usage records.
type RequestExecutionDiagnostics struct {
	mu           sync.Mutex
	committed    bool
	slotConsumed bool
	first        executionAttempt
	current      *executionAttempt
	counts       executionCounts
	trace        attemptTrace
}

// The slot and its transport callbacks share one marker per binding. Keep the
// first marker inline so a request without retries needs no extra allocation.
type executionAttempt struct {
	diagnostics  *RequestExecutionDiagnostics
	credential   uint64
	failureStage string
	errorCode    string
	dispatched   atomic.Bool // Also read while settling usage, without taking the diagnostics lock.
	committed    bool
	number       uint16 // Zero until a dispatch is counted.
	ws           WSTransportInfo
}

type executionCounts struct {
	seed               maphash.Seed
	lastCredential     uint64
	attempts           uint16
	credentialSwitches uint16
}

// ForBootstrapRetry carries only dispatch history into a fresh stream round.
// A late reporter from the old stream cannot change the new round's state.
func (d *RequestExecutionDiagnostics) ForBootstrapRetry() *RequestExecutionDiagnostics {
	next := &RequestExecutionDiagnostics{}
	if d != nil {
		d.mu.Lock()
		next.counts = d.counts
		next.trace.first = d.trace.first
		next.trace.history = d.trace.history
		d.mu.Unlock()
	}
	return next
}

// ClearFailure removes attempt-local failure metadata before the next
// credential attempt while preserving request-level selection and commit
// ownership flags.
func (d *RequestExecutionDiagnostics) ClearFailure() {
	d.SetFailure("", "")
}

// ClearFailureForAttempt keeps a late successful reporter from clearing a
// newer attempt's failure. The transport observations survive success.
func (d *RequestExecutionDiagnostics) ClearFailureForAttempt(ctx context.Context) {
	binding, _ := executionBinding(ctx)
	d.setFailure(binding, "", "")
}

// RequestExecutionDiagnosticsSnapshot is the immutable public view persisted
// with one request usage detail.
type RequestExecutionDiagnosticsSnapshot struct {
	WSTransportInfo
	FailureStage            string
	ErrorCode               string
	CredentialSelected      bool
	UpstreamCommitted       bool
	AuthRequestSlotConsumed bool
	// Attempts counts observed upstream executions, including the first.
	// Zero means no dispatch was observed.
	Attempts uint16
	// CredentialSwitches counts changes between consecutive observed attempts.
	CredentialSwitches uint16
}

// RequestExecutionMetricsSnapshot is a monotonic process-local view of
// request preflight, selection, and upstream commit boundaries.
type RequestExecutionMetricsSnapshot struct {
	PreflightRejected       uint64 `json:"preflight_rejected"`
	AuthSlotReserved        uint64 `json:"auth_slot_reserved"`
	AuthSlotReleased        uint64 `json:"auth_slot_released"`
	UpstreamCommitted       uint64 `json:"upstream_committed"`
	AuthRequestLimited      uint64 `json:"auth_request_limited"`
	SelectedButNotCommitted uint64 `json:"selected_but_not_committed"`
}

// RequestExecutionMetrics owns process-local counters shared by all attempts
// of user model requests. Lifecycle and maintenance traffic must not use it.
type RequestExecutionMetrics struct {
	preflightRejected       atomic.Uint64
	authSlotReserved        atomic.Uint64
	authSlotReleased        atomic.Uint64
	upstreamCommitted       atomic.Uint64
	authRequestLimited      atomic.Uint64
	selectedButNotCommitted atomic.Uint64
}

// RecordPreflightRejected records one request rejected before credential
// selection.
func (m *RequestExecutionMetrics) RecordPreflightRejected() {
	if m != nil {
		m.preflightRejected.Add(1)
	}
}

// RecordAuthRequestLimited records one final request-limit rejection.
func (m *RequestExecutionMetrics) RecordAuthRequestLimited() {
	if m != nil {
		m.authRequestLimited.Add(1)
	}
}

// Snapshot returns the current monotonic counters.
func (m *RequestExecutionMetrics) Snapshot() RequestExecutionMetricsSnapshot {
	if m == nil {
		return RequestExecutionMetricsSnapshot{}
	}
	return RequestExecutionMetricsSnapshot{
		PreflightRejected:       m.preflightRejected.Load(),
		AuthSlotReserved:        m.authSlotReserved.Load(),
		AuthSlotReleased:        m.authSlotReleased.Load(),
		UpstreamCommitted:       m.upstreamCommitted.Load(),
		AuthRequestLimited:      m.authRequestLimited.Load(),
		SelectedButNotCommitted: m.selectedButNotCommitted.Load(),
	}
}

// SetFailure stores the final safe failure classification for the request.
func (d *RequestExecutionDiagnostics) SetFailure(stage, code string) {
	d.setFailure(nil, stage, code)
}

func (d *RequestExecutionDiagnostics) setFailure(binding *executionAttempt, stage, code string) {
	if d == nil {
		return
	}
	d.mu.Lock()
	a := d.attemptLocked(binding)
	a.failureStage = strings.TrimSpace(stage)
	a.errorCode = strings.TrimSpace(code)
	d.mu.Unlock()
}

// Transport callbacks keep the original reservation across retries. A stream
// can also carry just its usage token, or inherit a parent turn's binding.
func executionBinding(ctx context.Context) (*executionAttempt, *upstreamAttemptState) {
	state := usageAttemptState(ctx)
	if state != nil && state.commit.attempt != nil {
		return state.commit.attempt, state
	}
	if attempt := RequestUsageAttemptFromContext(ctx); attempt != nil {
		return attempt.binding, state
	}
	return nil, state
}

func (d *RequestExecutionDiagnostics) attemptLocked(binding *executionAttempt) *executionAttempt {
	if binding != nil && binding.diagnostics == d {
		return binding
	}
	if d.current != nil {
		return d.current
	}
	// Preflight diagnostics use the inline entry until a credential is bound.
	return &d.first
}

func (d *RequestExecutionDiagnostics) beginAttempt(credentialID string) *executionAttempt {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	attempt := &d.first
	if d.current != nil {
		attempt = &executionAttempt{}
	}
	attempt.failureStage, attempt.errorCode = "", ""
	attempt.diagnostics = d
	if credentialID != "" {
		if d.counts.seed == (maphash.Seed{}) {
			d.counts.seed = maphash.MakeSeed()
		}
		attempt.credential = maphash.String(d.counts.seed, credentialID)
	}
	d.current = attempt
	return attempt
}

func (attempt *executionAttempt) markUpstreamCommitted(slotConsumed, dispatched bool) {
	if attempt == nil {
		return
	}
	d := attempt.diagnostics
	d.mu.Lock()
	defer d.mu.Unlock()
	d.committed = true
	d.slotConsumed = d.slotConsumed || slotConsumed
	attempt.committed = true
	if !dispatched || attempt.number != 0 {
		return
	}
	attempt.dispatched.Store(true)
	if d.counts.attempts == math.MaxUint16 {
		return
	}
	d.counts.attempts++
	attempt.number = d.counts.attempts
	d.trace.started = time.Since(attemptClockOrigin)
	if last := d.counts.lastCredential; last != 0 && attempt.credential != 0 && last != attempt.credential {
		d.counts.credentialSwitches++
	}
	d.counts.lastCredential = attempt.credential
}

// CurrentAttemptCommitted reports whether the currently bound credential
// attempt crossed its upstream commit boundary.
func (d *RequestExecutionDiagnostics) CurrentAttemptCommitted() bool {
	if d == nil {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.current != nil && d.current.committed
}

// Snapshot returns a concurrency-safe copy of the current diagnostics.
func (d *RequestExecutionDiagnostics) Snapshot() RequestExecutionDiagnosticsSnapshot {
	return d.SnapshotForAttempt(nil)
}

// SnapshotForAttempt reads the reporting attempt's observations even if a
// later selection has already rebound the slot. Counts remain request-wide.
func (d *RequestExecutionDiagnostics) SnapshotForAttempt(ctx context.Context) RequestExecutionDiagnosticsSnapshot {
	if d == nil {
		return RequestExecutionDiagnosticsSnapshot{}
	}
	binding, _ := executionBinding(ctx)
	d.mu.Lock()
	defer d.mu.Unlock()
	a := d.attemptLocked(binding)
	return RequestExecutionDiagnosticsSnapshot{
		WSTransportInfo:         a.ws.snapshot(),
		FailureStage:            a.failureStage,
		ErrorCode:               a.errorCode,
		CredentialSelected:      d.current != nil,
		UpstreamCommitted:       d.committed,
		AuthRequestSlotConsumed: d.slotConsumed,
		Attempts:                d.counts.attempts,
		CredentialSwitches:      d.counts.credentialSwitches,
	}
}

// AuthRequestSlot carries an attempt-local request-limit reservation from auth
// selection to the executor that owns the upstream commit boundary.
type AuthRequestSlot struct {
	mu                       sync.RWMutex
	reservation              AuthRequestReservation
	diagnostics              *RequestExecutionDiagnostics
	attempt                  *executionAttempt
	metrics                  *RequestExecutionMetrics
	reservationDurationNanos atomic.Uint64
}

// SetDiagnostics binds request-scoped diagnostics before auth selection.
func (s *AuthRequestSlot) SetDiagnostics(diagnostics *RequestExecutionDiagnostics) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.diagnostics = diagnostics
	s.mu.Unlock()
}

// SetMetrics attaches the model-request metrics sink used by this slot.
func (s *AuthRequestSlot) SetMetrics(metrics *RequestExecutionMetrics) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.metrics = metrics
	s.mu.Unlock()
}

// RecordReservationDuration accumulates time spent reserving fixed-window
// request capacity while the scheduler selects a credential.
func (s *AuthRequestSlot) RecordReservationDuration(duration time.Duration) {
	if s == nil || duration <= 0 {
		return
	}
	s.reservationDurationNanos.Add(uint64(duration.Nanoseconds()))
}

// ReservationDurationNanos returns the cumulative request-capacity
// reservation duration for the current downstream request.
func (s *AuthRequestSlot) ReservationDurationNanos() uint64 {
	if s == nil {
		return 0
	}
	return s.reservationDurationNanos.Load()
}

// Bind replaces the previous attempt's reservation with the next one. A still
// pending reservation is released before replacement so retries do not retain
// capacity that never reached an upstream request.
func (s *AuthRequestSlot) Bind(reservation AuthRequestReservation) {
	s.BindCredential(reservation, "")
}

// BindCredential associates a reservation with a routing identity for switch
// counting. Diagnostics retain only a request-local hash of that identity.
func (s *AuthRequestSlot) BindCredential(reservation AuthRequestReservation, credentialID string) {
	if s == nil || reservation == nil {
		return
	}
	s.mu.Lock()
	previous := s.reservation
	s.reservation = reservation
	s.attempt = s.diagnostics.beginAttempt(credentialID)
	metrics := s.metrics
	s.mu.Unlock()
	if metrics != nil && reservation.Consumed() {
		metrics.authSlotReserved.Add(1)
	}
	if previous != nil {
		if previous.Reserved() {
			settleReleasedReservation(previous, metrics)
		}
		if finished, ok := previous.(interface{ Finish() }); ok {
			finished.Finish()
		}
	}
}

func settleReleasedReservation(reservation AuthRequestReservation, metrics *RequestExecutionMetrics) bool {
	if reservation == nil || !reservation.Release() {
		return false
	}
	if metrics != nil {
		metrics.selectedButNotCommitted.Add(1)
		if reservation.Consumed() {
			metrics.authSlotReleased.Add(1)
		}
	}
	return true
}

const (
	requestUsageOutcomeOpen uint8 = iota
	requestUsageOutcomeStreamAccepted
	requestUsageOutcomeAwaitingFailure
	requestUsageOutcomeSucceeded
	requestUsageOutcomeFailed
)

// RequestUsageOutcome coordinates attempt-local usage reporters so an
// internal credential retry cannot publish multiple primary failures for one
// downstream request.
type RequestUsageOutcome struct {
	mu            sync.Mutex
	state         uint8
	bootstrap     bool
	localFailure  bool
	selected      bool // Accepted or canceled stream, including a pending late callback.
	streamAttempt *RequestUsageAttempt
	pending       requestUsagePublication // Latest report while routing is open.
	upstream      requestUsagePublication // Last dispatch, possibly awaiting its reporter.
}

// NewBootstrapUsageOutcome defers one ExecuteStream call's primary record
// until the handler commits the response or replaces this stream.
func NewBootstrapUsageOutcome() *RequestUsageOutcome {
	return &RequestUsageOutcome{bootstrap: true}
}

// ReplaceBootstrap keeps the dispatched failure when a replay fails locally.
// Retire the other round before either can publish a late report.
func (o *RequestUsageOutcome) ReplaceBootstrap(retry *RequestUsageOutcome) *RequestUsageOutcome {
	if retry == nil || retry == o {
		return o
	}
	var observed bool
	if o != nil {
		o.mu.Lock()
		observed = o.streamAttempt.dispatched() || (o.pending.publish != nil && !o.localFailure)
		o.mu.Unlock()
	}
	retry.mu.Lock()
	if !retry.selected && !retry.streamAttempt.dispatched() &&
		(retry.pending.publish == nil || observed && retry.localFailure) {
		retry.pending = requestUsagePublication{}
		retry.upstream = requestUsagePublication{}
		retry.state = requestUsageOutcomeFailed
		retry.mu.Unlock()
		return o
	}
	retry.mu.Unlock()
	if o != nil {
		o.mu.Lock()
		o.state = requestUsageOutcomeFailed
		o.pending = requestUsagePublication{}
		o.upstream = requestUsagePublication{}
		o.mu.Unlock()
	}
	return retry
}

// CommitBootstrap releases the selected round's record. The reporter may
// also finish after this call, including after downstream cancellation.
func (o *RequestUsageOutcome) CommitBootstrap() {
	if o == nil {
		return
	}
	o.mu.Lock()
	if !o.bootstrap {
		o.mu.Unlock()
		return
	}
	o.bootstrap = false
	if o.state == requestUsageOutcomeOpen {
		o.mu.Unlock()
		return
	}
	publish := o.pending.publish
	o.pending = requestUsagePublication{}
	o.mu.Unlock()
	if publish != nil {
		publish()
	}
}

// finishLocked consumes the lock. Never invoke a usage callback under it.
func (o *RequestUsageOutcome) finishLocked(state uint8, publish func()) {
	o.state = state
	o.pending = requestUsagePublication{}
	o.upstream = requestUsagePublication{}
	if o.bootstrap {
		o.pending.publish = publish
		publish = nil
	}
	o.mu.Unlock()
	if publish != nil {
		publish()
	}
}

type requestUsageOutcomeContextKey struct{}
type requestUsageAttemptContextKey struct{}

// RequestUsageAttempt identifies one provider stream attempt within a
// downstream request. Pointer identity is intentionally request-local.
type RequestUsageAttempt struct {
	binding *executionAttempt
}

func (a *RequestUsageAttempt) dispatched() bool {
	return a != nil && a.binding != nil && a.binding.dispatched.Load()
}

func usageAttemptState(ctx context.Context) *upstreamAttemptState {
	if ctx == nil {
		return nil
	}
	state, _ := ctx.Value(upstreamAttemptContextKey{}).(*upstreamAttemptState)
	return state
}

func (s *upstreamAttemptState) localFailure(cause error) bool {
	return s != nil && !s.attempted.Load() && (s.commit.attempt == nil || !s.commit.attempt.dispatched.Load()) &&
		!IsUpstreamAttemptError(cause)
}

// FailureForAttempt reads the reporting binding even if selection has moved
// on. An undispatched retry can inherit a frozen history, but cannot add a
// result or change the duration of an earlier dispatch.
func (d *RequestExecutionDiagnostics) FailureForAttempt(ctx context.Context, cause error) (stage, code string, prior *AttemptHistory) {
	if d == nil {
		return "", "", nil
	}
	binding, state := executionBinding(ctx)
	d.mu.Lock()
	a := d.attemptLocked(binding)
	if binding != nil && binding == d.current && !a.dispatched.Load() {
		prior = d.trace.history
	}
	stage, code = a.failureStage, a.errorCode
	d.mu.Unlock()
	if stage == "" && state != nil {
		if state.localFailure(cause) {
			stage = "execution"
		} else {
			stage = "upstream"
		}
	}
	return stage, code, prior
}

type requestUsagePublication struct {
	attempt *RequestUsageAttempt
	publish func()
}

// WithRequestUsageOutcome returns a context that shares one primary usage
// outcome across every provider attempt belonging to the same request.
func WithRequestUsageOutcome(ctx context.Context, outcome *RequestUsageOutcome) context.Context {
	if ctx == nil || outcome == nil {
		return ctx
	}
	return context.WithValue(ctx, requestUsageOutcomeContextKey{}, outcome)
}

// RequestUsageOutcomeFromContext returns the request-scoped primary usage
// outcome installed by Manager.
func RequestUsageOutcomeFromContext(ctx context.Context) *RequestUsageOutcome {
	if ctx == nil {
		return nil
	}
	outcome, _ := ctx.Value(requestUsageOutcomeContextKey{}).(*RequestUsageOutcome)
	return outcome
}

// WithRequestUsageAttempt returns a child context and an opaque attempt token
// used to distinguish an accepted stream from superseded provider attempts.
func WithRequestUsageAttempt(ctx context.Context) (context.Context, *RequestUsageAttempt) {
	attempt := &RequestUsageAttempt{}
	if ctx == nil {
		return ctx, attempt
	}
	// Capture this binding before the next credential can replace it.
	// Cancellation or a first-chunk error may precede the usage callback.
	if d := RequestExecutionDiagnosticsFromContext(ctx); d != nil {
		d.mu.Lock()
		attempt.binding = d.current
		d.mu.Unlock()
	}
	if outcome := RequestUsageOutcomeFromContext(ctx); outcome != nil {
		outcome.mu.Lock()
		if outcome.state == requestUsageOutcomeOpen {
			// Keep a slot for a late failure if the next attempt never dispatches.
			if prev := outcome.streamAttempt; prev != outcome.upstream.attempt && prev.dispatched() {
				outcome.upstream = requestUsagePublication{attempt: prev}
			}
			outcome.streamAttempt = attempt
		}
		outcome.mu.Unlock()
	}
	return context.WithValue(ctx, requestUsageAttemptContextKey{}, attempt), attempt
}

// RequestUsageAttemptFromContext returns the current provider stream attempt.
func RequestUsageAttemptFromContext(ctx context.Context) *RequestUsageAttempt {
	if ctx == nil {
		return nil
	}
	attempt, _ := ctx.Value(requestUsageAttemptContextKey{}).(*RequestUsageAttempt)
	return attempt
}

// Unscoped SDK callers may report without a token before stream selection.
// Once selected, only the matching stream can publish.
func (o *RequestUsageOutcome) matchesAttemptLocked(attempt *RequestUsageAttempt) bool {
	return o.streamAttempt == attempt || (o.state == requestUsageOutcomeOpen && (o.streamAttempt == nil || attempt == nil))
}

// StageFailure stages an unscoped failure until routing decides the outcome.
func (o *RequestUsageOutcome) StageFailure(publish func()) {
	o.StageFailureForAttempt(nil, publish)
}

// StageFailureForAttempt freezes the latest failed provider attempt until
// routing decides whether it was superseded or was the accepted stream.
func (o *RequestUsageOutcome) StageFailureForAttempt(attempt *RequestUsageAttempt, publish func()) {
	o.StageExecutionFailure(nil, attempt, nil, publish)
}

// StageExecutionFailure gives a dispatched failure the same priority as
// PreferUpstreamError. Cancellation and deadlines remain authoritative.
func (o *RequestUsageOutcome) StageExecutionFailure(ctx context.Context, attempt *RequestUsageAttempt, cause error, publish func()) {
	if o == nil || publish == nil {
		return
	}
	state := usageAttemptState(ctx)
	local := state.localFailure(cause)
	if state == nil && attempt != nil && attempt.binding != nil {
		// Legacy reporters may provide only the stream token.
		local = !attempt.dispatched() && !IsUpstreamAttemptError(cause)
	}
	canceled := local && executionCanceled(cause)
	o.mu.Lock()
	switch o.state {
	case requestUsageOutcomeOpen:
		if o.matchesAttemptLocked(attempt) {
			if attempt == nil {
				attempt = o.streamAttempt
			}
			o.localFailure = local && !canceled
			o.pending = requestUsagePublication{attempt: attempt, publish: publish}
			if !local {
				o.upstream = o.pending
			}
		} else if attempt != nil && o.upstream.attempt == attempt {
			o.upstream.publish = publish
		}
		o.mu.Unlock()
	case requestUsageOutcomeStreamAccepted, requestUsageOutcomeAwaitingFailure:
		if o.streamAttempt != attempt {
			o.mu.Unlock()
			return
		}
		o.localFailure = local && !canceled
		o.finishLocked(requestUsageOutcomeFailed, publish)
	default:
		o.mu.Unlock()
	}
}

// PublishSuccess clears any superseded attempt failure and publishes the
// successful primary record exactly once.
func (o *RequestUsageOutcome) PublishSuccess(publish func()) {
	o.PublishSuccessForAttempt(nil, publish)
}

// PublishSuccessForAttempt publishes a successful primary record only when
// it belongs to the accepted stream attempt, or before a stream is selected.
func (o *RequestUsageOutcome) PublishSuccessForAttempt(attempt *RequestUsageAttempt, publish func()) {
	if publish == nil {
		return
	}
	if o == nil {
		publish()
		return
	}
	o.mu.Lock()
	if o.state != requestUsageOutcomeOpen && o.state != requestUsageOutcomeStreamAccepted {
		o.mu.Unlock()
		return
	}
	if !o.matchesAttemptLocked(attempt) {
		o.mu.Unlock()
		return
	}
	o.localFailure = false
	o.finishLocked(requestUsageOutcomeSucceeded, publish)
}

// FinalizeFailure publishes the selected attempt failure when routing has
// exhausted all candidates and request rounds. A missing asynchronous report
// is eligible to arrive later without blocking the caller.
func (o *RequestUsageOutcome) FinalizeFailure() {
	o.FinalizeExecutionFailure(nil)
}

func executionCanceled(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// FinalizeExecutionFailure pins cancellation to the active stream even when
// its reporter has not yet run and no transport mark was made.
func (o *RequestUsageOutcome) FinalizeExecutionFailure(err error) {
	if o == nil {
		return
	}
	canceled := executionCanceled(err)
	o.mu.Lock()
	if o.state != requestUsageOutcomeOpen {
		o.mu.Unlock()
		return
	}
	// Keep both candidates until routing has finished. In particular, a
	// locally failed stream may still be accepted before its first read.
	current := o.streamAttempt
	o.selected = canceled && current != nil
	missing := current != o.pending.attempt || o.pending.publish == nil
	if missing && (o.selected || current.dispatched()) {
		o.pending = requestUsagePublication{attempt: current}
		o.localFailure = false
	} else if !canceled && (o.localFailure || missing) &&
		(o.upstream.attempt != nil || o.upstream.publish != nil) {
		o.pending = o.upstream
		o.localFailure = false
	}
	o.upstream = requestUsagePublication{}
	if o.pending.attempt != nil {
		o.streamAttempt = o.pending.attempt
	}
	if o.pending.publish == nil && o.streamAttempt != nil {
		o.state = requestUsageOutcomeAwaitingFailure
		o.mu.Unlock()
		return
	}
	o.finishLocked(requestUsageOutcomeFailed, o.pending.publish)
}

// FinalizeSuccess discards failures from internal attempts when another
// provider or credential ultimately succeeds.
func (o *RequestUsageOutcome) FinalizeSuccess() {
	if o == nil {
		return
	}
	o.mu.Lock()
	if o.state == requestUsageOutcomeOpen {
		o.state = requestUsageOutcomeSucceeded
		o.streamAttempt = nil
		o.pending = requestUsagePublication{}
		o.upstream = requestUsagePublication{}
	}
	o.mu.Unlock()
}

// AcceptStream marks a returned stream as the final selected attempt. Any
// later consume, settle, download, or downstream cancellation failure is no
// longer eligible for credential fallback.
func (o *RequestUsageOutcome) AcceptStream() {
	o.AcceptStreamAttempt(nil)
}

// AcceptStreamAttempt marks one returned stream as final. If that same stream
// already failed asynchronously before ExecuteStream returned, its frozen
// failure is published instead of being mistaken for a superseded attempt.
func (o *RequestUsageOutcome) AcceptStreamAttempt(attempt *RequestUsageAttempt) {
	if o == nil {
		return
	}
	o.mu.Lock()
	if o.state != requestUsageOutcomeOpen {
		o.mu.Unlock()
		return
	}
	o.streamAttempt = attempt
	o.selected = true
	if attempt != nil && o.pending.attempt == attempt && o.pending.publish != nil {
		o.finishLocked(requestUsageOutcomeFailed, o.pending.publish)
		return
	}
	o.state = requestUsageOutcomeStreamAccepted
	o.pending = requestUsagePublication{}
	o.upstream = requestUsagePublication{}
	o.localFailure = false
	o.mu.Unlock()
}

func (s *AuthRequestSlot) current() AuthRequestReservation {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	reservation := s.reservation
	s.mu.RUnlock()
	return reservation
}

// Commit keeps the reserved capacity until its original request window ends.
func (s *AuthRequestSlot) Commit() bool {
	return s.commitSnapshot().commit(true)
}

// CommitAtSelection preserves legacy capacity accounting before preparation.
// Only a later transport mark or explicit executor Commit proves dispatch.
func (s *AuthRequestSlot) CommitAtSelection() bool {
	return s.commitSnapshot().commit(false)
}

type authRequestCommit struct {
	reservation AuthRequestReservation
	attempt     *executionAttempt
	metrics     *RequestExecutionMetrics
}

// commitSnapshot pins one reservation so late transport callbacks cannot
// consume the next credential's slot after a retry rebinds AuthRequestSlot.
func (s *AuthRequestSlot) commitSnapshot() authRequestCommit {
	if s == nil {
		return authRequestCommit{}
	}
	s.mu.RLock()
	snapshot := authRequestCommit{s.reservation, s.attempt, s.metrics}
	s.mu.RUnlock()
	return snapshot
}

func (s authRequestCommit) commit(dispatched bool) bool {
	if s.reservation == nil {
		return false
	}
	committed := s.reservation.Commit()
	if committed && s.metrics != nil {
		s.metrics.upstreamCommitted.Add(1)
	}
	if committed || s.reservation.Committed() {
		s.attempt.markUpstreamCommitted(s.reservation.Consumed(), dispatched)
	}
	return committed
}

// Release returns capacity only when the attached reservation is still pending.
func (s *AuthRequestSlot) Release() bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	reservation := s.reservation
	metrics := s.metrics
	s.mu.RUnlock()
	return settleReleasedReservation(reservation, metrics)
}

// Bound reports whether selection attached a reservation to this slot.
func (s *AuthRequestSlot) Bound() bool {
	return s.current() != nil
}

// Reserved reports whether the attached reservation still awaits settlement.
func (s *AuthRequestSlot) Reserved() bool {
	reservation := s.current()
	return reservation != nil && reservation.Reserved()
}

// Committed reports whether an upstream request consumed the attached slot.
func (s *AuthRequestSlot) Committed() bool {
	reservation := s.current()
	return reservation != nil && reservation.Committed()
}

// Consumed reports whether the attached policy reserves real capacity.
func (s *AuthRequestSlot) Consumed() bool {
	reservation := s.current()
	return reservation != nil && reservation.Consumed()
}

// Request encapsulates the translated payload that will be sent to a provider executor.
type Request struct {
	// Model is the upstream model identifier after translation.
	Model string
	// Payload is the provider specific JSON payload.
	Payload []byte
	// Format represents the provider payload schema.
	Format sdktranslator.Format
	// Metadata carries optional provider specific execution hints.
	Metadata map[string]any
}

// Options controls execution behavior for both streaming and non-streaming calls.
type Options struct {
	ResponseGuard *ResponseGuardAttempt
	// Stream toggles streaming mode.
	Stream bool
	// Alt carries optional alternate format hint (e.g. SSE JSON key).
	Alt string
	// Headers are forwarded to the provider request builder.
	Headers http.Header
	// Query contains optional query string parameters.
	Query url.Values
	// OriginalRequest preserves the inbound request bytes prior to translation.
	OriginalRequest []byte
	// SourceFormat identifies the inbound schema.
	SourceFormat sdktranslator.Format
	// ResponseFormat identifies the downstream response schema. Empty preserves
	// the historical behavior of using SourceFormat.
	ResponseFormat sdktranslator.Format
	// Metadata carries extra execution hints shared across selection and executors.
	Metadata map[string]any
	// AuthRequestSlot carries the attempt-local per-auth request-limit reservation.
	AuthRequestSlot *AuthRequestSlot
	// ExecutionDiagnostics records selection, commit, and safe failure metadata.
	ExecutionDiagnostics *RequestExecutionDiagnostics
	// UsageOutcome coordinates primary usage publication across internal retries.
	UsageOutcome *RequestUsageOutcome
	// ExecutionMetrics records process-local preflight and commit counters.
	ExecutionMetrics *RequestExecutionMetrics
}

// ResponseFormatOrSource returns the explicit downstream format when present.
func ResponseFormatOrSource(opts Options) sdktranslator.Format {
	if opts.ResponseFormat != "" {
		return opts.ResponseFormat
	}
	return opts.SourceFormat
}

// Response wraps either a full provider response or metadata for streaming flows.
type Response struct {
	// StatusCode preserves native HTTP endpoint status. Zero keeps the caller's default.
	StatusCode int
	// Payload is the provider response in the executor format.
	Payload []byte
	// Metadata exposes optional structured data for translators.
	Metadata map[string]any
	// Headers carries upstream HTTP response headers for passthrough to clients.
	Headers http.Header
}

// StreamChunk represents a single streaming payload unit emitted by provider executors.
type StreamChunk struct {
	// Payload is the raw provider chunk payload.
	Payload []byte
	// Err reports any terminal error encountered while producing chunks.
	Err error
}

// StreamResult wraps the streaming response, providing both the chunk channel
// and the upstream HTTP response headers captured before streaming begins.
type StreamResult struct {
	// Headers carries upstream HTTP response headers from the initial connection.
	Headers http.Header
	// Chunks is the channel of streaming payload units.
	Chunks <-chan StreamChunk
}

// StatusError represents an error that carries an HTTP-like status code.
// Provider executors should implement this when possible to enable
// better auth state updates on failures (e.g., 401/402/429).
type StatusError interface {
	error
	StatusCode() int
}

// FinishReservation captures one attempt's concurrency lease, not a later retry.
func (s *AuthRequestSlot) FinishReservation() func() {
	if s == nil {
		return func() {}
	}
	s.mu.RLock()
	reservation, metrics := s.reservation, s.metrics
	s.mu.RUnlock()
	return func() {
		if reservation == nil {
			return
		}
		settleReleasedReservation(reservation, metrics)
		if finished, ok := reservation.(interface{ Finish() }); ok {
			finished.Finish()
		}
	}
}

// TransferReservation hands a selected lease to the accepted stream owner.
func (s *AuthRequestSlot) TransferReservation() func() {
	r := s.current()
	if transfer, ok := r.(interface{ Transfer() }); ok {
		transfer.Transfer()
	}
	return s.FinishReservation()
}
func (s *AuthRequestSlot) AbandonReservation() {
	r := s.current()
	if owned, ok := r.(interface{ CanAbandon() bool }); ok && !owned.CanAbandon() {
		return
	}
	s.FinishReservation()()
}
