package executor

import (
	"errors"
	"strings"
	"sync/atomic"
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
