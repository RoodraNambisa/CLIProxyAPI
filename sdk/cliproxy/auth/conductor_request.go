package auth

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func ensureRequestedModelMetadata(opts cliproxyexecutor.Options, requestedModel string) cliproxyexecutor.Options {
	opts = ensureClientResponseModelMetadata(opts, requestedModel)
	requestedModel = strings.TrimSpace(requestedModel)
	if requestedModel == "" {
		return opts
	}
	if hasRequestedModelMetadata(opts.Metadata) {
		return opts
	}
	if len(opts.Metadata) == 0 {
		opts.Metadata = map[string]any{cliproxyexecutor.RequestedModelMetadataKey: requestedModel}
		return opts
	}
	meta := make(map[string]any, len(opts.Metadata)+1)
	for k, v := range opts.Metadata {
		meta[k] = v
	}
	meta[cliproxyexecutor.RequestedModelMetadataKey] = requestedModel
	opts.Metadata = meta
	return opts
}

func withImageGenerationResultState(req cliproxyexecutor.Request, opts cliproxyexecutor.Options) cliproxyexecutor.Options {
	maxResults, compatibilityImageRequest := opts.Metadata[cliproxyexecutor.ImageGenerationMaxResultsMetadataKey].(int)
	if (!compatibilityImageRequest || maxResults <= 0) && !requestHasImageGenerationToolForFallback(req, opts) {
		return opts
	}
	meta := make(map[string]any, len(opts.Metadata)+1)
	for key, value := range opts.Metadata {
		meta[key] = value
	}
	meta[cliproxyexecutor.ImageGenerationResultStateMetadataKey] = &cliproxyexecutor.ImageGenerationResultState{}
	opts.Metadata = meta
	return opts
}

func withSelectedAuthInstanceMetadata(opts cliproxyexecutor.Options, auth *Auth) cliproxyexecutor.Options {
	if auth == nil || strings.TrimSpace(auth.instanceID) == "" {
		return opts
	}
	meta := make(map[string]any, len(opts.Metadata)+1)
	for key, value := range opts.Metadata {
		meta[key] = value
	}
	meta[cliproxyexecutor.SelectedAuthInstanceMetadataKey] = auth.instanceID
	meta[cliproxyexecutor.StreamTerminalMarkerMetadataKey] = true
	if auth.instanceState != nil {
		meta[cliproxyexecutor.SelectedAuthInstanceRetirementMetadataKey] = auth.instanceState
	}
	opts.Metadata = meta
	return opts
}

func hasRequestedModelMetadata(meta map[string]any) bool {
	if len(meta) == 0 {
		return false
	}
	raw, ok := meta[cliproxyexecutor.RequestedModelMetadataKey]
	if !ok || raw == nil {
		return false
	}
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v) != ""
	case []byte:
		return strings.TrimSpace(string(v)) != ""
	default:
		return false
	}
}

func executionModelOverrideFromMetadata(meta map[string]any) string {
	if len(meta) == 0 {
		return ""
	}
	raw, ok := meta[cliproxyexecutor.ExecutionModelOverrideMetadataKey]
	if !ok || raw == nil {
		return ""
	}
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v)
	case []byte:
		return strings.TrimSpace(string(v))
	default:
		return ""
	}
}

func effectiveExecutionRouteModel(routeModel string, opts cliproxyexecutor.Options) string {
	if override := executionModelOverrideFromMetadata(opts.Metadata); override != "" {
		return override
	}
	return routeModel
}

func pinnedAuthIDFromMetadata(meta map[string]any) string {
	if len(meta) == 0 {
		return ""
	}
	raw, ok := meta[cliproxyexecutor.PinnedAuthMetadataKey]
	if !ok || raw == nil {
		return ""
	}
	switch val := raw.(type) {
	case string:
		return strings.TrimSpace(val)
	case []byte:
		return strings.TrimSpace(string(val))
	default:
		return ""
	}
}

func publishSelectedAuthMetadata(ctx context.Context, meta map[string]any, auth *Auth, fallbackProvider string) {
	if auth != nil {
		identity := auth.LogIdentity()
		if identity.Provider == "" {
			identity.Provider = fallbackProvider
		}
		logging.SetRequestCredential(ctx, identity)
	}
	if len(meta) == 0 {
		return
	}
	if auth == nil {
		return
	}
	authID := strings.TrimSpace(auth.ID)
	if authID == "" {
		return
	}
	meta[cliproxyexecutor.SelectedAuthMetadataKey] = authID
	if budget, ok := meta[cliproxyexecutor.ImageRequestBudgetMetadataKey].(*cliproxyexecutor.ImageRequestBudget); ok {
		provider := auth.Provider
		if provider == "" {
			provider = fallbackProvider
		}
		_ = budget.Select(provider)
	}
	if callback, ok := meta[cliproxyexecutor.SelectedAuthCallbackMetadataKey].(func(string)); ok && callback != nil {
		callback(authID)
	}
	publishErrorResponseSourceMetadata(meta, errorResponseSourceForAuth(auth, fallbackProvider))
}

func (m *Manager) normalizeProviders(providers []string) []string {
	if len(providers) == 0 {
		return nil
	}
	result := make([]string, 0, len(providers))
	seen := make(map[string]struct{}, len(providers))
	for _, provider := range providers {
		p := strings.TrimSpace(strings.ToLower(provider))
		if p == "" {
			continue
		}
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		result = append(result, p)
	}
	return result
}

func (m *Manager) prepareProviderRequests(
	ctx context.Context,
	providers []string,
	req cliproxyexecutor.Request,
	opts cliproxyexecutor.Options,
	operation cliproxyexecutor.RequestOperation,
) ([]string, cliproxyexecutor.Options, error) {
	video, errVideo := prepareVideoRoute(ctx, req, opts, operation)
	if errVideo != nil {
		return nil, opts, errVideo
	}
	budget := cliproxyexecutor.ImageRequestBudgetFromOptions(opts)
	if err := budget.Candidates(providers); err != nil {
		return nil, opts, err
	}
	if selector, ok := m.selectorForContext(ctx).(*SessionAffinitySelector); ok && selector != nil {
		if len(providers) == 1 && providers[0] == "xai" {
			metadata := make(map[string]any, len(opts.Metadata)+1)
			for key, value := range opts.Metadata {
				metadata[key] = value
			}
			metadata[grokSessionIdentityMetadataKey] = true
			opts.Metadata = metadata
		}
		if selector.subagents || selector.lcp {
			captured := captureAffinityIdentityWithHistoryPolicy(ctx, req, opts, selector.lcp, !selector.disableHistory)
			if captured.history != nil {
				selector.manualMu.RLock()
				captured.manualHistoryVersion = selector.manualHistoryVersion
				selector.manualMu.RUnlock()
			}
			opts = withCapturedAffinityIdentity(opts, captured)
		} else {
			opts = selector.withBasicAffinityIdentity(ctx, req, opts)
		}
	}
	preparedProviders := make([]string, 0, len(providers))
	preparedOpts := opts
	var firstErr error
	for _, provider := range providers {
		exec := m.executors.lookup(provider)
		preparer, ok := exec.(ProviderRequestPreparer)
		// Preserve the provider set used for session keys, but never give an
		// incompatible preparer access to a video request.
		if (video != nil && !video.prepareProvider(provider, exec, opts.SourceFormat)) || !ok {
			preparedProviders = append(preparedProviders, provider)
			continue
		}
		providerReq, providerOpts := cliproxyexecutor.PrepareImageRequestForProvider(provider, req, opts)
		prepareCtx, cancelPrepare := budget.PreflightContext(ctx, provider)
		prepared, errPrepare := preparer.PrepareProviderRequest(prepareCtx, providerReq, providerOpts, operation)
		errPrepare = cliproxyexecutor.ImageRequestContextError(prepareCtx, errPrepare)
		cancelPrepare()
		if errPrepare != nil {
			if cliproxyexecutor.IsImageRequestTimeout(errPrepare) {
				firstErr = errPrepare
				continue
			}
			if cliproxyexecutor.ProviderRequestPreparationScopeOf(errPrepare) != cliproxyexecutor.ProviderRequestPreparationProviderIncompatible {
				preparedOpts.ExecutionMetrics.RecordPreflightRejected()
				if preparedOpts.ExecutionDiagnostics != nil {
					preparedOpts.ExecutionDiagnostics.SetFailure("preflight", requestErrorCode(errPrepare))
				}
				return nil, opts, errPrepare
			}
			if firstErr == nil {
				firstErr = errPrepare
			}
			continue
		}
		preparedOpts = cliproxyexecutor.WithProviderPreparedRequest(preparedOpts, provider, prepared)
		if provider == "chatgpt-web" {
			if prepared == nil {
				metadata := make(map[string]any, len(preparedOpts.Metadata)+1)
				for key, value := range preparedOpts.Metadata {
					metadata[key] = value
				}
				preparedOpts.Metadata = metadata
			}
			upload, ok := prepared.(interface{ RequiresUpload() bool })
			preparedOpts.Metadata[cliproxyexecutor.ChatGPTWebUploadRequiredMetadataKey] = ok && operation != cliproxyexecutor.RequestOperationCount && upload.RequiresUpload()
		}
		preparedProviders = append(preparedProviders, provider)
	}
	if len(preparedProviders) == 0 && firstErr != nil {
		preparedOpts.ExecutionMetrics.RecordPreflightRejected()
		if preparedOpts.ExecutionDiagnostics != nil {
			preparedOpts.ExecutionDiagnostics.SetFailure("preflight", requestErrorCode(firstErr))
		}
		return nil, opts, firstErr
	}
	if err := budget.Candidates(preparedProviders); err != nil {
		return nil, opts, err
	}
	return preparedProviders, m.withRebindPolicy(ctx, preparedProviders, req.Model, video.bind(preparedOpts)), nil
}

func (m *Manager) ensureExecutionDiagnostics(opts cliproxyexecutor.Options) cliproxyexecutor.Options {
	if opts.ExecutionDiagnostics == nil {
		opts.ExecutionDiagnostics = &cliproxyexecutor.RequestExecutionDiagnostics{}
	}
	if opts.UsageOutcome == nil {
		opts.UsageOutcome = &cliproxyexecutor.RequestUsageOutcome{}
	}
	if opts.ExecutionMetrics == nil && m != nil {
		opts.ExecutionMetrics = m.executionMetrics
	}
	return opts
}

func newAuthRequestSlot(diagnostics *cliproxyexecutor.RequestExecutionDiagnostics, metrics *cliproxyexecutor.RequestExecutionMetrics) *cliproxyexecutor.AuthRequestSlot {
	slot := &cliproxyexecutor.AuthRequestSlot{}
	slot.SetDiagnostics(diagnostics)
	slot.SetMetrics(metrics)
	return slot
}

func observeImageRequestSelectionPhases(metadata map[string]any, slot *cliproxyexecutor.AuthRequestSlot, started time.Time, reservationBefore uint64) {
	elapsed := time.Since(started)
	reservationDuration := time.Duration(0)
	if slot != nil {
		reservationAfter := slot.ReservationDurationNanos()
		if reservationAfter > reservationBefore {
			reservationNanos := reservationAfter - reservationBefore
			if elapsedNanos := uint64(max(elapsed.Nanoseconds(), int64(0))); reservationNanos > elapsedNanos {
				reservationNanos = elapsedNanos
			}
			reservationDuration = time.Duration(reservationNanos)
		}
	}
	cliproxyexecutor.ObserveRequestPhaseDuration(metadata, cliproxyexecutor.ImagePhaseRequestSlot, reservationDuration)
	cliproxyexecutor.ObserveRequestPhaseDuration(metadata, cliproxyexecutor.ImagePhaseCredentialSelection, elapsed-reservationDuration)
}

func (m *Manager) recordExecutionResultMetrics(opts cliproxyexecutor.Options, err error) {
	if err == nil {
		return
	}
	var limited *authRequestLimitedError
	if errors.As(err, &limited) {
		if opts.ExecutionMetrics != nil {
			opts.ExecutionMetrics.RecordAuthRequestLimited()
		}
		if opts.ExecutionDiagnostics != nil {
			opts.ExecutionDiagnostics.SetFailure("selection", "auth_request_limited")
		}
	}
}

func requestErrorCode(err error) string {
	if err == nil {
		return ""
	}
	var authErr *Error
	if errors.As(err, &authErr) && authErr != nil && strings.TrimSpace(authErr.Code) != "" {
		return strings.TrimSpace(authErr.Code)
	}
	var status interface{ StatusCode() int }
	if errors.As(err, &status) {
		return fmt.Sprintf("http_%d", status.StatusCode())
	}
	return "invalid_request"
}
