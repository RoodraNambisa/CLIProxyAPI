package management

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func (h *Handler) completeCodexRecovery(ctx context.Context, state string, target *codexRecoveryTarget, token *codex.CodexTokenStorage) {
	previous, installed, failure := h.saveCodexRecovery(ctx, state, target, token)
	result := codexRecoveryResult{failure: failure}
	defer func() { oauthSessions.publishCodexRecovery(state, result) }()
	if failure != nil {
		return
	}
	result.saved = true
	result.verification = "not_requested"
	if target.verify {
		// OAuth's acquisition timeout must not become an inference timeout.
		h.mu.Lock()
		service := h.cleanupCtx
		h.mu.Unlock()
		result.verification = "unavailable"
		if installed.Disabled || installed.Status == coreauth.StatusDisabled {
			result.verification = "disabled"
		} else if service != nil {
			status := installed.CodexLifecycleAt(time.Now())
			oauthSessions.publishCodexRecovery(state, codexRecoveryResult{
				saved: true, adopted: status.Adopted, stage: status.RecoveryStage,
				renewal: status.RenewalState, verification: "verifying",
			})
			select {
			case <-service.Done():
			case <-previous.RuntimeInstanceCleanupDone():
				if h.coreAuthRuntimeManager() == target.manager && service.Err() == nil {
					result.verification = verifyRecoveredCodex(service, target.manager, installed, target.model)
				}
			}
		}
	}
	// Preparation may install new runtime metadata. Require the same instance
	// and grant, even if verification was explicitly requested and failed.
	current, ok := target.manager.GetByID(installed.ID)
	if !ok || h.coreAuthRuntimeManager() != target.manager || !sameRecoveredCodexGrant(installed, current) {
		result.failure = &codexRecoveryFailure{http.StatusConflict, "credential_not_adopted", "The saved credential is no longer loaded. Reload the credential list.", false}
		return
	}
	status := current.CodexLifecycleAt(time.Now())
	result.adopted, result.inferenceVerified, result.renewalVerified = status.Adopted, status.InferenceVerified, status.RenewalVerified
	result.renewalVerifiedAt = status.RenewalVerifiedAt
	result.stage, result.renewal = status.RecoveryStage, status.RenewalState
}

func sameRecoveredCodexGrant(expected, current *coreauth.Auth) bool {
	return current != nil && expected.ID == current.ID && expected.RuntimeInstanceID() == current.RuntimeInstanceID() &&
		!current.RuntimeInstanceRetired() && codexAccessTokenFromMetadata(current.Metadata) == codexAccessTokenFromMetadata(expected.Metadata) &&
		codexRefreshTokenFromMetadata(current.Metadata) == codexRefreshTokenFromMetadata(expected.Metadata)
}

func codexTextModel(model string) bool {
	name := strings.ToLower(strings.TrimSpace(model))
	return name != "" && len(name) <= 256 && !strings.ContainsAny(name, "\r\n\x00") &&
		!strings.Contains(name, "image") && !strings.Contains(name, "video") && !strings.Contains(name, "audio")
}

func codexRecoveryModel(manager *coreauth.Manager, auth *coreauth.Auth, requested string) string {
	if requested != "" {
		if codexTextModel(requested) && manager.AuthSupportsRouteModel(auth, requested) {
			return requested
		}
		return ""
	}
	fallback := ""
	for _, model := range registry.GetGlobalRegistry().GetModelsForClient(auth.ID) {
		if model == nil || !codexTextModel(model.ID) || !manager.AuthSupportsRouteModel(auth, model.ID) {
			continue
		}
		if strings.Contains(strings.ToLower(model.ID), "mini") {
			return model.ID
		}
		if fallback == "" {
			fallback = model.ID
		}
	}
	return fallback
}

// Use the operator probe's payload, single-attempt preparation, admission and
// guarded completion. No client-supplied request body or alternate route.
func verifyRecoveredCodex(ctx context.Context, manager *coreauth.Manager, auth *coreauth.Auth, requested string) string {
	model := codexRecoveryModel(manager, auth, requested)
	executor, ok := manager.Executor("codex")
	if !ok || executor == nil || model == "" || auth.Disabled || !auth.LifecycleSelectable() {
		return "unavailable"
	}
	format := sdktranslator.FormatOpenAIResponse
	payload, err := buildModelProbePayload(modelProbeRequest{Model: model, MaxOutputTokens: 64}, format)
	if err != nil {
		return "unavailable"
	}
	id := uuid.NewString()
	opts := core.Options{SourceFormat: format, OriginalRequest: payload, Headers: http.Header{"X-Session-Id": {id}},
		Metadata: map[string]any{core.RequestPathMetadataKey: "/v1/responses", core.ExecutionSessionMetadataKey: id}}
	var pinned *coreauth.Auth
	var upstream string
	err = manager.ProbeCredential(ctx, auth, executor, core.Request{Model: model, Payload: payload}, opts,
		func(execCtx context.Context, selected *coreauth.Auth, req core.Request, options core.Options) error {
			upstream = thinking.ParseSuffix(req.Model).ModelName
			if !codexTextModel(upstream) || !sameRecoveredCodexGrant(auth, selected) {
				return coreauth.ErrVerificationConflict
			}
			pinned = selected.Clone()
			slot, errSlot := manager.ReserveVerificationAttempt(execCtx, pinned, executor)
			if errSlot != nil {
				return errSlot
			}
			defer slot.AbandonReservation()
			options.AuthRequestSlot = slot
			response, errExecute := executor.Execute(core.WithUpstreamAttemptSlot(execCtx, slot), selected, req, options)
			if errExecute != nil {
				return errExecute
			}
			var observer modelProbeObserver
			if response.StatusCode != 0 && (response.StatusCode < 200 || response.StatusCode >= 300) ||
				observer.observe(response.Payload, false) != nil || !observer.finished || !observer.hasOutput ||
				strings.TrimSpace(observer.text) == "" || observer.reason != "" && observer.reason != "completed" {
				return coreauth.ErrVerificationConflict
			}
			return nil
		})
	if err != nil || pinned == nil || ctx.Err() != nil {
		return "failed"
	}
	if _, errApply := manager.CompleteInferenceVerification(ctx, pinned, model, upstream); errApply != nil {
		return "failed"
	}
	return "verified"
}
