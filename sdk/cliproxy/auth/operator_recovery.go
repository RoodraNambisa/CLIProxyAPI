package auth

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

var (
	ErrOAuthRefreshUnsupported    = errors.New("credential does not support OAuth token refresh")
	ErrOperatorCredentialDisabled = errors.New("credential is disabled or requires sign-in")
	ErrVerificationConflict       = errors.New("credential changed or recovery is restricted")
)

type operatorRefreshTimeKey struct{}

func checkOperatorCredential(a *Auth) error {
	if a == nil || a.Disabled || a.Status == StatusDisabled || !a.LifecycleSelectable() || a.RuntimeInstanceRetired() {
		return ErrOperatorCredentialDisabled
	}
	return nil
}

// ForceRefreshOAuth uses the same refresh locks, proxy selection, source hash
// checks and executor lifetime as regular traffic. Token renewal alone does
// not prove that inference is available.
func (m *Manager) ForceRefreshOAuth(ctx context.Context, expected *Auth) error {
	if err := checkOperatorCredential(expected); err != nil {
		return err
	}
	if !authHasRefreshCredential(expected) || isAPIKeyAuth(expected) || authIsRuntimeOnly(expected) || !expected.LifecycleRefreshable() || strings.EqualFold(expected.Provider, "chatgpt-web") || IsRetiredGeminiCLIAuth(expected) {
		return ErrOAuthRefreshUnsupported
	}
	ctx, unlock, err := m.lockCredentialRefreshesContext(ctx, authRequestRefreshLockIDs(expected, expected.ID))
	if err != nil {
		return err
	}
	defer unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	m.mu.Lock()
	current := m.auths[expected.ID]
	if !runtimeMetadataMutationMatchesCurrent(current, expected) || m.authExecutionBlockedLocked(ctx, current) {
		m.mu.Unlock()
		return ErrVerificationConflict
	}
	if err := checkOperatorCredential(current); err != nil {
		m.mu.Unlock()
		return err
	}
	executor := m.executors[executorKeyFromAuth(current)]
	if executor == nil {
		m.mu.Unlock()
		return ErrOAuthRefreshUnsupported
	}
	current.bindExecutorOwner(executor)
	baseline := current.Clone()
	refreshCtx, release, active := m.beginRefreshExecutionLocked(ctx, current)
	m.mu.Unlock()
	if !active {
		return ErrVerificationConflict
	}
	defer release()
	input, err := m.ResolveProxyAuth(refreshCtx, baseline.Clone())
	if err != nil {
		return err
	}
	updated, err := refreshExecutorCredential(refreshCtx, executor, input)
	if err != nil {
		return m.reportProxyFailure(refreshCtx, input, err)
	}
	if release() || updated == nil || authAccessToken(updated) == "" || updated.Provider != baseline.Provider || updated.ID != baseline.ID {
		return ErrVerificationConflict
	}
	if authAccessToken(updated) == authAccessToken(baseline) && reflect.DeepEqual(updated.Metadata, baseline.Metadata) {
		return ErrOAuthRefreshUnsupported
	}
	// Finish persisting rotated refresh tokens even if the HTTP caller disconnects.
	commitCtx := context.WithValue(context.WithoutCancel(ctx), operatorRefreshTimeKey{}, time.Now())
	updated.ProxyURL = baseline.ProxyURL
	_, applied, err := m.UpdateRefreshedIfCurrent(commitCtx, baseline, updated)
	if err != nil {
		return err
	}
	if !applied {
		return ErrVerificationConflict
	}
	return nil
}

// ReserveVerificationAttempt applies the live credential window and concurrency
// limits without routing a verification to another credential.
func (m *Manager) ReserveVerificationAttempt(ctx context.Context, a *Auth, executor ProviderExecutor) (*core.AuthRequestSlot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := checkOperatorCredential(a); err != nil {
		return nil, err
	}
	if !m.authInstallationCurrent(a) {
		return nil, ErrVerificationConflict
	}
	slot := newAuthRequestSlot(nil, m.executionMetrics)
	if err := m.acquireAdditionalAuthRequest(a, executor, slot); err != nil {
		return nil, err
	}
	return slot, nil
}

// CompleteInferenceVerification is called only after a pinned probe has produced
// a successful terminal response with output. Never clear a concurrent strike.
func (m *Manager) CompleteInferenceVerification(ctx context.Context, expected *Auth, route, upstream string) (bool, error) {
	if err := checkOperatorCredential(expected); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	key := m.selectionModelKeyForAuth(expected, route)
	if key == "" || upstream == "" || !m.AuthSupportsRouteModel(expected, route) {
		return false, ErrVerificationConflict
	}
	unlock, err := m.lockAuthIDMutationContext(ctx, expected.ID)
	if err != nil {
		return false, err
	}
	defer unlock()
	release := m.lockResultMutation(expected.ID)
	defer release()
	now := time.Now()
	m.mu.Lock()
	a := m.auths[expected.ID]
	if ctx.Err() != nil || !runtimeMetadataMutationMatchesCurrent(a, expected) || checkOperatorCredential(a) != nil || m.authSelectionBlockedLocked(expected.ID) ||
		!a.NextRetryAfter.Equal(expected.NextRetryAfter) || a.CooldownScope != expected.CooldownScope || a.Quota != expected.Quota || !reflect.DeepEqual(a.ModelStates[key], expected.ModelStates[key]) {
		m.mu.Unlock()
		return false, ErrVerificationConflict
	}
	state := a.ModelStates[key]
	wide := hasActiveAuthWideCooldown(a, now)
	if state != nil && (state.Status == StatusDisabled || state.Quota.Reason == "chatgpt_web_image_quota") || wide && !a.Quota.Exceeded && statusCodeFromResult(a.LastError) != 401 {
		m.mu.Unlock()
		return false, ErrVerificationConflict
	}
	// A later model failure can replace LastError. Preserve the rule that set the
	// deadline, and still recognize older records without the fixed marker.
	if wide {
		if rule, fixed := m.fixedErrorCooldownForResult(a.LastError, ctx); a.fixedCooldown || fixed && rule.scope == cooldownScopeAuth {
			m.mu.Unlock()
			return false, ErrVerificationConflict
		}
	}
	if state != nil && state.NextRetryAfter.After(now) {
		if _, fixed := m.fixedErrorCooldownForResult(state.LastError, ctx); state.fixedCooldown || fixed {
			m.mu.Unlock()
			return false, ErrVerificationConflict
		}
	}
	changed := wide || state != nil && (state.Unavailable || state.Quota.Exceeded || state.Status == StatusError)
	if wide {
		clearAggregatedAvailability(a)
	}
	if state != nil {
		resetModelState(state, now)
	}
	updateAggregatedAvailability(a, now)
	if !hasModelError(a, now) && !hasActiveAuthWideCooldown(a, now) {
		a.Status = StatusActive
		a.StatusMessage = ""
		a.LastError = nil
	}
	a.UpdatedAt = now
	a.InferenceVerifiedAt = now
	m.updateManagementAuthCatalogLocked(a)
	snapshot := a.Clone()
	m.mu.Unlock()
	m.syncCooldownStatus(snapshot.ID)
	reg := registry.GetGlobalRegistry()
	for _, model := range []string{key, canonicalModelKey(route)} {
		reg.ClearModelQuotaExceeded(snapshot.ID, model)
		reg.ResumeClientModel(snapshot.ID, model)
	}
	if m.scheduler != nil {
		m.scheduler.upsertAuth(snapshot)
	}
	return changed, nil
}
