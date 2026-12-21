package auth

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"time"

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
	_, err := m.RefreshOAuthIfCurrent(ctx, expected)
	return err
}

// RefreshOAuthIfCurrent returns the installed result of one synchronized
// refresh. Follow-up work must not resolve a replacement by ID alone.
func (m *Manager) RefreshOAuthIfCurrent(ctx context.Context, expected *Auth) (*Auth, error) {
	return m.refreshOAuthIfCurrent(ctx, expected, false)
}

// RefreshCodexConversionSource is restricted to explicitly selected,
// generation-bound Codex files, including retained OAuth material during
// conversion back from Agent Identity. It does not enable the credential.
func (m *Manager) RefreshCodexConversionSource(ctx context.Context, expected *Auth) (*Auth, error) {
	return m.refreshOAuthIfCurrent(ctx, expected, true)
}

func checkRefreshSource(a *Auth, conversion bool) error {
	if conversion {
		if !isCodexRefreshSource(a) || authSourceHash(a) == "" || !a.LifecycleSelectable() || a.RuntimeInstanceRetired() {
			return ErrVerificationConflict
		}
	} else {
		if err := checkOperatorCredential(a); err != nil {
			return err
		}
		if strings.EqualFold(a.Provider, "codex") && !IsCodexOAuthCredential(a) ||
			!a.LifecycleRefreshable() && !a.codexReceiptPending() ||
			strings.EqualFold(a.Provider, "chatgpt-web") || IsRetiredGeminiCLIAuth(a) {
			return ErrOAuthRefreshUnsupported
		}
	}
	if !authHasRefreshCredential(a) || isAPIKeyAuth(a) || authIsRuntimeOnly(a) {
		return ErrOAuthRefreshUnsupported
	}
	return nil
}

func (m *Manager) refreshOAuthIfCurrent(ctx context.Context, expected *Auth, conversion bool) (*Auth, error) {
	if err := checkRefreshSource(expected, conversion); err != nil {
		return nil, err
	}
	ctx, unlock, err := m.refresh.keys.lock(ctx, authRequestRefreshLockIDs(expected, expected.ID))
	if err != nil {
		return nil, err
	}
	defer unlock()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	m.mu.Lock()
	current := m.credentials.get(expected.ID)
	if !runtimeMetadataMutationMatchesCurrent(current, expected) || m.authExecutionBlockedLocked(ctx, current) {
		m.mu.Unlock()
		return nil, ErrVerificationConflict
	}
	if err := checkRefreshSource(current, conversion); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	if isCodexRefreshSource(expected) && (!requestPreparationMatchesCurrent(current, expected) ||
		current.CodexRefreshGrant() != expected.CodexRefreshGrant() || authAccessToken(current) != authAccessToken(expected) ||
		!sameCodexIdentityFields(current, expected)) {
		m.mu.Unlock()
		return nil, ErrVerificationConflict
	}
	receiptOnly := current.codexReceiptPending()
	if current.codexRefreshBlocked() && !receiptOnly {
		m.mu.Unlock()
		return nil, ErrOperatorCredentialDisabled
	}
	executor := m.executors.lookup(executorKeyFromAuth(current))
	if executor == nil {
		m.mu.Unlock()
		return nil, ErrOAuthRefreshUnsupported
	}
	current.bindExecutorOwner(executor)
	baseline := current.Clone()
	ctx = m.codexRefreshContextLocked(ctx, current)
	refreshCtx, release, active := m.beginRefreshExecutionLocked(ctx, current)
	m.mu.Unlock()
	if !active {
		return nil, ErrVerificationConflict
	}
	defer release()
	var updated *Auth
	if receiptOnly {
		// Never delegate a blocked grant to an executor, even a custom one.
		updated, err = readPendingCodexRefresh(refreshCtx, baseline)
		if err != nil {
			m.recordCodexRefreshFailure(ctx, baseline, err)
			return nil, err
		}
	} else {
		input, errProxy := m.ResolveProxyAuth(refreshCtx, baseline.Clone())
		if errProxy != nil {
			return nil, errProxy
		}
		updated, err = refreshExecutorCredential(refreshCtx, executor, input, baseline)
		if err != nil {
			m.recordCodexRefreshFailure(ctx, baseline, err)
			return nil, m.reportProxyFailure(refreshCtx, input, err)
		}
	}
	if release() {
		return nil, ErrVerificationConflict
	}
	if errResult := m.checkCodexRefreshResult(ctx, baseline, updated); errResult != nil {
		return nil, errResult
	}
	if updated == nil || authAccessToken(updated) == "" || updated.Provider != baseline.Provider || updated.ID != baseline.ID {
		return nil, ErrVerificationConflict
	}
	if authAccessToken(updated) == authAccessToken(baseline) && reflect.DeepEqual(updated.Metadata, baseline.Metadata) {
		return nil, ErrOAuthRefreshUnsupported
	}
	// Finish persisting rotated refresh tokens even if the HTTP caller disconnects.
	commitCtx := context.WithValue(context.WithoutCancel(ctx), operatorRefreshTimeKey{}, time.Now())
	updated.ProxyURL = baseline.ProxyURL
	installed, applied, err := m.UpdateRefreshedIfCurrent(commitCtx, baseline, updated)
	if err != nil {
		if !receiptOnly {
			m.recordCodexRefreshFailure(ctx, baseline, errCodexRefreshPersistence)
		}
		return nil, err
	}
	if !applied {
		return nil, ErrVerificationConflict
	}
	return installed, nil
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
	if !m.readCredentials().authInstallationCurrent(a) {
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
	key := m.modelResolver().selectionModelKeyForAuth(expected, route)
	if key == "" || upstream == "" || !m.AuthSupportsRouteModel(expected, route) {
		return false, ErrVerificationConflict
	}
	unlock, err := m.lockAuthIDMutationContext(ctx, expected.ID)
	if err != nil {
		return false, err
	}
	defer unlock()
	release := m.outcomes.lockMutation(expected.ID)
	defer release()
	now := time.Now()
	m.mu.Lock()
	a := m.credentials.get(expected.ID)
	if ctx.Err() != nil || !runtimeMetadataMutationMatchesCurrent(a, expected) || checkOperatorCredential(a) != nil || m.credentials.selectionBlockedLocked(expected.ID) ||
		IsCodexOAuthCredential(expected) && !requestPreparationMatchesCurrent(a, expected) ||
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
	rules := m.requestCooldownRules(ctx)
	// A later model failure can replace LastError. Preserve the rule that set the
	// deadline, and still recognize older records without the fixed marker.
	if wide {
		if rule, fixed := rules.fixedErrorCooldownForResult(a.LastError); a.fixedCooldown || fixed && rule.scope == cooldownScopeAuth {
			m.mu.Unlock()
			return false, ErrVerificationConflict
		}
	}
	if state != nil && state.NextRetryAfter.After(now) {
		if _, fixed := rules.fixedErrorCooldownForResult(state.LastError); state.fixedCooldown || fixed {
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
	m.credentials.updateManagementAuthCatalogLocked(a)
	snapshot := a.Clone()
	m.mu.Unlock()
	m.syncCooldownStatus(snapshot.ID)
	reg := m.modelStatus
	for _, model := range []string{key, canonicalModelKey(route)} {
		reg.ClearModelQuotaExceeded(snapshot.ID, model)
		reg.ResumeClientModel(snapshot.ID, model)
	}
	if m.scheduler != nil {
		m.scheduler.upsertAuth(snapshot)
	}
	return changed, nil
}
