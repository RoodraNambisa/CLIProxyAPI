package auth

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
)

// A foreground edit, a controlled renewal, a Web re-login and a background
// refresh have different evidence for keeping the current installation.
// The plan borrows inputs only until publication. It has no manager or store.
type updateKind uint8

const (
	updatePrepared updateKind = iota
	updateRenewal
	updateRelogin
	updateBackground
)

type credentialUpdate struct {
	kind                          updateKind
	expected, baseline            *Auth
	output, candidate             *Auth
	refreshMetadata               map[string]any
	pendingUntil, stamp           time.Time
	unauthorized, differentSource bool
	skipRuntime, forceReplacement bool
	identityChanged               bool
}

func preparedUpdate(ctx context.Context, kind updateKind, expected, updated *Auth) credentialUpdate {
	u := credentialUpdate{
		kind: kind, expected: expected, baseline: expected, output: updated,
		skipRuntime: shouldSkipStateCarryForward(ctx), forceReplacement: shouldForceRuntimeReplacement(ctx),
	}
	if kind == updateRenewal {
		u.stamp, _ = ctx.Value(operatorRefreshTimeKey{}).(time.Time)
		// Operators supply an explicit timestamp. Other OAuth providers can
		// advance their own renewal time without issuing a Codex receipt or
		// changing the Web session clock.
		if u.stamp.IsZero() && !strings.EqualFold(expected.Provider, "codex") && !isNativeChatGPTWebCredentialAuth(expected) && updated.LastRefreshedAt.After(expected.LastRefreshedAt) {
			u.stamp = updated.LastRefreshedAt
		}
	} else if u.forceReplacement && IsCodexOAuthCredential(updated) && updated.CodexRefreshGrant() != "" && updated.CodexRefreshGrant() != expected.CodexRefreshGrant() {
		// A new login sets the refresh clock without attesting a renewal.
		u.stamp = updated.LastRefreshedAt
	}
	return u
}

func backgroundUpdate(ctx context.Context, expected, baseline, updated *Auth, pendingUntil time.Time) credentialUpdate {
	unauthorized, _ := ctx.Value(chatGPTWebUnauthorizedRefreshContextKey{}).(bool)
	unauthorized = unauthorized && baseline != nil && baseline.LastError != nil &&
		(baseline.LastError.StatusCode() == http.StatusUnauthorized || strings.EqualFold(baseline.LastError.Code, "unauthorized"))
	different := ChatGPTWebCredentialRefreshIdentityChanged(baseline, updated)
	var metadata map[string]any
	if baseline != nil && !different {
		metadata = cloneCredentialMetadata(updated.Metadata, false)
	}
	return credentialUpdate{
		kind: updateBackground, expected: expected, baseline: baseline, refreshMetadata: metadata, candidate: updated,
		pendingUntil: pendingUntil, unauthorized: unauthorized,
		differentSource: different,
	}
}

func (u *credentialUpdate) matches(current *Auth) bool {
	if u.kind == updateBackground {
		return runtimeMetadataMutationMatchesCurrent(current, u.expected)
	}
	return preparedRequestAuthMatchesCurrent(current, u.expected, u.kind == updateRelogin)
}

func (u *credentialUpdate) prepare(current *Auth) {
	if u.kind == updateBackground {
		if !u.candidate.indexAssigned && u.candidate.Index == "" {
			u.candidate.Index = current.Index
			u.candidate.indexAssigned = current.indexAssigned
		}
		u.candidate.EnsureIndex()
		return
	}
	a := u.output.Clone()
	if u.kind == updateRelogin || strings.EqualFold(strings.TrimSpace(current.Provider), "codex") {
		carryForwardConcurrentRefreshMetadata(u.expected, current, u.output, a)
	}
	u.candidate = a
	u.carrySettings(current)
	clearRuntimeProxy(a)
	a.requestRefreshFamilyID = current.requestRefreshFamilyID
	if a.requestRefreshFamilyID == "" {
		a.requestRefreshFamilyID = uuid.NewString()
	}
}

func (u *credentialUpdate) carrySettings(current *Auth) {
	renewal := u.kind == updateBackground || u.kind == updateRenewal
	a := u.candidate
	if renewal {
		carryForwardCodexAdminSettings(current, a)
	}
	if renewal || authWeightConfigurationChanged(u.expected, current) {
		carryForwardConfiguredAuthWeight(current, a)
	}
	if renewal || requestScopedErrorConfigurationChanged(u.expected, current) {
		carryForwardConfiguredRequestScopedErrors(current, a)
	}
	if renewal || u.expected.Attributes[credentialAliasesKey] != current.Attributes[credentialAliasesKey] {
		carryCredentialAliases(current, a)
	}
}

// Reconcile before the store write and again just before publication. A new
// identity observed in either phase cannot inherit the previous runtime state.
func (u *credentialUpdate) reconcile(current *Auth, now time.Time) []string {
	a := u.candidate
	if u.kind == updateBackground {
		if !u.differentSource {
			mergeConcurrentRefreshMetadata(u.baseline, current, u.refreshMetadata, a)
		}
		u.carrySettings(current)
	}
	if u.kind == updateBackground || u.kind == updateRenewal {
		u.identityChanged = prepareRefreshedChatGPTWebCredentialReplacement(current, a, now) || u.identityChanged
	} else {
		u.identityChanged = prepareChatGPTWebCredentialReplacement(current, a, now) || u.identityChanged
	}
	if u.kind == updateBackground {
		if !u.identityChanged {
			carryForwardConcurrentRefreshRuntimeState(u.baseline, current, a)
		}
		return clearUnauthorizedRefreshState(a, now, u.unauthorized)
	}
	if !u.identityChanged && !u.skipRuntime {
		carryForwardPreparedAuthRuntimeState(current, a)
		if !u.stamp.IsZero() {
			a.LastRefreshedAt = u.stamp
			a.NextRefreshAfter = time.Time{}
			a.UpdatedAt = u.stamp
		}
	}
	if u.kind == updateRelogin {
		a.LastError = cloneError(u.output.LastError)
	}
	normalizeChatGPTWebDependencyState(a)
	return nil
}

func (u *credentialUpdate) replaceRuntime() bool {
	if u.kind == updateBackground {
		return !isNativeChatGPTWebCredentialAuth(u.candidate) || u.identityChanged
	}
	return u.identityChanged || u.forceReplacement
}

func (u *credentialUpdate) nextInstallation(current *Auth) *Auth {
	next := u.candidate.Clone()
	next.installationID = uuid.NewString()
	if u.kind == updateBackground {
		next.requestRefreshFamilyID = u.expected.requestRefreshFamilyID
	}
	if u.identityChanged || (u.kind != updateBackground && u.forceReplacement) || next.requestRefreshFamilyID == "" {
		next.requestRefreshFamilyID = uuid.NewString()
	}
	if u.replaceRuntime() {
		next.instanceID = uuid.NewString()
	} else {
		next.instanceID = current.instanceID
		next.instanceState = current.instanceState
	}
	return next
}
