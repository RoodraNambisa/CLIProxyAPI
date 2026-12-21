package auth

import (
	"reflect"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

func carryForwardConcurrentRefreshRuntimeState(baseline, current, next *Auth) {
	if baseline == nil || current == nil || next == nil {
		return
	}
	if !refreshMustKeepAvailability(current, time.Now()) && baseline.Disabled == current.Disabled && baseline.Status == current.Status &&
		baseline.StatusMessage == current.StatusMessage &&
		baseline.Unavailable == current.Unavailable &&
		reflect.DeepEqual(baseline.LastError, current.LastError) &&
		baseline.NextRetryAfter.Equal(current.NextRetryAfter) &&
		baseline.CooldownScope == current.CooldownScope &&
		baseline.Quota == current.Quota &&
		baseline.UpdatedAt.Equal(current.UpdatedAt) &&
		reflect.DeepEqual(baseline.ModelStates, current.ModelStates) {
		applyLifecycleRuntimeState(next)
		return
	}
	next.Disabled = current.Disabled
	next.Status = current.Status
	next.StatusMessage = current.StatusMessage
	next.Unavailable = current.Unavailable
	next.LastError = cloneError(current.LastError)
	next.NextRetryAfter = current.NextRetryAfter
	next.CooldownScope = current.CooldownScope
	next.fixedCooldown = current.fixedCooldown
	next.Quota = current.Quota
	next.UpdatedAt = current.UpdatedAt
	next.ModelStates = cloneAuthModelStates(current.ModelStates)
	applyLifecycleRuntimeState(next)
}

func carryForwardConcurrentRefreshMetadata(baseline, current, refreshed, next *Auth) {
	if baseline == nil || current == nil || refreshed == nil || next == nil {
		return
	}
	mergeConcurrentRefreshMetadata(baseline, current, refreshed.Metadata, next)
}

// The refresh commit needs only the original metadata on the second pass.
// Keep large model state and runtime fields out of the merge input.
func mergeConcurrentRefreshMetadata(baseline, current *Auth, metadata map[string]any, next *Auth) {
	if baseline == nil {
		return
	}
	if strings.EqualFold(strings.TrimSpace(current.Provider), "codex") {
		next.Metadata = mergeCodexRefreshMetadata(baseline.Metadata, current.Metadata, metadata)
		return
	}
	if strings.EqualFold(strings.TrimSpace(current.Provider), "chatgpt-web") {
		// Credential refresh cannot reset a capability cooldown observed by a
		// concurrent request. Only expiry or an explicit cooldown reset does so.
		for _, key := range []string{chatGPTWebUploadResetKey, chatGPTWebUploadBackoffKey} {
			value, present := authMetadataEntry(current.Metadata, key)
			setAuthMetadataEntry(next, key, value, present)
		}
	}
	baselineCredential, errBaseline := chatgptwebauth.ParseCredential(baseline.Metadata)
	currentCredential, errCurrent := chatgptwebauth.ParseCredential(current.Metadata)
	refreshedCredential, errRefreshed := chatgptwebauth.ParseCredential(metadata)
	if errBaseline == nil && errCurrent == nil && errRefreshed == nil {
		switch {
		case reflect.DeepEqual(currentCredential.Cookies, baselineCredential.Cookies):
			value, present := authMetadataEntry(metadata, "cookies")
			setAuthMetadataEntry(next, "cookies", value, present)
		case reflect.DeepEqual(refreshedCredential.Cookies, baselineCredential.Cookies):
			value, present := authMetadataEntry(current.Metadata, "cookies")
			setAuthMetadataEntry(next, "cookies", value, present)
		default:
			cookies := chatgptwebauth.MergeCookieDelta(
				currentCredential.Cookies,
				baselineCredential.Cookies,
				refreshedCredential.Cookies,
			)
			setAuthMetadataEntry(next, "cookies", append([]chatgptwebauth.Cookie(nil), cookies...), true)
		}
		carryForwardConcurrentWebAuthnMetadata(baselineCredential, currentCredential, refreshedCredential, next)
		carryForwardConcurrentAdvancedAccountSecurityMetadata(baselineCredential, currentCredential, refreshedCredential, next)
	}

	for _, key := range []string{
		"persona",
		"device_id",
		"session_id",
		"account_id",
		"user_id",
		"plan_type",
		"profile_updated_at",
		"image_quota_remaining",
		"image_quota_reset_at",
		"quota_state",
		"quota_updated_at",
		"quota_stale",
		"quota_last_error",
		"login_method",
		"api798_url",
	} {
		baselineValue, baselineOK := authMetadataEntry(baseline.Metadata, key)
		currentValue, currentOK := authMetadataEntry(current.Metadata, key)
		refreshedValue, refreshedOK := authMetadataEntry(metadata, key)
		baselineCompareValue, baselineCompareOK := baselineValue, baselineOK
		currentCompareValue, currentCompareOK := currentValue, currentOK
		refreshedCompareValue, refreshedCompareOK := refreshedValue, refreshedOK
		if errBaseline == nil && errCurrent == nil && errRefreshed == nil {
			baselineCompareValue, baselineCompareOK = chatGPTWebCredentialMetadataEntry(baselineCredential, key)
			currentCompareValue, currentCompareOK = chatGPTWebCredentialMetadataEntry(currentCredential, key)
			refreshedCompareValue, refreshedCompareOK = chatGPTWebCredentialMetadataEntry(refreshedCredential, key)
		}
		if !authMetadataEntriesEqual(currentCompareValue, currentCompareOK, baselineCompareValue, baselineCompareOK) &&
			authMetadataEntriesEqual(refreshedCompareValue, refreshedCompareOK, baselineCompareValue, baselineCompareOK) {
			setAuthMetadataEntry(next, key, currentValue, currentOK)
			continue
		}
		setAuthMetadataEntry(next, key, refreshedValue, refreshedOK)
	}
}

func carryForwardConcurrentWebAuthnMetadata(
	baseline, current, refreshed *chatgptwebauth.Credential,
	next *Auth,
) {
	if baseline == nil || current == nil || refreshed == nil || next == nil ||
		baseline.WebAuthn == nil || current.WebAuthn == nil || refreshed.WebAuthn == nil ||
		!chatgptwebauth.WebAuthnAuthenticatorMatches(baseline.WebAuthn, current.WebAuthn) ||
		!chatgptwebauth.WebAuthnAuthenticatorMatches(baseline.WebAuthn, refreshed.WebAuthn) {
		return
	}
	merged := *refreshed.WebAuthn
	merged.Transports = append([]string(nil), refreshed.WebAuthn.Transports...)
	if current.WebAuthn.SignCount > merged.SignCount {
		merged.SignCount = current.WebAuthn.SignCount
	}
	if chatgptwebauth.CompareWebAuthnLastUsedAt(current.WebAuthn.LastUsedAt, merged.LastUsedAt) > 0 {
		merged.LastUsedAt = current.WebAuthn.LastUsedAt
	}
	setAuthMetadataEntry(next, "webauthn", &merged, true)
}

func carryForwardConcurrentAdvancedAccountSecurityMetadata(
	baseline, current, refreshed *chatgptwebauth.Credential,
	next *Auth,
) {
	if baseline == nil || current == nil || refreshed == nil || next == nil ||
		baseline.AdvancedAccountSecurity == nil || current.AdvancedAccountSecurity == nil || refreshed.AdvancedAccountSecurity == nil ||
		!chatgptwebauth.AdvancedAccountSecurityMaterialMatches(baseline.AdvancedAccountSecurity, current.AdvancedAccountSecurity) ||
		!chatgptwebauth.AdvancedAccountSecurityMaterialMatches(baseline.AdvancedAccountSecurity, refreshed.AdvancedAccountSecurity) {
		return
	}
	merged := chatgptwebauth.CloneAdvancedAccountSecurityCredential(refreshed.AdvancedAccountSecurity)
	chatgptwebauth.MergeAdvancedAccountSecurityRuntimeState(merged, current.AdvancedAccountSecurity)
	setAuthMetadataEntry(next, "advanced_account_security", merged, true)
}

func chatGPTWebCredentialMetadataEntry(credential *chatgptwebauth.Credential, key string) (any, bool) {
	if credential == nil {
		return nil, false
	}
	switch key {
	case "persona":
		return credential.Persona, true
	case "device_id":
		return strings.TrimSpace(credential.DeviceID), true
	case "session_id":
		return strings.TrimSpace(credential.SessionID), true
	case "account_id":
		return strings.TrimSpace(credential.AccountID), true
	case "user_id":
		return strings.TrimSpace(credential.UserID), true
	case "plan_type":
		return strings.TrimSpace(credential.PlanType), true
	case "profile_updated_at":
		return strings.TrimSpace(credential.ProfileUpdatedAt), true
	case "image_quota_remaining":
		if credential.ImageQuotaRemaining == nil {
			return nil, false
		}
		return *credential.ImageQuotaRemaining, true
	case "image_quota_reset_at":
		return strings.TrimSpace(credential.ImageQuotaResetAt), true
	case "quota_state":
		return chatgptwebauth.NormalizeQuotaState(credential.QuotaState, credential.ImageQuotaRemaining), true
	case "quota_updated_at":
		return strings.TrimSpace(credential.QuotaUpdatedAt), true
	case "quota_stale":
		return credential.QuotaStale, true
	case "quota_last_error":
		return chatgptwebauth.SafeQuotaError(credential.QuotaLastError), true
	case "login_method":
		method, errNormalize := chatgptwebauth.NormalizeLoginMethod(credential.LoginMethod)
		if errNormalize != nil {
			return nil, false
		}
		return string(method), true
	case "api798_url":
		if credential.API798URL == "" {
			return nil, false
		}
		return credential.API798URL, true
	default:
		return nil, false
	}
}

func authMetadataEntry(metadata map[string]any, key string) (any, bool) {
	if metadata == nil {
		return nil, false
	}
	value, ok := metadata[key]
	return value, ok
}

func authMetadataEntriesEqual(first any, firstOK bool, second any, secondOK bool) bool {
	return firstOK == secondOK && reflect.DeepEqual(first, second)
}

func setAuthMetadataEntry(auth *Auth, key string, value any, present bool) {
	if auth == nil {
		return
	}
	if !present {
		if auth.Metadata != nil {
			delete(auth.Metadata, key)
		}
		return
	}
	if auth.Metadata == nil {
		auth.Metadata = make(map[string]any)
	}
	auth.Metadata[key] = value
}

// Pointer identity is local to one refresh claim. Keep the tag non-empty.
type refreshMarker struct{ _ byte }

func clearRefreshPendingMarker(auth, expected *Auth, pendingUntil time.Time) bool {
	if auth == nil || expected == nil || pendingUntil.IsZero() || !auth.NextRefreshAfter.Equal(pendingUntil) {
		return false
	}
	if auth == expected || (auth.refreshMarker != nil && auth.refreshMarker == expected.refreshMarker) {
		auth.refreshMarker = nil
		auth.NextRefreshAfter = time.Time{}
		return true
	}
	return false
}

func (m *Manager) clearRefreshPendingJob(job authRefreshJob) {
	if m == nil || job.authID == "" || job.expected == nil || job.pendingUntil.IsZero() {
		return
	}
	m.mu.Lock()
	cleared := clearRefreshPendingMarker(m.credentials.get(job.authID), job.expected, job.pendingUntil)
	m.mu.Unlock()
	if cleared {
		m.queueRefreshReschedule(job.authID)
	}
}
