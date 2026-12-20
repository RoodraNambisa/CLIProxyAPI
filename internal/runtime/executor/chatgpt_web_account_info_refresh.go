package executor

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

type chatGPTWebAccountInfoOutcome struct {
	status          string
	errorCode       string
	retryable       bool
	retryAfter      time.Duration
	retryAt         time.Time
	quotaStateKnown bool
	exhausted       bool
	quotaResetAt    time.Time
}

type chatGPTWebImageQuotaObservation struct {
	remaining      *int
	quotaState     chatgptwebauth.QuotaState
	quotaResetAt   string
	quotaUpdatedAt string
	quotaStale     bool
	quotaLastError string
	modelStates    map[string]*cliproxyauth.ModelState
}

type chatGPTWebAccountProfileObservation struct {
	accountID        string
	planType         string
	profileUpdatedAt string
}

func captureChatGPTWebAccountProfileObservation(auth *cliproxyauth.Auth) chatGPTWebAccountProfileObservation {
	if auth == nil {
		return chatGPTWebAccountProfileObservation{}
	}
	credential, errParse := chatgptwebauth.ParseCredential(auth.Metadata)
	if errParse != nil {
		return chatGPTWebAccountProfileObservation{}
	}
	return chatGPTWebAccountProfileObservation{
		accountID:        strings.TrimSpace(credential.AccountID),
		planType:         strings.TrimSpace(credential.PlanType),
		profileUpdatedAt: strings.TrimSpace(credential.ProfileUpdatedAt),
	}
}

func (observation chatGPTWebAccountProfileObservation) matches(credential *chatgptwebauth.Credential) bool {
	return strings.TrimSpace(credential.AccountID) == observation.accountID &&
		strings.TrimSpace(credential.PlanType) == observation.planType &&
		strings.TrimSpace(credential.ProfileUpdatedAt) == observation.profileUpdatedAt
}

func captureChatGPTWebImageQuotaObservation(auth *cliproxyauth.Auth) chatGPTWebImageQuotaObservation {
	observation := chatGPTWebImageQuotaObservation{
		modelStates: cloneChatGPTWebImageModelStates(auth),
	}
	if credential, errParse := chatgptwebauth.ParseCredential(auth.Metadata); errParse == nil {
		if credential.ImageQuotaRemaining != nil {
			remaining := *credential.ImageQuotaRemaining
			observation.remaining = &remaining
		}
		observation.quotaState = credential.QuotaState
		observation.quotaResetAt = strings.TrimSpace(credential.ImageQuotaResetAt)
		observation.quotaUpdatedAt = strings.TrimSpace(credential.QuotaUpdatedAt)
		observation.quotaStale = credential.QuotaStale
		observation.quotaLastError = strings.TrimSpace(credential.QuotaLastError)
	}
	return observation
}

func (observation chatGPTWebImageQuotaObservation) matches(auth *cliproxyauth.Auth) bool {
	credential, errParse := chatgptwebauth.ParseCredential(auth.Metadata)
	if errParse != nil {
		return false
	}
	return observation.matchesCredential(auth, credential)
}

func (observation chatGPTWebImageQuotaObservation) matchesCredential(auth *cliproxyauth.Auth, credential *chatgptwebauth.Credential) bool {
	return equalOptionalInt(credential.ImageQuotaRemaining, observation.remaining) &&
		credential.QuotaState == observation.quotaState &&
		strings.TrimSpace(credential.ImageQuotaResetAt) == observation.quotaResetAt &&
		strings.TrimSpace(credential.QuotaUpdatedAt) == observation.quotaUpdatedAt &&
		credential.QuotaStale == observation.quotaStale &&
		strings.TrimSpace(credential.QuotaLastError) == observation.quotaLastError &&
		reflect.DeepEqual(cloneChatGPTWebImageModelStates(auth), observation.modelStates)
}

func cloneChatGPTWebImageModelStates(auth *cliproxyauth.Auth) map[string]*cliproxyauth.ModelState {
	if auth == nil || len(auth.ModelStates) == 0 {
		return nil
	}
	targets := cliproxyauth.ChatGPTWebImageModelIDs(auth)
	var states map[string]*cliproxyauth.ModelState
	for model, state := range auth.ModelStates {
		if state == nil {
			continue
		}
		for _, target := range targets {
			if strings.EqualFold(strings.TrimSpace(model), strings.TrimSpace(target)) {
				if states == nil {
					states = make(map[string]*cliproxyauth.ModelState)
				}
				states[model] = state.Clone()
				break
			}
		}
	}
	return states
}

func (e *ChatGPTWebExecutor) refreshChatGPTWebAccountInfo(ctx context.Context, authID string, force bool) chatGPTWebAccountInfoOutcome {
	return e.refreshChatGPTWebAccountInfoForInstance(ctx, authID, "", force)
}

func (e *ChatGPTWebExecutor) refreshChatGPTWebAccountInfoForInstance(
	ctx context.Context,
	authID string,
	authInstanceID string,
	force bool,
) chatGPTWebAccountInfoOutcome {
	outcome := chatGPTWebAccountInfoOutcome{status: chatgptwebauth.AccountInfoResultFailed}
	if e == nil || e.manager == nil {
		outcome.errorCode = "credential_unavailable"
		return outcome
	}
	auth, ok := e.manager.GetByID(strings.TrimSpace(authID))
	if !ok || auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		outcome.errorCode = "credential_unavailable"
		return outcome
	}
	authInstanceID = strings.TrimSpace(authInstanceID)
	if authInstanceID != "" && strings.TrimSpace(auth.RuntimeInstanceID()) != authInstanceID {
		outcome.errorCode = "credential_unavailable"
		return outcome
	}
	if auth.Disabled || auth.Status == cliproxyauth.StatusDisabled {
		outcome.errorCode = "credential_unavailable"
		return outcome
	}
	lifecycleState := auth.LifecycleState()
	manualLifecycleBypass := chatGPTWebAccountInfoManualLifecycleBypass(ctx) &&
		(lifecycleState == cliproxyauth.LifecycleStateReauthRequired ||
			lifecycleState == cliproxyauth.LifecycleStateInteractionRequired)
	ctx = context.WithValue(
		ctx,
		chatGPTWebAccountInfoManualLifecycleBypassContextKey{},
		manualLifecycleBypass,
	)
	ctx = withChatGPTWebAccountInfoDiagnosticContext(ctx, auth.Index, 0)
	credential, errCredential := chatgptwebauth.ParseCredential(auth.Metadata)
	if errCredential != nil ||
		(!auth.LifecycleRefreshable() && !manualLifecycleBypass) {
		outcome.errorCode = "credential_unavailable"
		if errCredential == nil && lifecycleState == cliproxyauth.LifecycleStateReloginPending {
			// An installed credential awaiting re-login is not a missing or
			// replaced runtime. Keep it isolated and report the actual state.
			outcome.errorCode = "relogin_pending"
		}
		return outcome
	}
	if !force {
		if cached, ok := e.freshAccountInfo(credential); ok {
			if cliproxyauth.ChatGPTWebImportIntent(auth, cliproxyauth.ChatGPTWebImportAccountInfoIntent) {
				if _, errClear := e.manager.ClearChatGPTWebImportIntentIfCurrent(ctx, auth, cliproxyauth.ChatGPTWebImportAccountInfoIntent); errClear != nil {
					outcome.errorCode = "refresh_failed"
					outcome.retryable = true
					return outcome
				}
			}
			return cached
		}
	}

	fetch := e.fetchChatGPTWebAccountInfo(ctx, auth)
	refreshedAuth := fetch.current
	if refreshedAuth != nil {
		if authInstanceID != "" && strings.TrimSpace(refreshedAuth.RuntimeInstanceID()) != authInstanceID {
			outcome.errorCode = "credential_unavailable"
			return outcome
		}
		auth = refreshedAuth
	}
	profileObservation := captureChatGPTWebAccountProfileObservation(auth)
	observedAuth, observed := e.manager.GetByID(auth.ID)
	if !observed || observedAuth == nil ||
		!strings.EqualFold(strings.TrimSpace(observedAuth.Provider), chatgptwebauth.Provider) ||
		strings.TrimSpace(observedAuth.RuntimeInstanceID()) != strings.TrimSpace(auth.RuntimeInstanceID()) {
		outcome.errorCode = "credential_unavailable"
		return outcome
	}
	if authInstanceID != "" && strings.TrimSpace(observedAuth.RuntimeInstanceID()) != authInstanceID {
		outcome.errorCode = "credential_unavailable"
		return outcome
	}
	auth = observedAuth
	credential, errCredential = chatgptwebauth.ParseCredential(auth.Metadata)
	if errCredential != nil {
		outcome.errorCode = "credential_unavailable"
		return outcome
	}
	if failureCode, _ := classifyChatGPTWebAccountInfoErrors(fetch.profileErr, fetch.quotaErr); failureCode == "account_unverified" || failureCode == "interaction_required" {
		auth, fetch.profileErr, fetch.quotaErr = e.markAccountInfoInteractionFailure(
			ctx,
			auth,
			fetch.profileErr,
			fetch.quotaErr,
			failureCode,
		)
		if auth == nil {
			outcome.errorCode = "credential_unavailable"
			return outcome
		}
		credential, errCredential = chatgptwebauth.ParseCredential(auth.Metadata)
		if errCredential != nil {
			outcome.errorCode = "credential_unavailable"
			return outcome
		}
	}
	quotaObservation := captureChatGPTWebImageQuotaObservation(auth)
	if errors.Is(ctx.Err(), context.Canceled) {
		outcome.status = chatgptwebauth.AccountInfoResultCanceled
		outcome.errorCode = "canceled"
		return outcome
	}
	if errors.Is(fetch.profileErr, chatgptwebauth.ErrAccountProfileIdentityMismatch) {
		outcome.errorCode = "identity_mismatch"
		e.persistChatGPTWebAccountInfoFailure(ctx, auth, quotaObservation, outcome.errorCode)
		return outcome
	}
	if fetch.profileErr != nil && fetch.quotaErr != nil {
		outcome.errorCode, outcome.retryable = classifyChatGPTWebAccountInfoErrors(fetch.profileErr, fetch.quotaErr)
		outcome.retryAfter = chatGPTWebAccountInfoRetryAfter(fetch.profileErr, fetch.quotaErr)
		e.persistChatGPTWebAccountInfoFailure(ctx, auth, quotaObservation, outcome.errorCode)
		return outcome
	}
	if fetch.profileErr == nil && credential != nil && fetch.profile.AccountID != "" &&
		credential.AccountID != "" &&
		fetch.profile.AccountID != credential.AccountID {
		outcome.errorCode = "identity_mismatch"
		e.persistChatGPTWebAccountInfoFailure(ctx, auth, quotaObservation, outcome.errorCode)
		return outcome
	}
	if fetch.quotaErr == nil && !fetch.quota.FeaturePresent && credential != nil &&
		credential.QuotaState != chatgptwebauth.QuotaStateUnknown {
		fetch.quotaErr = errors.New("image quota is missing from conversation init")
		e.recordChatGPTWebAccountInfoDiagnostic(ctx, "quota", "missing_feature", nil, nil, fetch.quotaErr)
	}

	update := chatGPTWebAccountUpdate{
		chatGPTWebAccountFetch:    fetch,
		now:                       e.currentTime().UTC(),
		manualLifecycleBypass:     manualLifecycleBypass,
		profileObservation:        profileObservation,
		quotaObservation:          quotaObservation,
		profileObservationCurrent: true,
		quotaObservationCurrent:   true,
	}
	return e.persistAccountInfoUpdate(ctx, auth, credential, &update)
}

// One update may be applied twice, first to a persistence candidate and
// then to the installed credential. Recheck both independent observations.
type chatGPTWebAccountUpdate struct {
	chatGPTWebAccountFetch
	now                       time.Time
	manualLifecycleBypass     bool
	profileObservation        chatGPTWebAccountProfileObservation
	quotaObservation          chatGPTWebImageQuotaObservation
	profileObservationCurrent bool
	quotaObservationCurrent   bool
}

func (u *chatGPTWebAccountUpdate) quotaProjection() (*int, chatgptwebauth.QuotaState) {
	if !u.quota.Present {
		return nil, chatgptwebauth.QuotaStateUnknown
	}
	remaining := u.quota.Remaining
	return &remaining, chatgptwebauth.NormalizeQuotaState("", &remaining)
}

func (u *chatGPTWebAccountUpdate) mutate(currentAuth *cliproxyauth.Auth) {
	currentCredential, errParse := chatgptwebauth.ParseCredential(currentAuth.Metadata)
	if errParse != nil {
		u.quotaObservationCurrent = false
		u.profileObservationCurrent = false
		return
	}
	currentQuotaObservation := u.quotaObservation.matchesCredential(currentAuth, currentCredential)
	if !currentQuotaObservation {
		u.quotaObservationCurrent = false
	}
	currentProfileObservation := u.profileObservation.matches(currentCredential)
	if !currentProfileObservation {
		u.profileObservationCurrent = false
	}
	if u.profileErr == nil && currentProfileObservation {
		currentCredential.PlanType = strings.TrimSpace(u.profile.PlanType)
		if currentCredential.AccountID == "" {
			currentCredential.AccountID = u.profile.AccountID
		}
		currentCredential.ProfileUpdatedAt = u.now.Format(time.RFC3339Nano)
	}
	if u.quotaErr == nil && currentQuotaObservation {
		currentCredential.ImageQuotaRemaining, currentCredential.QuotaState = u.quotaProjection()
		currentCredential.ImageQuotaResetAt = ""
		if u.quota.Present {
			currentCredential.ImageQuotaResetAt = formatOptionalAccountInfoTime(u.quota.ResetAt)
		}
		currentCredential.QuotaUpdatedAt = u.now.Format(time.RFC3339Nano)
		currentCredential.QuotaStale = false
		currentCredential.QuotaLastError = ""
	} else if u.quotaErr != nil && currentQuotaObservation {
		currentCredential.QuotaStale = true
		currentCredential.QuotaLastError, _ = classifyChatGPTWebAccountInfoError(u.quotaErr)
	}
	if len(u.cookies) > 0 {
		currentCredential.Cookies = mergeChatGPTWebCookieDelta(currentCredential.Cookies, u.baselineCookies, u.cookies)
	}
	if strings.TrimSpace(u.persona.Profile) != "" {
		currentCredential.Persona = u.persona
	}
	if u.profileErr == nil && u.quotaErr == nil {
		currentCredential.ImportAccountInfoPending = false
		if u.manualLifecycleBypass {
			currentCredential.LifecycleState = chatgptwebauth.LifecycleActive
			currentCredential.LifecycleReason = "ready"
			currentCredential.LifecycleUpdatedAt = u.now.Format(time.RFC3339)
		}
	}
	currentCredential.ApplyToMetadata(currentAuth.Metadata)
}

func (e *ChatGPTWebExecutor) persistAccountInfoUpdate(ctx context.Context, auth *cliproxyauth.Auth, credential *chatgptwebauth.Credential, u *chatGPTWebAccountUpdate) chatGPTWebAccountInfoOutcome {
	outcome := chatGPTWebAccountInfoOutcome{status: chatgptwebauth.AccountInfoResultFailed}
	profileChanged := false
	quotaChanged := false
	if u.profileErr == nil && credential != nil {
		profileChanged = strings.TrimSpace(u.profile.PlanType) != strings.TrimSpace(credential.PlanType) ||
			(credential.AccountID == "" && u.profile.AccountID != "")
	}
	if u.quotaErr == nil && credential != nil {
		nextRemaining, nextState := u.quotaProjection()
		quotaChanged = !equalOptionalInt(credential.ImageQuotaRemaining, nextRemaining) ||
			credential.QuotaState != nextState ||
			!sameAccountInfoTime(credential.ImageQuotaResetAt, u.quota.ResetAt) ||
			credential.QuotaStale || credential.QuotaLastError != ""
		outcome.exhausted = nextState == chatgptwebauth.QuotaStateExhausted
		outcome.quotaResetAt = u.quota.ResetAt
	}

	persistContext, cancelPersist := e.accountInfo.persistenceContext(ctx)
	defer cancelPersist()
	var current bool
	var errPersist error
	if u.quotaErr == nil && u.quota.Present && u.quota.Remaining > 0 {
		_, current, errPersist = e.manager.MutateRuntimeMetadataAndClearModelCooldownsIfCurrent(
			persistContext,
			auth,
			cliproxyauth.ChatGPTWebImageModelIDs(auth),
			"chatgpt_web_image_quota",
			u.mutate,
		)
	} else {
		_, current, errPersist = e.manager.MutateRuntimeMetadataIfCurrent(persistContext, auth, u.mutate)
	}
	if errPersist != nil || !current {
		outcome.errorCode = "refresh_failed"
		outcome.retryable = true
		return outcome
	}
	if !u.quotaObservationCurrent {
		outcome.errorCode = "stale_quota_observation"
		outcome.retryable = true
		return outcome
	}
	if !u.profileObservationCurrent {
		profileChanged = false
	}
	if u.quotaErr == nil {
		outcome.quotaStateKnown = true
	}
	e.manager.RefreshSchedulerEntry(auth.ID)
	if u.profileErr != nil || u.quotaErr != nil {
		if u.quotaErr != nil {
			outcome.errorCode, outcome.retryable = classifyChatGPTWebAccountInfoError(u.quotaErr)
		} else {
			outcome.errorCode, outcome.retryable = classifyChatGPTWebAccountInfoError(u.profileErr)
		}
		outcome.retryAfter = chatGPTWebAccountInfoRetryAfter(u.profileErr, u.quotaErr)
		outcome.status = chatgptwebauth.AccountInfoResultPartial
		return outcome
	}
	if profileChanged || quotaChanged {
		outcome.status = chatgptwebauth.AccountInfoResultUpdated
	} else {
		outcome.status = chatgptwebauth.AccountInfoResultUnchanged
	}
	return outcome
}

func (e *ChatGPTWebExecutor) cachedChatGPTWebAccountInfoOutcome(authID string) (chatGPTWebAccountInfoOutcome, bool) {
	return e.cachedChatGPTWebAccountInfoOutcomeForInstance(authID, "")
}

func (e *ChatGPTWebExecutor) cachedChatGPTWebAccountInfoOutcomeForInstance(
	authID string,
	authInstanceID string,
) (chatGPTWebAccountInfoOutcome, bool) {
	outcome := chatGPTWebAccountInfoOutcome{status: chatgptwebauth.AccountInfoResultFresh}
	if e == nil || e.manager == nil {
		return outcome, false
	}
	auth, ok := e.manager.GetByID(strings.TrimSpace(authID))
	if !ok || auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		return outcome, false
	}
	authInstanceID = strings.TrimSpace(authInstanceID)
	if authInstanceID != "" && strings.TrimSpace(auth.RuntimeInstanceID()) != authInstanceID {
		return outcome, false
	}
	credential, errCredential := chatgptwebauth.ParseCredential(auth.Metadata)
	if errCredential != nil || !auth.LifecycleRefreshable() {
		return outcome, false
	}
	return e.freshAccountInfo(credential)
}

func (e *ChatGPTWebExecutor) freshAccountInfo(credential *chatgptwebauth.Credential) (chatGPTWebAccountInfoOutcome, bool) {
	outcome := chatGPTWebAccountInfoOutcome{status: chatgptwebauth.AccountInfoResultFresh}
	now := e.currentTime()
	cfg := accountInfoConfigSnapshot(e.configSnapshot())
	if credential.QuotaStale ||
		!accountInfoFresh(credential.ProfileUpdatedAt, now, cfg.RefreshTTLMinutes) ||
		!accountInfoFresh(credential.QuotaUpdatedAt, now, cfg.RefreshTTLMinutes) {
		return outcome, false
	}
	outcome.exhausted = credential.QuotaState == chatgptwebauth.QuotaStateExhausted
	outcome.quotaStateKnown = true
	outcome.quotaResetAt, _ = time.Parse(time.RFC3339Nano, credential.ImageQuotaResetAt)
	return outcome, true
}

func (e *ChatGPTWebExecutor) persistChatGPTWebAccountInfoFailure(
	ctx context.Context,
	auth *cliproxyauth.Auth,
	observation chatGPTWebImageQuotaObservation,
	errorCode string,
) {
	if e == nil || e.manager == nil || auth == nil {
		return
	}
	errorCode = chatgptwebauth.SafeQuotaError(errorCode)
	persistContext, cancelPersist := e.accountInfo.persistenceContext(ctx)
	defer cancelPersist()
	applied := false
	_, _, errPersist := e.manager.MutateRuntimeMetadataIfCurrent(persistContext, auth, func(current *cliproxyauth.Auth) {
		if !observation.matches(current) {
			return
		}
		credential, errParse := chatgptwebauth.ParseCredential(current.Metadata)
		if errParse != nil {
			return
		}
		credential.QuotaStale = true
		credential.QuotaLastError = errorCode
		credential.ApplyToMetadata(current.Metadata)
		applied = true
	})
	if errPersist != nil {
		log.WithField("auth_id", auth.ID).Warnf("chatgpt web executor: persist account info refresh failure: %v", errPersist)
		return
	}
	if applied {
		e.manager.RefreshSchedulerEntry(auth.ID)
	}
}

func accountInfoFresh(updatedAt string, now time.Time, ttlMinutes int) bool {
	updatedAt = strings.TrimSpace(updatedAt)
	if updatedAt == "" || ttlMinutes < 1 {
		return false
	}
	parsed, errParse := time.Parse(time.RFC3339Nano, updatedAt)
	if errParse != nil || parsed.After(now) {
		return false
	}
	return now.Sub(parsed) < time.Duration(ttlMinutes)*time.Minute
}

func equalOptionalInt(left, right *int) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

func sameAccountInfoTime(current string, next time.Time) bool {
	current = strings.TrimSpace(current)
	if current == "" || next.IsZero() {
		return current == "" && next.IsZero()
	}
	parsed, errParse := time.Parse(time.RFC3339Nano, current)
	return errParse == nil && parsed.Equal(next)
}

func formatOptionalAccountInfoTime(value time.Time) string {
	if value.IsZero() {
		return ""
	}
	return value.UTC().Format(time.RFC3339Nano)
}
