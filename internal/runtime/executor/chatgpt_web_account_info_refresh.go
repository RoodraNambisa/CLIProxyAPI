package executor

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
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

func (observation chatGPTWebAccountProfileObservation) matches(auth *cliproxyauth.Auth) bool {
	if auth == nil {
		return false
	}
	credential, errParse := chatgptwebauth.ParseCredential(auth.Metadata)
	if errParse != nil {
		return false
	}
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
	cfg := accountInfoConfigSnapshot(e.configSnapshot())
	if !force &&
		!credential.QuotaStale &&
		accountInfoFresh(credential.ProfileUpdatedAt, e.currentTime(), cfg.RefreshTTLMinutes) &&
		accountInfoFresh(credential.QuotaUpdatedAt, e.currentTime(), cfg.RefreshTTLMinutes) {
		if cliproxyauth.ChatGPTWebImportIntent(auth, cliproxyauth.ChatGPTWebImportAccountInfoIntent) {
			if _, errClear := e.manager.ClearChatGPTWebImportIntentIfCurrent(ctx, auth, cliproxyauth.ChatGPTWebImportAccountInfoIntent); errClear != nil {
				outcome.errorCode = "refresh_failed"
				outcome.retryable = true
				return outcome
			}
		}
		outcome.status = chatgptwebauth.AccountInfoResultFresh
		outcome.quotaStateKnown = true
		outcome.exhausted = credential.QuotaState == chatgptwebauth.QuotaStateExhausted
		outcome.quotaResetAt, _ = time.Parse(time.RFC3339Nano, credential.ImageQuotaResetAt)
		return outcome
	}

	profile, quota, profileErr, quotaErr, baselineCookies, cookies, persona, refreshedAuth := e.fetchChatGPTWebAccountInfo(ctx, auth)
	if refreshedAuth != nil {
		if authInstanceID != "" && strings.TrimSpace(refreshedAuth.RuntimeInstanceID()) != authInstanceID {
			outcome.errorCode = "credential_unavailable"
			return outcome
		}
		auth = refreshedAuth
		credential, _ = chatgptwebauth.ParseCredential(auth.Metadata)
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
	if failureCode, _ := classifyChatGPTWebAccountInfoErrors(profileErr, quotaErr); failureCode == "account_unverified" || failureCode == "interaction_required" {
		auth, profileErr, quotaErr = e.markAccountInfoInteractionFailure(
			ctx,
			auth,
			profileErr,
			quotaErr,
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
	if errors.Is(profileErr, chatgptwebauth.ErrAccountProfileIdentityMismatch) {
		outcome.errorCode = "identity_mismatch"
		e.persistChatGPTWebAccountInfoFailure(ctx, auth, quotaObservation, outcome.errorCode)
		return outcome
	}
	if profileErr != nil && quotaErr != nil {
		outcome.errorCode, outcome.retryable = classifyChatGPTWebAccountInfoErrors(profileErr, quotaErr)
		outcome.retryAfter = chatGPTWebAccountInfoRetryAfter(profileErr, quotaErr)
		e.persistChatGPTWebAccountInfoFailure(ctx, auth, quotaObservation, outcome.errorCode)
		return outcome
	}
	if profileErr == nil && credential != nil && profile.AccountID != "" &&
		credential.AccountID != "" &&
		profile.AccountID != credential.AccountID {
		outcome.errorCode = "identity_mismatch"
		e.persistChatGPTWebAccountInfoFailure(ctx, auth, quotaObservation, outcome.errorCode)
		return outcome
	}
	if quotaErr == nil && !quota.FeaturePresent && credential != nil &&
		credential.QuotaState != chatgptwebauth.QuotaStateUnknown {
		quotaErr = errors.New("image quota is missing from conversation init")
		e.recordChatGPTWebAccountInfoDiagnostic(ctx, "quota", "missing_feature", nil, nil, quotaErr)
	}

	now := e.currentTime().UTC()
	profileChanged := false
	quotaChanged := false
	if profileErr == nil && credential != nil {
		profileChanged = strings.TrimSpace(profile.PlanType) != strings.TrimSpace(credential.PlanType) ||
			(credential.AccountID == "" && profile.AccountID != "")
	}
	if quotaErr == nil && credential != nil {
		nextState := chatgptwebauth.QuotaStateUnknown
		var nextRemaining *int
		if quota.Present {
			remaining := quota.Remaining
			nextRemaining = &remaining
			if remaining > 0 {
				nextState = chatgptwebauth.QuotaStateAvailable
			} else {
				nextState = chatgptwebauth.QuotaStateExhausted
			}
		}
		quotaChanged = !equalOptionalInt(credential.ImageQuotaRemaining, nextRemaining) ||
			credential.QuotaState != nextState ||
			!sameAccountInfoTime(credential.ImageQuotaResetAt, quota.ResetAt) ||
			credential.QuotaStale || credential.QuotaLastError != ""
		outcome.exhausted = nextState == chatgptwebauth.QuotaStateExhausted
		outcome.quotaResetAt = quota.ResetAt
	}

	profileObservationCurrent := true
	quotaObservationCurrent := true
	mutateAccountInfo := func(currentAuth *cliproxyauth.Auth) {
		currentCredential, errParse := chatgptwebauth.ParseCredential(currentAuth.Metadata)
		if errParse != nil {
			return
		}
		currentQuotaObservation := quotaObservation.matches(currentAuth)
		if !currentQuotaObservation {
			quotaObservationCurrent = false
		}
		currentProfileObservation := profileObservation.matches(currentAuth)
		if !currentProfileObservation {
			profileObservationCurrent = false
		}
		if profileErr == nil && currentProfileObservation {
			currentCredential.PlanType = strings.TrimSpace(profile.PlanType)
			if currentCredential.AccountID == "" {
				currentCredential.AccountID = profile.AccountID
			}
			currentCredential.ProfileUpdatedAt = now.Format(time.RFC3339Nano)
		}
		if quotaErr == nil && currentQuotaObservation {
			if quota.Present {
				remaining := quota.Remaining
				currentCredential.ImageQuotaRemaining = &remaining
				if remaining > 0 {
					currentCredential.QuotaState = chatgptwebauth.QuotaStateAvailable
				} else {
					currentCredential.QuotaState = chatgptwebauth.QuotaStateExhausted
				}
				currentCredential.ImageQuotaResetAt = formatOptionalAccountInfoTime(quota.ResetAt)
			} else {
				currentCredential.ImageQuotaRemaining = nil
				currentCredential.QuotaState = chatgptwebauth.QuotaStateUnknown
				currentCredential.ImageQuotaResetAt = ""
			}
			currentCredential.QuotaUpdatedAt = now.Format(time.RFC3339Nano)
			currentCredential.QuotaStale = false
			currentCredential.QuotaLastError = ""
		} else if quotaErr != nil && currentQuotaObservation {
			currentCredential.QuotaStale = true
			currentCredential.QuotaLastError, _ = classifyChatGPTWebAccountInfoError(quotaErr)
		}
		if len(cookies) > 0 {
			currentCredential.Cookies = mergeChatGPTWebCookieDelta(currentCredential.Cookies, baselineCookies, cookies)
		}
		if strings.TrimSpace(persona.Profile) != "" {
			currentCredential.Persona = persona
		}
		if profileErr == nil && quotaErr == nil {
			currentCredential.ImportAccountInfoPending = false
			if manualLifecycleBypass {
				currentCredential.LifecycleState = chatgptwebauth.LifecycleActive
				currentCredential.LifecycleReason = "ready"
				currentCredential.LifecycleUpdatedAt = now.Format(time.RFC3339)
			}
		}
		currentCredential.ApplyToMetadata(currentAuth.Metadata)
	}
	persistContext, cancelPersist := e.accountInfo.persistenceContext(ctx)
	defer cancelPersist()
	var current bool
	var errPersist error
	if quotaErr == nil && quota.Present && quota.Remaining > 0 {
		_, current, errPersist = e.manager.MutateRuntimeMetadataAndClearModelCooldownsIfCurrent(
			persistContext,
			auth,
			cliproxyauth.ChatGPTWebImageModelIDs(auth),
			"chatgpt_web_image_quota",
			mutateAccountInfo,
		)
	} else {
		_, current, errPersist = e.manager.MutateRuntimeMetadataIfCurrent(persistContext, auth, mutateAccountInfo)
	}
	if errPersist != nil || !current {
		outcome.errorCode = "refresh_failed"
		outcome.retryable = true
		return outcome
	}
	if !quotaObservationCurrent {
		outcome.errorCode = "stale_quota_observation"
		outcome.retryable = true
		return outcome
	}
	if !profileObservationCurrent {
		profileChanged = false
	}
	if quotaErr == nil {
		outcome.quotaStateKnown = true
	}
	e.manager.RefreshSchedulerEntry(auth.ID)
	if profileErr != nil || quotaErr != nil {
		if quotaErr != nil {
			outcome.errorCode, outcome.retryable = classifyChatGPTWebAccountInfoError(quotaErr)
		} else {
			outcome.errorCode, outcome.retryable = classifyChatGPTWebAccountInfoError(profileErr)
		}
		outcome.retryAfter = chatGPTWebAccountInfoRetryAfter(profileErr, quotaErr)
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
	cfg := accountInfoConfigSnapshot(e.configSnapshot())
	if credential.QuotaStale ||
		!accountInfoFresh(credential.ProfileUpdatedAt, e.currentTime(), cfg.RefreshTTLMinutes) ||
		!accountInfoFresh(credential.QuotaUpdatedAt, e.currentTime(), cfg.RefreshTTLMinutes) {
		return outcome, false
	}
	outcome.exhausted = credential.QuotaState == chatgptwebauth.QuotaStateExhausted
	outcome.quotaStateKnown = true
	outcome.quotaResetAt, _ = time.Parse(time.RFC3339Nano, credential.ImageQuotaResetAt)
	return outcome, true
}

func (e *ChatGPTWebExecutor) fetchChatGPTWebAccountInfo(ctx context.Context, auth *cliproxyauth.Auth) (
	profile chatgptwebauth.AccountProfile,
	quota chatgptwebauth.ImageQuota,
	profileErr error,
	quotaErr error,
	baselineCookies []chatgptwebauth.Cookie,
	cookies []chatgptwebauth.Cookie,
	persona chatgptwebauth.Persona,
	current *cliproxyauth.Auth,
) {
	ctx = chatgptwebauth.WithTLSOptions(ctx, e.chatGPTWebTLSOptions(ctx))
	current = auth
	for refreshAttempt := 0; refreshAttempt < 2; refreshAttempt++ {
		resolved, errResolve := e.manager.ResolveProxyAuth(ctx, current)
		if errResolve != nil {
			profileErr = errResolve
			quotaErr = errResolve
			return
		}
		client, credential, errClient := e.newRuntimeClientWithTLSOptions(resolved, true, e.chatGPTWebTLSOptions(ctx))
		if errClient != nil {
			profileErr = errClient
			quotaErr = errClient
			return
		}
		baselineCookies = append(baselineCookies[:0], client.ExportCookies()...)
		quotaClient, errQuotaClient := chatgptwebauth.NewAccessTokenAcquisitionClient(
			client.Persona(),
			client.ProxyURL(),
			baselineCookies,
			e.accountInfoTimeout,
			client.TLSOptions(),
		)
		if errQuotaClient != nil {
			client.CloseIdleConnections()
			profileErr = errQuotaClient
			quotaErr = errQuotaClient
			return
		}
		if expiresAt, hasExpiry := resolved.AccessTokenExpirationTime(); hasExpiry {
			quotaClient.SetAccessTokenExpiry(credential.AccessToken, expiresAt, e.currentTime)
		}
		profile, quota, profileErr, quotaErr = e.fetchChatGPTWebAccountInfoPair(ctx, client, quotaClient, credential)
		if errContext := ctx.Err(); errContext != nil {
			client.CloseIdleConnections()
			quotaClient.CloseIdleConnections()
			profileErr = errContext
			quotaErr = errContext
			return
		}
		cookies = mergeChatGPTWebCookieDelta(baselineCookies, baselineCookies, client.ExportCookies())
		cookies = mergeChatGPTWebCookieDelta(cookies, baselineCookies, quotaClient.ExportCookies())
		persona = client.Persona()
		client.CloseIdleConnections()
		quotaClient.CloseIdleConnections()
		if refreshAttempt > 0 {
			if accountInfoUnauthorized(profileErr, quotaErr) &&
				!chatGPTWebAccountInfoManualLifecycleBypass(ctx) {
				code, _ := classifyChatGPTWebAccountInfoErrors(profileErr, quotaErr)
				if code == "unauthorized" {
					current, profileErr, quotaErr = e.markAccountInfoAuthenticationFailure(
						ctx,
						current,
						profileErr,
						quotaErr,
					)
				}
			}
			return
		}
		if !accountInfoUnauthorized(profileErr, quotaErr) ||
			chatGPTWebAccountInfoManualLifecycleBypass(ctx) {
			return
		}
		for _, failure := range []error{profileErr, quotaErr} {
			if lifecycle := chatGPTWebLifecycleError(failure); e.manager != nil && lifecycle != nil && lifecycle.Code == "token_revoked" {
				e.manager.RecoverChatGPTWebUnauthorizedInBackground(ctx, current, failure)
				return
			}
		}
		installed, errRefresh := e.refreshChatGPTWebAccountInfoCredential(ctx, current)
		if installed != nil {
			current = installed
		}
		if errRefresh != nil {
			if accountInfoUnauthorized(profileErr) {
				profileErr = errRefresh
			}
			if accountInfoUnauthorized(quotaErr) {
				quotaErr = errRefresh
			}
			return
		}
	}
	return
}

func (e *ChatGPTWebExecutor) refreshChatGPTWebAccountInfoCredential(
	ctx context.Context,
	current *cliproxyauth.Auth,
) (*cliproxyauth.Auth, error) {
	if e == nil || e.manager == nil || current == nil {
		return current, errors.New("chatgpt web refresh is unavailable")
	}
	installed, errRefresh := e.manager.RefreshChatGPTWebForRequest(ctx, current)
	if installed == nil {
		installed = current
	}
	return installed, errRefresh
}

func (e *ChatGPTWebExecutor) fetchChatGPTWebAccountInfoPair(
	ctx context.Context,
	profileClient *chatgptwebauth.Client,
	quotaClient *chatgptwebauth.Client,
	credential *chatgptwebauth.Credential,
) (chatgptwebauth.AccountProfile, chatgptwebauth.ImageQuota, error, error) {
	stopCancellation := context.AfterFunc(ctx, func() {
		profileClient.CloseActiveAcquisitionConnections()
		quotaClient.CloseActiveAcquisitionConnections()
	})
	defer stopCancellation()

	type profileResult struct {
		profile chatgptwebauth.AccountProfile
		err     error
	}
	type quotaResult struct {
		quota chatgptwebauth.ImageQuota
		err   error
	}
	profileResults := make(chan profileResult, 1)
	quotaResults := make(chan quotaResult, 1)
	timezone := e.chatGPTWebTimezoneForClient(profileClient)
	accountID := credential.AccountID
	if strings.TrimSpace(accountID) != accountID {
		accountID = ""
	}
	go func() {
		path := chatgptwebauth.AccountCheckPath
		queryPath := fmt.Sprintf("%s?timezone_offset_min=%d", path, timezone.OffsetMinutes)
		headers := e.chatGPTWebHeaders(credential, path, map[string]string{
			"chatgpt-account-id": accountID,
		})
		e.recordChatGPTWebRequest(ctx, credential, http.MethodGet, queryPath, headers, nil)
		response, errRequest := profileClient.DoSameOriginRedirectStream(
			ctx,
			http.MethodGet,
			e.chatGPTWebBaseURL()+queryPath,
			headers,
			chatGPTWebAccountInfoMaxRedirects,
		)
		if errRequest != nil {
			e.recordChatGPTWebAccountInfoDiagnostic(ctx, "profile", "request", nil, nil, errRequest)
			profileResults <- profileResult{err: errRequest}
			return
		}
		payload, errRead := readChatGPTWebResponseBody(response, chatGPTWebAccountInfoMaxBodyBytes)
		if errRead != nil {
			e.recordChatGPTWebAccountInfoDiagnostic(ctx, "profile", "response_body", response, payload, errRead)
			profileResults <- profileResult{err: errRead}
			return
		}
		helps.RecordAPIResponseMetadata(ctx, e.configSnapshot(), response.StatusCode, chatGPTWebResponseLogHeaders(response.Header))
		helps.AppendAPIResponseChunk(ctx, e.configSnapshot(), chatGPTWebResponseLogBody(path, payload))
		if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
			errStatus := newChatGPTWebStatusError(response.StatusCode, path, payload, response.Header)
			e.recordChatGPTWebAccountInfoDiagnostic(ctx, "profile", "http_status", response, payload, errStatus)
			profileResults <- profileResult{err: errStatus}
			return
		}
		preferredAccountID := credential.AccountID
		if strings.TrimSpace(preferredAccountID) != preferredAccountID {
			preferredAccountID = ""
		}
		profile, errParse := chatgptwebauth.ParseAccountProfileForAccount(payload, preferredAccountID)
		if errParse != nil {
			e.recordChatGPTWebAccountInfoDiagnostic(ctx, "profile", "parse", response, payload, errParse)
		}
		profileResults <- profileResult{profile: profile, err: errParse}
	}()
	go func() {
		path := chatgptwebauth.ConversationInitPath
		headers := e.chatGPTWebHeaders(credential, path, map[string]string{
			"accept":             "application/json",
			"content-type":       "application/json",
			"chatgpt-account-id": accountID,
		})
		response, payload, errRequest := e.doChatGPTWebJSONWithHeadersAndMaxBody(ctx, quotaClient, credential, path, headers, map[string]any{
			"gizmo_id":                nil,
			"requested_default_model": nil,
			"conversation_id":         nil,
			"timezone_offset_min":     timezone.OffsetMinutes,
			"system_hints":            []string{"picture_v2"},
		}, chatGPTWebAccountInfoMaxBodyBytes)
		if errRequest != nil {
			e.recordChatGPTWebAccountInfoRawQuotaResponse(ctx, response, payload, nil, errRequest)
			stage := "request"
			if response != nil {
				if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
					stage = "http_status"
				} else {
					stage = "response_body"
				}
			}
			e.recordChatGPTWebAccountInfoDiagnostic(ctx, "quota", stage, response, payload, errRequest)
			quotaResults <- quotaResult{err: errRequest}
			return
		}
		if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
			errStatus := newChatGPTWebStatusError(response.StatusCode, path, payload, response.Header)
			e.recordChatGPTWebAccountInfoRawQuotaResponse(ctx, response, payload, nil, errStatus)
			quotaResults <- quotaResult{err: errStatus}
			return
		}
		quota, errParse := chatgptwebauth.ParseImageQuota(payload)
		var parsedQuota *chatgptwebauth.ImageQuota
		if errParse == nil {
			parsedQuota = &quota
		}
		e.recordChatGPTWebAccountInfoRawQuotaResponse(ctx, response, payload, parsedQuota, errParse)
		if errParse != nil {
			e.recordChatGPTWebAccountInfoDiagnostic(ctx, "quota", "parse", response, payload, errParse)
		}
		quotaResults <- quotaResult{quota: quota, err: errParse}
	}()

	var profileResultValue profileResult
	var quotaResultValue quotaResult
	for profileResults != nil || quotaResults != nil {
		select {
		case result := <-profileResults:
			profileResultValue = result
			profileResults = nil
		case result := <-quotaResults:
			quotaResultValue = result
			quotaResults = nil
		}
	}
	return profileResultValue.profile, quotaResultValue.quota, profileResultValue.err, quotaResultValue.err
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
