package executor

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type chatGPTWebAccountFetch struct {
	profile         chatgptwebauth.AccountProfile
	quota           chatgptwebauth.ImageQuota
	profileErr      error
	quotaErr        error
	baselineCookies []chatgptwebauth.Cookie
	cookies         []chatgptwebauth.Cookie
	persona         chatgptwebauth.Persona
	current         *cliproxyauth.Auth
}

func (e *ChatGPTWebExecutor) fetchChatGPTWebAccountInfo(ctx context.Context, auth *cliproxyauth.Auth) (result chatGPTWebAccountFetch) {
	ctx = chatgptwebauth.WithTLSOptions(ctx, e.chatGPTWebTLSOptions(ctx))
	result.current = auth
	for refreshAttempt := 0; refreshAttempt < 2; refreshAttempt++ {
		resolved, errResolve := e.manager.ResolveProxyAuth(ctx, result.current)
		if errResolve != nil {
			result.profileErr = errResolve
			result.quotaErr = errResolve
			return
		}
		client, credential, errClient := e.newRuntimeClientWithTLSOptions(resolved, true, e.chatGPTWebTLSOptions(ctx))
		if errClient != nil {
			result.profileErr = errClient
			result.quotaErr = errClient
			return
		}
		result.baselineCookies = append(result.baselineCookies[:0], client.ExportCookies()...)
		quotaClient, errQuotaClient := chatgptwebauth.NewAccessTokenAcquisitionClient(
			client.Persona(),
			client.ProxyURL(),
			result.baselineCookies,
			e.accountInfoTimeout,
			client.TLSOptions(),
		)
		if errQuotaClient != nil {
			client.CloseIdleConnections()
			result.profileErr = errQuotaClient
			result.quotaErr = errQuotaClient
			return
		}
		if expiresAt, hasExpiry := resolved.AccessTokenExpirationTime(); hasExpiry {
			quotaClient.SetAccessTokenExpiry(credential.AccessToken, expiresAt, e.currentTime)
		}
		result.profile, result.quota, result.profileErr, result.quotaErr = e.fetchChatGPTWebAccountInfoPair(ctx, client, quotaClient, credential)
		if errContext := ctx.Err(); errContext != nil {
			client.CloseIdleConnections()
			quotaClient.CloseIdleConnections()
			result.profileErr = errContext
			result.quotaErr = errContext
			return
		}
		result.cookies = mergeChatGPTWebCookieDelta(result.baselineCookies, result.baselineCookies, client.ExportCookies())
		result.cookies = mergeChatGPTWebCookieDelta(result.cookies, result.baselineCookies, quotaClient.ExportCookies())
		result.persona = client.Persona()
		client.CloseIdleConnections()
		quotaClient.CloseIdleConnections()
		if refreshAttempt > 0 {
			if accountInfoUnauthorized(result.profileErr, result.quotaErr) &&
				!chatGPTWebAccountInfoManualLifecycleBypass(ctx) {
				code, _ := classifyChatGPTWebAccountInfoErrors(result.profileErr, result.quotaErr)
				if code == "unauthorized" {
					result.current, result.profileErr, result.quotaErr = e.markAccountInfoAuthenticationFailure(
						ctx,
						result.current,
						result.profileErr,
						result.quotaErr,
					)
				}
			}
			return
		}
		if !accountInfoUnauthorized(result.profileErr, result.quotaErr) ||
			chatGPTWebAccountInfoManualLifecycleBypass(ctx) {
			return
		}
		for _, failure := range []error{result.profileErr, result.quotaErr} {
			if lifecycle := chatGPTWebLifecycleError(failure); e.manager != nil && lifecycle != nil && lifecycle.Code == "token_revoked" {
				e.manager.RecoverChatGPTWebUnauthorizedInBackground(ctx, result.current, failure)
				return
			}
		}
		installed, errRefresh := e.refreshChatGPTWebAccountInfoCredential(ctx, result.current)
		if installed != nil {
			result.current = installed
		}
		if errRefresh != nil {
			if accountInfoUnauthorized(result.profileErr) {
				result.profileErr = errRefresh
			}
			if accountInfoUnauthorized(result.quotaErr) {
				result.quotaErr = errRefresh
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
