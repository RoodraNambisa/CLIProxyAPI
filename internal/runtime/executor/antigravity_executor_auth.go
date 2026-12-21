package executor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/misc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
)

// Refresh refreshes the authentication credentials using the refresh token.
func (e *AntigravityExecutor) Refresh(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	if auth == nil {
		return auth, nil
	}
	updated, errRefresh := e.refreshToken(ctx, auth.Clone())
	if errRefresh != nil {
		return nil, errRefresh
	}
	return updated, nil
}

// ShouldPrepareRequestAuth reports whether the credential is missing its real Antigravity project ID.
func (e *AntigravityExecutor) ShouldPrepareRequestAuth(auth *cliproxyauth.Auth) bool {
	return antigravityProjectIDFromAuth(auth) == ""
}

// PrepareRequestAuth discovers the project ID required by Antigravity request envelopes.
func (e *AntigravityExecutor) PrepareRequestAuth(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	if auth == nil || !e.ShouldPrepareRequestAuth(auth) {
		return nil, nil
	}
	updated := auth.Clone()
	accessToken, refreshedAuth, errToken := e.ensureAccessToken(ctx, updated)
	if errToken != nil {
		return nil, errToken
	}
	if refreshedAuth != nil {
		updated = refreshedAuth
	}
	if antigravityProjectIDFromAuth(updated) != "" {
		return updated, nil
	}
	projectID, errProject := e.fetchAntigravityProjectID(ctx, updated, accessToken)
	if errProject != nil {
		return nil, fmt.Errorf("discover antigravity project ID: %w", errProject)
	}
	if projectID == "" {
		return nil, missingAntigravityProjectIDError(nil)
	}
	if updated.Metadata == nil {
		updated.Metadata = make(map[string]any)
	}
	updated.Metadata["project_id"] = projectID
	return updated, nil
}

// CountTokens counts tokens for the given request using the Antigravity API.
func (e *AntigravityExecutor) CountTokens(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	baseModel := thinking.ParseSuffix(req.Model).ModelName

	from := opts.SourceFormat
	to := sdktranslator.FromString("antigravity")
	respCtx := context.WithValue(ctx, "alt", opts.Alt)
	originalPayloadSource := req.Payload
	if len(opts.OriginalRequest) > 0 {
		originalPayloadSource = opts.OriginalRequest
	}
	originalPayloadSource, errValidate := validateAntigravityRequestSignatures(from, originalPayloadSource)
	if errValidate != nil {
		return cliproxyexecutor.Response{}, errValidate
	}
	originalPayloadSource = prepareAntigravityWebSearchTranslationPayload(auth, baseModel, originalPayloadSource)
	originalPayloadSource, errNormalize := helps.NormalizeCodexMultiAgentRequest(ctx, opts.Headers, e.cfg, from, to, originalPayloadSource)
	if errNormalize != nil {
		return cliproxyexecutor.Response{}, errNormalize
	}
	req.Payload = originalPayloadSource
	token, updatedAuth, errToken := e.ensureAccessToken(ctx, auth)
	if errToken != nil {
		return cliproxyexecutor.Response{}, errToken
	}
	if updatedAuth != nil {
		auth = updatedAuth
	}
	if strings.TrimSpace(token) == "" {
		return cliproxyexecutor.Response{}, statusErr{code: http.StatusUnauthorized, msg: "missing access token"}
	}

	// Prepare payload once (doesn't depend on baseURL)
	payload := sdktranslator.Default().TranslateRequestWithOptions(from, to, baseModel, req.Payload, false, helps.TranslationOptions(req))

	payload, err := helps.ApplyRequestThinking(payload, req, opts, from.String(), to.String(), e.Identifier())
	if err != nil {
		return cliproxyexecutor.Response{}, err
	}

	payload = helps.DeleteJSONField(payload, "project")
	payload = helps.DeleteJSONField(payload, "model")
	payload = helps.DeleteJSONField(payload, "request.safetySettings")
	_, payloadRef, unregisterBodies := helps.RequestBodyRefs(ctx, opts, nil, payload)
	defer unregisterBodies()
	defer payloadRef.Release()
	payload = nil
	req.Payload = nil
	opts.OriginalRequest = nil

	baseURLs := antigravityBaseURLFallbackOrder(auth)
	if cliproxyexecutor.SingleAttempt(ctx) && len(baseURLs) > 1 {
		baseURLs = baseURLs[:1]
	}
	httpClient := newAntigravityHTTPClient(ctx, e.cfg, auth, 0)

	var authID, authLabel, authType, authValue string
	if auth != nil {
		authID = auth.ID
		authLabel = auth.Label
		authType, authValue = auth.AccountInfo()
	}

	var lastStatus int
	var lastBody []byte
	var lastErr error

	for idx, baseURL := range baseURLs {
		if !helps.RequestBodyReplayable(ctx, opts) {
			return cliproxyexecutor.Response{}, statusErr{code: http.StatusRequestTimeout, msg: "request body released before antigravity count fallback"}
		}
		base := strings.TrimSuffix(baseURL, "/")
		if base == "" {
			base = buildBaseURL(auth)
		}

		var requestURL strings.Builder
		requestURL.WriteString(base)
		requestURL.WriteString(antigravityCountTokensPath)
		if opts.Alt != "" {
			requestURL.WriteString("?$alt=")
			requestURL.WriteString(url.QueryEscape(opts.Alt))
		}

		attemptPayload := payloadRef.Bytes()
		bodyReader := cliproxyexecutor.NewReleasableReadCloser(attemptPayload, nil)
		httpReq, errReq := http.NewRequestWithContext(ctx, http.MethodPost, requestURL.String(), bodyReader)
		if errReq != nil {
			return cliproxyexecutor.Response{}, errReq
		}
		httpReq.ContentLength = int64(bodyReader.Len())
		httpReq.Close = true
		httpReq.Header.Set("Content-Type", "application/json")
		httpReq.Header.Set("Authorization", "Bearer "+token)
		httpReq.Header.Set("User-Agent", resolveUserAgent(auth))
		if host := resolveHost(base); host != "" {
			httpReq.Host = host
		}
		var attrs map[string]string
		if auth != nil {
			attrs = auth.Attributes
		}
		util.ApplyCustomHeadersFromAttrs(httpReq, attrs)

		helps.RecordAPIRequest(ctx, e.cfg, helps.UpstreamRequestLog{
			URL:       requestURL.String(),
			Method:    http.MethodPost,
			Headers:   httpReq.Header.Clone(),
			Body:      attemptPayload,
			Provider:  e.Identifier(),
			AuthID:    authID,
			AuthLabel: authLabel,
			AuthType:  authType,
			AuthValue: authValue,
		})

		httpResp, errDo := helps.DoUpstreamHTTPRequest(httpClient, httpReq)
		if errDo != nil {
			helps.RecordAPIResponseError(ctx, e.cfg, errDo)
			if errors.Is(errDo, context.Canceled) || errors.Is(errDo, context.DeadlineExceeded) {
				return cliproxyexecutor.Response{}, errDo
			}
			lastStatus = 0
			lastBody = nil
			lastErr = errDo
			if idx+1 < len(baseURLs) {
				log.Debugf("antigravity executor: request error on base url %s, retrying with fallback base url: %s", baseURL, baseURLs[idx+1])
				continue
			}
			return cliproxyexecutor.Response{}, errDo
		}

		helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
		bodyBytes, errRead := io.ReadAll(httpResp.Body)
		if errClose := httpResp.Body.Close(); errClose != nil {
			log.Errorf("antigravity executor: close response body error: %v", errClose)
		}
		if errRead != nil {
			helps.RecordAPIResponseError(ctx, e.cfg, errRead)
			return cliproxyexecutor.Response{}, errRead
		}
		helps.AppendAPIResponseChunk(ctx, e.cfg, bodyBytes)

		if httpResp.StatusCode >= http.StatusOK && httpResp.StatusCode < http.StatusMultipleChoices {
			count := gjson.GetBytes(bodyBytes, "totalTokens").Int()
			translated := sdktranslator.TranslateTokenCount(respCtx, to, from, count, bodyBytes)
			return cliproxyexecutor.Response{Payload: translated, Headers: httpResp.Header.Clone()}, nil
		}

		lastStatus = httpResp.StatusCode
		lastBody = append([]byte(nil), bodyBytes...)
		lastErr = nil
		if httpResp.StatusCode == http.StatusTooManyRequests && idx+1 < len(baseURLs) {
			log.Debugf("antigravity executor: rate limited on base url %s, retrying with fallback base url: %s", baseURL, baseURLs[idx+1])
			continue
		}
		sErr := statusErr{code: httpResp.StatusCode, msg: string(bodyBytes)}
		if httpResp.StatusCode == http.StatusTooManyRequests {
			if retryAfter, parseErr := helps.ParseRetryDelay(bodyBytes); parseErr == nil && retryAfter != nil {
				sErr.retryAfter = retryAfter
			}
		}
		return cliproxyexecutor.Response{}, sErr
	}

	switch {
	case lastStatus != 0:
		sErr := statusErr{code: lastStatus, msg: string(lastBody)}
		if lastStatus == http.StatusTooManyRequests {
			if retryAfter, parseErr := helps.ParseRetryDelay(lastBody); parseErr == nil && retryAfter != nil {
				sErr.retryAfter = retryAfter
			}
		}
		return cliproxyexecutor.Response{}, sErr
	case lastErr != nil:
		return cliproxyexecutor.Response{}, lastErr
	default:
		return cliproxyexecutor.Response{}, statusErr{code: http.StatusServiceUnavailable, msg: "antigravity executor: no base url available"}
	}
}

func (e *AntigravityExecutor) ensureAccessToken(ctx context.Context, auth *cliproxyauth.Auth) (string, *cliproxyauth.Auth, error) {
	if auth == nil {
		return "", nil, statusErr{code: http.StatusUnauthorized, msg: "missing auth"}
	}
	accessToken := metaStringValue(auth.Metadata, "access_token")
	expiry := tokenExpiry(auth.Metadata)
	if accessToken != "" && expiry.After(time.Now().Add(refreshSkew)) {
		e.maybeRefreshAntigravityCreditsHint(ctx, auth, accessToken)
		return accessToken, nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	updated, errRefresh := e.refreshToken(ctx, auth.Clone())
	if errRefresh != nil {
		return "", nil, errRefresh
	}
	accessToken = metaStringValue(updated.Metadata, "access_token")
	e.maybeRefreshAntigravityCreditsHint(ctx, updated, accessToken)
	return accessToken, updated, nil
}

func (e *AntigravityExecutor) maybeRefreshAntigravityCreditsHint(ctx context.Context, auth *cliproxyauth.Auth, accessToken string) {
	if e == nil || auth == nil || !antigravityCreditsRetryEnabled(e.cfg) {
		return
	}
	if ctx != nil && ctx.Err() != nil {
		return
	}
	authID := strings.TrimSpace(auth.ID)
	if authID == "" {
		return
	}
	accessToken = strings.TrimSpace(accessToken)
	if accessToken == "" {
		accessToken = metaStringValue(auth.Metadata, "access_token")
	}
	if accessToken == "" {
		return
	}

	state := antigravityCreditsRefreshState(authID)
	if state == nil {
		return
	}
	refreshCtx := e.lifecycleCtx
	if refreshCtx == nil {
		refreshCtx = context.Background()
	}
	if auth.RuntimeInstanceID() == "" && ctx != nil {
		refreshCtx = ctx
	} else if ctx != nil {
		if rt, ok := ctx.Value("cliproxy.roundtripper").(http.RoundTripper); ok && rt != nil {
			refreshCtx = context.WithValue(refreshCtx, "cliproxy.roundtripper", rt)
		}
	}
	refreshCtx, cancelRefresh := context.WithCancel(refreshCtx)
	credentialKey := cliproxyauth.AntigravityCreditsCredentialKey(auth)
	now := time.Now()
	state.mu.Lock()
	if state.credentialKey != credentialKey {
		invalidateAntigravityCreditsRefreshLocked(state)
		state.credentialKey = credentialKey
		state.lastAttempt = time.Time{}
	}
	if state.inFlight {
		state.mu.Unlock()
		cancelRefresh()
		return
	}
	if hint, ok := cliproxyauth.GetAntigravityCreditsHint(authID); ok && hint.MatchesAuth(auth) {
		if hint.IsFresh(now) || hint.BlocksRouting(now) {
			state.mu.Unlock()
			cancelRefresh()
			return
		}
	}
	if !state.lastAttempt.IsZero() && now.Sub(state.lastAttempt) < antigravityCreditsHintRefreshInterval {
		state.mu.Unlock()
		cancelRefresh()
		return
	}
	state.lastAttempt = now
	state.inFlight = true
	generation := state.generation
	state.inFlightGeneration = generation
	state.cancel = cancelRefresh
	state.mu.Unlock()

	refreshCtx, releaseRefresh, active := auth.BeginRuntimeExecution(refreshCtx)
	if !active {
		cancelRefresh()
		state.mu.Lock()
		if state.inFlightGeneration == generation {
			state.inFlight = false
			state.cancel = nil
		}
		state.mu.Unlock()
		return
	}
	authCopy := auth.Clone()

	go func() {
		defer cancelRefresh()
		hint, ok := e.fetchAntigravityCreditsHint(refreshCtx, authCopy, accessToken)
		refreshCanceled := refreshCtx.Err() != nil
		retiredAtRelease := releaseRefresh()
		state.mu.Lock()
		defer state.mu.Unlock()
		if state.inFlightGeneration == generation {
			state.inFlight = false
			state.cancel = nil
		}
		if !ok || refreshCanceled || retiredAtRelease || generation != state.generation || credentialKey != state.credentialKey {
			return
		}
		hint.CredentialKey = credentialKey
		cliproxyauth.SetAntigravityCreditsHint(authID, hint)
		if hint.Available {
			if value, okFailure := antigravityCreditsFailureByAuth.Load(authID); okFailure {
				if failure, okState := value.(antigravityCreditsFailureState); !okState || failure.CredentialKey == "" || failure.CredentialKey == credentialKey {
					antigravityCreditsFailureByAuth.Delete(authID)
				}
			}
		}
	}()
}

func (e *AntigravityExecutor) refreshToken(ctx context.Context, auth *cliproxyauth.Auth) (*cliproxyauth.Auth, error) {
	if auth == nil {
		return nil, statusErr{code: http.StatusUnauthorized, msg: "missing auth"}
	}
	refreshToken := metaStringValue(auth.Metadata, "refresh_token")
	if refreshToken == "" {
		return auth, statusErr{code: http.StatusUnauthorized, msg: "missing refresh token"}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if errCtx := ctx.Err(); errCtx != nil {
		return auth, errCtx
	}
	refreshToken = strings.TrimSpace(refreshToken)

	call := e.acquireAntigravityTokenRefresh(ctx, auth, refreshToken)
	select {
	case <-ctx.Done():
		select {
		case <-call.done:
		default:
			e.releaseAntigravityTokenRefreshWaiter(call, true)
			return auth, ctx.Err()
		}
	case <-call.done:
	}
	e.releaseAntigravityTokenRefreshWaiter(call, false)
	if call.err != nil {
		return auth, call.err
	}
	tokenResp := call.result
	if tokenResp == nil {
		return auth, fmt.Errorf("antigravity token refresh failed: invalid single-flight result")
	}

	if auth.Metadata == nil {
		auth.Metadata = make(map[string]any)
	}
	auth.Metadata["access_token"] = tokenResp.AccessToken
	if tokenResp.RefreshToken != "" {
		auth.Metadata["refresh_token"] = tokenResp.RefreshToken
	}
	auth.Metadata["expires_in"] = tokenResp.ExpiresIn
	now := time.Now()
	auth.Metadata["timestamp"] = now.UnixMilli()
	auth.Metadata["expired"] = now.Add(time.Duration(tokenResp.ExpiresIn) * time.Second).Format(time.RFC3339)
	auth.Metadata["type"] = antigravityAuthType
	if errProject := e.ensureAntigravityProjectID(ctx, auth, tokenResp.AccessToken); errProject != nil {
		log.Warnf("antigravity executor: ensure project id failed: %v", errProject)
	}
	return auth, nil
}

func (e *AntigravityExecutor) acquireAntigravityTokenRefresh(ctx context.Context, auth *cliproxyauth.Auth, refreshToken string) *antigravityTokenRefreshCall {
	key := e.antigravityTokenRefreshKey(ctx, auth, refreshToken)
	e.tokenRefreshMu.Lock()
	if e.tokenRefreshes == nil {
		e.tokenRefreshes = make(map[string]*antigravityTokenRefreshCall)
	}
	if call := e.tokenRefreshes[key]; call != nil {
		call.waiters++
		e.tokenRefreshMu.Unlock()
		return call
	}

	refreshBase := e.lifecycleCtx
	if refreshBase == nil {
		refreshBase = context.Background()
	}
	if ctx != nil {
		if roundTripper, ok := ctx.Value("cliproxy.roundtripper").(http.RoundTripper); ok && roundTripper != nil {
			refreshBase = context.WithValue(refreshBase, "cliproxy.roundtripper", roundTripper)
		}
	}
	refreshCtx, cancelRefresh := context.WithTimeout(refreshBase, antigravityCredentialRefreshTimeout)
	call := &antigravityTokenRefreshCall{
		key:     key,
		done:    make(chan struct{}),
		cancel:  cancelRefresh,
		waiters: 1,
	}
	e.tokenRefreshes[key] = call
	e.tokenRefreshMu.Unlock()

	authCopy := auth.Clone()
	go func() {
		result, errRefresh := e.refreshTokenSingleFlight(refreshCtx, authCopy, refreshToken)
		e.tokenRefreshMu.Lock()
		call.result = result
		call.err = errRefresh
		call.completed = true
		if e.tokenRefreshes[key] == call {
			delete(e.tokenRefreshes, key)
		}
		close(call.done)
		e.tokenRefreshMu.Unlock()
		cancelRefresh()
	}()
	return call
}

func (e *AntigravityExecutor) releaseAntigravityTokenRefreshWaiter(call *antigravityTokenRefreshCall, canceled bool) {
	if e == nil || call == nil {
		return
	}
	e.tokenRefreshMu.Lock()
	if call.waiters > 0 {
		call.waiters--
	}
	if canceled && call.waiters == 0 && !call.completed && call.cancel != nil {
		if e.tokenRefreshes[call.key] == call {
			delete(e.tokenRefreshes, call.key)
		}
		call.cancel()
	}
	e.tokenRefreshMu.Unlock()
}

func (e *AntigravityExecutor) antigravityTokenRefreshKey(ctx context.Context, auth *cliproxyauth.Auth, refreshToken string) string {
	authID := ""
	instanceID := ""
	proxyURL := ""
	if auth != nil {
		authID = strings.TrimSpace(auth.ID)
		instanceID = strings.TrimSpace(auth.RuntimeInstanceID())
		proxyURL = auth.EffectiveProxyURL()
	}
	globalProxyURL := ""
	if e != nil && e.cfg != nil {
		globalProxyURL = strings.TrimSpace(e.cfg.ProxyURL)
	}
	roundTripperKey := ""
	if ctx != nil {
		if roundTripper, ok := ctx.Value("cliproxy.roundtripper").(http.RoundTripper); ok && roundTripper != nil {
			value := reflect.ValueOf(roundTripper)
			if value.Kind() == reflect.Pointer && !value.IsNil() {
				roundTripperKey = fmt.Sprintf("%T:%x", roundTripper, value.Pointer())
			} else {
				roundTripperKey = uuid.NewString()
			}
		}
	}
	tokenHash := sha256.Sum256([]byte(refreshToken))
	return strings.Join([]string{authID, instanceID, proxyURL, auth.EffectiveProxyBindingID(), globalProxyURL, roundTripperKey, fmt.Sprintf("%x", tokenHash)}, "|")
}

func (e *AntigravityExecutor) refreshTokenSingleFlight(ctx context.Context, auth *cliproxyauth.Auth, refreshToken string) (*antigravityTokenRefreshData, error) {

	form := url.Values{}
	form.Set("client_id", antigravityClientID)
	form.Set("client_secret", antigravityClientSecret)
	form.Set("grant_type", "refresh_token")
	form.Set("refresh_token", refreshToken)

	httpReq, errReq := http.NewRequestWithContext(ctx, http.MethodPost, "https://oauth2.googleapis.com/token", strings.NewReader(form.Encode()))
	if errReq != nil {
		return nil, errReq
	}
	httpReq.Header.Set("Host", "oauth2.googleapis.com")
	httpReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	// Real Antigravity uses Go's default User-Agent for OAuth token refresh
	httpReq.Header.Set("User-Agent", "Go-http-client/2.0")

	httpClient := newAntigravityHTTPClient(ctx, e.cfg, auth, 0)
	httpResp, errDo := helps.DoUpstreamHTTPRequest(httpClient, httpReq)
	if errDo != nil {
		return nil, errDo
	}
	defer func() {
		if errClose := httpResp.Body.Close(); errClose != nil {
			log.Errorf("antigravity executor: close response body error: %v", errClose)
		}
	}()

	bodyBytes, errRead := io.ReadAll(httpResp.Body)
	if errRead != nil {
		return nil, errRead
	}

	if httpResp.StatusCode < http.StatusOK || httpResp.StatusCode >= http.StatusMultipleChoices {
		sErr := statusErr{code: httpResp.StatusCode, msg: string(bodyBytes), retryAfter: antigravityRetryAfter(httpResp.Header, bodyBytes, time.Now())}
		return nil, sErr
	}

	var tokenResp antigravityTokenRefreshData
	if errUnmarshal := json.Unmarshal(bodyBytes, &tokenResp); errUnmarshal != nil {
		return nil, errUnmarshal
	}
	return &tokenResp, nil
}

func antigravityRetryAfter(headers http.Header, body []byte, now time.Time) *time.Duration {
	if headers != nil {
		value := strings.TrimSpace(headers.Get("Retry-After"))
		if seconds, errSeconds := strconv.ParseUint(value, 10, 64); errSeconds == nil {
			const maxSeconds = uint64((1<<63 - 1) / int64(time.Second))
			if seconds <= maxSeconds {
				duration := time.Duration(seconds) * time.Second
				return &duration
			}
		}
		if retryAt, errTime := http.ParseTime(value); errTime == nil {
			duration := retryAt.Sub(now)
			if duration < 0 {
				duration = 0
			}
			return &duration
		}
	}
	if retryAfter, errDelay := helps.ParseRetryDelay(body); errDelay == nil {
		return retryAfter
	}
	return nil
}

func (e *AntigravityExecutor) ensureAntigravityProjectID(ctx context.Context, auth *cliproxyauth.Auth, accessToken string) error {
	if auth == nil {
		return nil
	}
	if antigravityProjectIDFromAuth(auth) != "" {
		return nil
	}
	projectID, errFetch := e.fetchAntigravityProjectID(ctx, auth, accessToken)
	if errFetch != nil {
		return errFetch
	}
	if projectID == "" {
		return nil
	}
	if auth.Metadata == nil {
		auth.Metadata = make(map[string]any)
	}
	auth.Metadata["project_id"] = projectID

	return nil
}

func (e *AntigravityExecutor) fetchAntigravityProjectID(ctx context.Context, auth *cliproxyauth.Auth, accessToken string) (string, error) {
	accessToken = strings.TrimSpace(accessToken)
	if accessToken == "" && auth != nil {
		accessToken = metaStringValue(auth.Metadata, "access_token")
	}
	if accessToken == "" {
		return "", nil
	}
	httpClient := newAntigravityHTTPClient(ctx, e.cfg, auth, 0)
	projectID, errFetch := sdkAuth.FetchAntigravityProjectID(ctx, accessToken, httpClient)
	if errFetch != nil {
		return "", errFetch
	}
	return strings.TrimSpace(projectID), nil
}

func (e *AntigravityExecutor) projectIDForRequest(auth *cliproxyauth.Auth) (string, error) {
	if projectID := antigravityProjectIDFromAuth(auth); projectID != "" {
		return projectID, nil
	}
	return "", missingAntigravityProjectIDError(nil)
}

func antigravityProjectIDFromAuth(auth *cliproxyauth.Auth) string {
	if auth == nil || auth.Metadata == nil {
		return ""
	}
	projectID, _ := auth.Metadata["project_id"].(string)
	return strings.TrimSpace(projectID)
}

func missingAntigravityProjectIDError(cause error) statusErr {
	message := "antigravity auth missing project_id"
	if cause != nil {
		message = fmt.Sprintf("%s: %v", message, cause)
	}
	return statusErr{code: http.StatusBadRequest, msg: message}
}

func (e *AntigravityExecutor) fetchAntigravityCreditsHint(ctx context.Context, auth *cliproxyauth.Auth, accessToken string) (cliproxyauth.AntigravityCreditsHint, bool) {
	if auth == nil || strings.TrimSpace(auth.ID) == "" {
		return cliproxyauth.AntigravityCreditsHint{}, false
	}
	accessToken = strings.TrimSpace(accessToken)
	if accessToken == "" {
		accessToken = metaStringValue(auth.Metadata, "access_token")
	}
	if accessToken == "" {
		return cliproxyauth.AntigravityCreditsHint{}, false
	}

	body := []byte(`{"metadata":{"ideType":"ANTIGRAVITY"}}`)
	endpoint := antigravityBaseURLProd + "/v1internal:loadCodeAssist"
	httpReq, errReq := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if errReq != nil {
		log.Debugf("antigravity executor: create loadCodeAssist request error: %v", errReq)
		return cliproxyauth.AntigravityCreditsHint{}, false
	}
	httpReq.Header.Set("Authorization", "Bearer "+accessToken)
	httpReq.Header.Set("Accept", "*/*")
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("User-Agent", misc.AntigravityLoadCodeAssistUserAgent(resolveUserAgent(auth)))

	httpClient := newAntigravityHTTPClient(ctx, e.cfg, auth, 0)
	httpResp, errDo := helps.DoUpstreamHTTPRequest(httpClient, httpReq)
	if errDo != nil {
		log.Debugf("antigravity executor: loadCodeAssist request error: %v", errDo)
		return cliproxyauth.AntigravityCreditsHint{}, false
	}
	defer func() {
		if errClose := httpResp.Body.Close(); errClose != nil {
			log.Errorf("antigravity executor: close loadCodeAssist response body error: %v", errClose)
		}
	}()

	bodyBytes, errRead := io.ReadAll(httpResp.Body)
	if errRead != nil || httpResp.StatusCode < http.StatusOK || httpResp.StatusCode >= http.StatusMultipleChoices {
		log.Debugf("antigravity executor: loadCodeAssist returned status %d, err=%v", httpResp.StatusCode, errRead)
		return cliproxyauth.AntigravityCreditsHint{}, false
	}

	if !gjson.ValidBytes(bodyBytes) || !gjson.GetBytes(bodyBytes, "paidTier").IsObject() {
		return cliproxyauth.AntigravityCreditsHint{}, false
	}
	paidTierID := strings.TrimSpace(gjson.GetBytes(bodyBytes, "paidTier.id").String())
	credits := gjson.GetBytes(bodyBytes, "paidTier.availableCredits")
	if !credits.IsArray() {
		return cliproxyauth.AntigravityCreditsHint{}, false
	}
	foundTarget := false
	for _, credit := range credits.Array() {
		if !strings.EqualFold(credit.Get("creditType").String(), "GOOGLE_ONE_AI") {
			continue
		}
		foundTarget = true
		creditAmount, errCredit := strconv.ParseFloat(strings.TrimSpace(credit.Get("creditAmount").String()), 64)
		if errCredit != nil || math.IsNaN(creditAmount) || math.IsInf(creditAmount, 0) {
			return cliproxyauth.AntigravityCreditsHint{}, false
		}
		minimumAmount, errMinimum := strconv.ParseFloat(strings.TrimSpace(credit.Get("minimumCreditAmountForUsage").String()), 64)
		if errMinimum != nil || math.IsNaN(minimumAmount) || math.IsInf(minimumAmount, 0) {
			return cliproxyauth.AntigravityCreditsHint{}, false
		}
		available := creditAmount >= minimumAmount
		return cliproxyauth.AntigravityCreditsHint{
			Known:           true,
			Available:       available,
			CreditAmount:    creditAmount,
			MinCreditAmount: minimumAmount,
			PaidTierID:      paidTierID,
			UpdatedAt:       time.Now(),
		}, true
	}
	if foundTarget {
		return cliproxyauth.AntigravityCreditsHint{}, false
	}
	return cliproxyauth.AntigravityCreditsHint{
		Known:      true,
		Available:  false,
		PaidTierID: paidTierID,
		UpdatedAt:  time.Now(),
	}, true
}
