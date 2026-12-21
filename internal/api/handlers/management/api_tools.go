package management

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxypool"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
	log "github.com/sirupsen/logrus"
)

const defaultAPICallTimeout = 60 * time.Second

const (
	antigravityOAuthClientID     = "1071006060591-tmhssin2h21lcre235vtolojh4g403ep.apps.googleusercontent.com"
	antigravityOAuthClientSecret = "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"
)

const antigravityOAuthTokenURL = "https://oauth2.googleapis.com/token"

type apiCallRequest struct {
	ProviderHeaders bool              `json:"provider_headers"`
	AuthIndexSnake  *string           `json:"auth_index"`
	AuthIndexCamel  *string           `json:"authIndex"`
	AuthIndexPascal *string           `json:"AuthIndex"`
	Method          string            `json:"method"`
	URL             string            `json:"url"`
	Header          map[string]string `json:"header"`
	Data            string            `json:"data"`
}

type apiCallResponse struct {
	StatusCode int                 `json:"status_code"`
	Header     map[string][]string `json:"header"`
	Body       string              `json:"body"`
}

// APICall makes a generic HTTP request on behalf of the management API caller.
// It is protected by the management middleware.
//
// Endpoint:
//
//	POST /v0/management/api-call
//
// Authentication:
//
//	Same as other management APIs (requires a management key and remote-management rules).
//	You can provide the key via:
//	- Authorization: Bearer <key>
//	- X-Management-Key: <key>
//
// Request JSON:
//   - auth_index / authIndex / AuthIndex (optional):
//     The credential "auth_index" from GET /v0/management/auth-files (or other endpoints returning it).
//     If omitted or not found, credential-specific proxy/token substitution is skipped.
//   - method (required): HTTP method, e.g. GET, POST, PUT, PATCH, DELETE.
//   - url (required): Absolute URL including scheme and host, e.g. "https://api.example.com/v1/ping".
//   - header (optional): Request headers map.
//     Supports magic variable "$TOKEN$" which is replaced using the selected credential:
//     1) attributes.api_key
//     2) metadata.access_token
//     3) metadata.token / metadata.id_token / metadata.cookie
//     Example: {"Authorization":"Bearer $TOKEN$"}.
//     Note: if you need to override the HTTP Host header, set header["Host"].
//   - data (optional): Raw request body as string (useful for POST/PUT/PATCH).
//
// Proxy selection (highest priority first):
//  1. Selected credential proxy_url
//  2. Global config proxy-url
//  3. Direct connect (environment proxies are not used)
//
// Response JSON (returned with HTTP 200 when the APICall itself succeeds):
//   - status_code: Upstream HTTP status code.
//   - header: Upstream response headers.
//   - body: Upstream response body as string.
//
// Example:
//
//	curl -sS -X POST "http://127.0.0.1:8317/v0/management/api-call" \
//	  -H "Authorization: Bearer <MANAGEMENT_KEY>" \
//	  -H "Content-Type: application/json" \
//	  -d '{"auth_index":"<AUTH_INDEX>","method":"GET","url":"https://api.example.com/v1/ping","header":{"Authorization":"Bearer $TOKEN$"}}'
//
//	curl -sS -X POST "http://127.0.0.1:8317/v0/management/api-call" \
//	  -H "Authorization: Bearer 831227" \
//	  -H "Content-Type: application/json" \
//	  -d '{"auth_index":"<AUTH_INDEX>","method":"POST","url":"https://api.example.com/v1/fetchAvailableModels","header":{"Authorization":"Bearer $TOKEN$","Content-Type":"application/json","User-Agent":"cliproxyapi"},"data":"{}"}'
func (h *Handler) APICall(c *gin.Context) {
	d := h.diagnostics()
	var body apiCallRequest
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}

	d.executeAPICall(c, body, nil)
}

func (d *credentialDiagnostics) executeAPICall(c *gin.Context, body apiCallRequest, draft *coreauth.Auth) {
	if !d.check(c) {
		return
	}
	method := strings.ToUpper(strings.TrimSpace(body.Method))
	if method == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "missing method"})
		return
	}

	urlStr := strings.TrimSpace(body.URL)
	if urlStr == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "missing url"})
		return
	}
	parsedURL, errParseURL := url.Parse(urlStr)
	if errParseURL != nil || parsedURL.Scheme == "" || parsedURL.Host == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid url"})
		return
	}

	auth, catalogTransport, ok := d.resolveAPICallRoute(c, body, draft)
	if !ok {
		return
	}
	if catalogTransport != nil {
		defer catalogTransport.CloseIdleConnections()
	}
	var requestBody io.Reader
	if body.Data != "" {
		requestBody = strings.NewReader(body.Data)
	}

	req, errNewRequest := http.NewRequestWithContext(c.Request.Context(), method, urlStr, requestBody)
	if errNewRequest != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "failed to build request"})
		return
	}

	headers, ok := d.applyAPICallHeaders(c, req, body.Header, auth, draft)
	if !ok {
		return
	}
	if !d.check(c) {
		return
	}
	requestConfig := d.config
	if body.ProviderHeaders {
		host := strings.ToLower(parsedURL.Hostname())
		if auth == nil || auth.Provider != "xai" || parsedURL.Scheme != "https" ||
			(host != "cli-chat-proxy.grok.com" && host != "api.x.ai" && !strings.HasSuffix(host, ".api.x.ai")) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "provider headers require a Grok credential and an official xAI API address"})
			return
		}
		helps.ApplyXAIResourceHeaders(req, auth, requestConfig)
	}

	httpClient := &http.Client{
		Timeout: defaultAPICallTimeout,
	}
	if auth != nil && auth.Provider == "copilot" && len(headers.templates) > 0 {
		base, _ := auth.Metadata["base_url"].(string)
		if !copilot.TrustedAPI(base) || parsedURL.User != nil || parsedURL.Scheme+"://"+parsedURL.Host != strings.TrimSuffix(base, "/") || headers.hostOverride != "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "Copilot requires its own API origin"})
			return
		}
		httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	}
	if catalogTransport != nil {
		httpClient.Transport = catalogTransport
	} else {
		httpClient.Transport = apiCallTransportFor(d.config, auth)
		defer httpClient.CloseIdleConnections()
	}
	// Only a credential-owned read can be repeated with refreshed headers.
	if body.ProviderHeaders && method == http.MethodGet && body.Data == "" && headers.credentialHeader != "" && req.Header.Get("Authorization") == headers.credentialHeader {
		d.queryGrokResource(c, req, auth, httpClient, headers.templates, requestConfig)
		return
	}
	d.sendAPICall(c, req, auth, httpClient)
}

func (d *credentialDiagnostics) resolveAPICallRoute(c *gin.Context, body apiCallRequest, draft *coreauth.Auth) (*coreauth.Auth, *http.Transport, bool) {
	auth := draft
	if auth == nil {
		auth = d.authByIndex(firstNonEmptyString(body.AuthIndexSnake, body.AuthIndexCamel, body.AuthIndexPascal))
		d.selectAuth(auth)
	}
	if auth != nil {
		if coreauth.ChatGPTWebAuthRetainedForDependents(auth) {
			c.JSON(http.StatusConflict, gin.H{"error": "credential is retained for Web dependents"})
			return nil, nil, false
		}
		retiredFile, errCheck := d.authBackedByRetiredGeminiCLIFile(auth)
		if errCheck != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "unable to verify auth file"})
			return nil, nil, false
		}
		if coreauth.IsRetiredGeminiCLIAuth(auth) || retiredFile {
			coreauth.WarnRetiredGeminiCLIAuthIgnored()
			c.JSON(http.StatusGone, gin.H{"error": errGeminiCLIAuthGone.Error()})
			return nil, nil, false
		}
	}
	var catalogTransport *http.Transport
	var errProxy error
	if draft != nil {
		catalogTransport, errProxy = d.providerCatalogTransport(c.Request.Context(), draft)
	} else if manager := d.manager; auth != nil && manager != nil {
		auth, errProxy = manager.ResolveProxyAuth(c.Request.Context(), auth)
	}
	if !d.check(c) {
		if catalogTransport != nil {
			catalogTransport.CloseIdleConnections()
		}
		return nil, nil, false
	}
	if errProxy != nil {
		if writeManagementProxyError(c, errProxy) {
			return nil, nil, false
		}
		if errors.Is(errProxy, context.Canceled) || errors.Is(errProxy, context.DeadlineExceeded) {
			c.JSON(http.StatusRequestTimeout, gin.H{"error": "proxy_resolution_canceled"})
			return nil, nil, false
		}
		log.WithError(errProxy).Debug("management APICall proxy resolution failed")
		c.JSON(http.StatusBadGateway, gin.H{"error": "proxy_resolution_failed"})
		return nil, nil, false
	}

	return auth, catalogTransport, true
}

type apiCallHeaders struct {
	hostOverride     string
	templates        map[string]string
	credentialHeader string
}

// Interpolate only into the outgoing request. A caller can reuse the template
// with another credential, including when the first attempt fails.
func (d *credentialDiagnostics) applyAPICallHeaders(c *gin.Context, req *http.Request, original map[string]string, auth, draft *coreauth.Auth) (apiCallHeaders, bool) {
	var headers apiCallHeaders
	var token string
	for key, value := range original {
		if strings.Contains(value, "$TOKEN$") {
			if headers.templates == nil {
				var err error
				if draft != nil {
					token = tokenValueForAuth(draft)
				} else {
					token, err = d.resolveTokenForAuth(c.Request.Context(), auth)
				}
				if !d.check(c) {
					return apiCallHeaders{}, false
				}
				if credentialSelectionChanged(err) {
					d.writeConflict(c)
					return apiCallHeaders{}, false
				}
				if auth != nil && token == "" {
					if err == nil {
						c.JSON(http.StatusBadRequest, gin.H{"error": "auth token not found"})
					} else if !writeManagementProxyError(c, err) {
						c.JSON(http.StatusBadRequest, gin.H{"error": "auth token refresh failed"})
					}
					return apiCallHeaders{}, false
				}
				headers.templates = make(map[string]string)
			}
			headers.templates[key] = value
			if token != "" {
				value = strings.ReplaceAll(value, "$TOKEN$", token)
			}
			if strings.EqualFold(key, "Authorization") && token != "" && value == "Bearer "+token {
				headers.credentialHeader = value
			}
		}
		if strings.EqualFold(key, "host") {
			headers.hostOverride = strings.TrimSpace(value)
			continue
		}
		req.Header.Set(key, value)
	}
	if headers.hostOverride != "" {
		req.Host = headers.hostOverride
	}
	return headers, true
}

func (d *credentialDiagnostics) queryGrokResource(c *gin.Context, req *http.Request, auth *coreauth.Auth, httpClient *http.Client, tokenHeaders map[string]string, requestConfig *config.Config) {
	ctx := c.Request.Context()
	resp, data, current, errQuery := d.readXAIResourceQuery(ctx, auth, 0, func(current *coreauth.Auth) (*http.Response, error) {
		query := req.Clone(ctx)
		for key, template := range tokenHeaders {
			query.Header.Set(key, strings.ReplaceAll(template, "$TOKEN$", tokenValueForAuth(current)))
		}
		helps.ApplyXAIResourceHeaders(query, current, requestConfig)
		if current == auth {
			return httpClient.Do(query)
		}
		client := *httpClient
		client.Transport = apiCallTransportFor(d.config, current)
		defer client.CloseIdleConnections()
		return client.Do(query)
	})
	if !d.check(c) {
		return
	}
	if errQuery != nil {
		errQuery = d.reportManagementProxyFailure(ctx, current, errQuery)
		if writeManagementProxyError(c, errQuery) {
			return
		}
		if resp != nil && ctx.Err() == nil && (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) {
			c.JSON(http.StatusOK, apiCallResponse{StatusCode: resp.StatusCode, Header: resp.Header, Body: string(data)})
			return
		}
		c.JSON(http.StatusBadGateway, gin.H{"error": "Grok query failed; check the credential or sign in again"})
		return
	}
	c.JSON(http.StatusOK, apiCallResponse{StatusCode: resp.StatusCode, Header: resp.Header, Body: string(data)})

}

func (d *credentialDiagnostics) sendAPICall(c *gin.Context, req *http.Request, auth *coreauth.Auth, httpClient *http.Client) {
	resp, errDo := httpClient.Do(req)
	if errDo != nil {
		if !d.check(c) {
			return
		}
		errDo = d.reportManagementProxyFailure(c.Request.Context(), auth, errDo)
		log.WithError(errDo).Debug("management APICall request failed")
		if writeManagementProxyError(c, errDo) {
			return
		}
		c.JSON(http.StatusBadGateway, gin.H{"error": "request failed"})
		return
	}
	defer func() {
		if errClose := resp.Body.Close(); errClose != nil {
			log.Errorf("response body close error: %v", errClose)
		}
	}()

	respBody, errReadAll := io.ReadAll(resp.Body)
	if !d.check(c) {
		return
	}
	if errReadAll != nil {
		errReadAll = d.reportManagementProxyFailure(c.Request.Context(), auth, errReadAll)
		if writeManagementProxyError(c, errReadAll) {
			return
		}
		c.JSON(http.StatusBadGateway, gin.H{"error": "failed to read response"})
		return
	}

	c.JSON(http.StatusOK, apiCallResponse{
		StatusCode: resp.StatusCode,
		Header:     resp.Header,
		Body:       string(respBody),
	})
}

func firstNonEmptyString(values ...*string) string {
	for _, v := range values {
		if v == nil {
			continue
		}
		if out := strings.TrimSpace(*v); out != "" {
			return out
		}
	}
	return ""
}

func tokenValueForAuth(auth *coreauth.Auth) string {
	if auth == nil {
		return ""
	}
	if auth.Attributes != nil {
		if v := strings.TrimSpace(auth.Attributes["api_key"]); v != "" {
			return v
		}
	}
	if v := tokenValueFromMetadata(auth.Metadata); v != "" {
		return v
	}
	return ""
}

func (d *credentialDiagnostics) resolveTokenForAuth(ctx context.Context, auth *coreauth.Auth) (string, error) {
	if auth == nil {
		return "", nil
	}

	if strings.EqualFold(strings.TrimSpace(auth.Provider), "antigravity") {
		token, errToken := d.refreshAntigravityOAuthAccessToken(ctx, auth, antigravityOAuthTokenURL)
		return token, errToken
	}

	return tokenValueForAuth(auth), nil
}

func (d *credentialDiagnostics) refreshAntigravityOAuthAccessToken(ctx context.Context, auth *coreauth.Auth, endpoint string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if auth == nil {
		return "", nil
	}

	metadata := auth.Metadata
	if len(metadata) == 0 {
		return "", fmt.Errorf("antigravity oauth metadata missing")
	}

	current := strings.TrimSpace(tokenValueFromMetadata(metadata))
	if current != "" && !antigravityTokenNeedsRefresh(metadata) {
		return current, nil
	}

	refreshToken := stringValue(metadata, "refresh_token")
	if refreshToken == "" {
		return "", fmt.Errorf("antigravity refresh token missing")
	}

	if !d.current() {
		return "", errDiagnosticChanged
	}
	tokenURL := strings.TrimSpace(endpoint)
	if tokenURL == "" {
		tokenURL = "https://oauth2.googleapis.com/token"
	}
	form := url.Values{}
	form.Set("client_id", antigravityOAuthClientID)
	form.Set("client_secret", antigravityOAuthClientSecret)
	form.Set("grant_type", "refresh_token")
	form.Set("refresh_token", refreshToken)

	req, errReq := http.NewRequestWithContext(ctx, http.MethodPost, tokenURL, strings.NewReader(form.Encode()))
	if errReq != nil {
		return "", errReq
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	httpClient := &http.Client{
		Timeout:   defaultAPICallTimeout,
		Transport: apiCallTransportFor(d.config, auth),
	}
	defer httpClient.CloseIdleConnections()
	resp, errDo := httpClient.Do(req)
	if errDo != nil {
		return "", d.reportManagementProxyFailure(ctx, auth, errDo)
	}
	defer func() {
		if errClose := resp.Body.Close(); errClose != nil {
			log.Errorf("response body close error: %v", errClose)
		}
	}()

	bodyBytes, errRead := io.ReadAll(resp.Body)
	if errRead != nil {
		return "", errRead
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return "", fmt.Errorf("antigravity oauth token refresh failed: status %d: %s", resp.StatusCode, strings.TrimSpace(string(bodyBytes)))
	}

	var tokenResp struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		ExpiresIn    int64  `json:"expires_in"`
		TokenType    string `json:"token_type"`
	}
	if errUnmarshal := json.Unmarshal(bodyBytes, &tokenResp); errUnmarshal != nil {
		return "", errUnmarshal
	}

	if strings.TrimSpace(tokenResp.AccessToken) == "" {
		return "", fmt.Errorf("antigravity oauth token refresh returned empty access_token")
	}

	if auth.Metadata == nil {
		auth.Metadata = make(map[string]any)
	}
	if !d.current() {
		return "", errDiagnosticChanged
	}
	expected := auth
	auth = expected.Clone()
	now := time.Now()
	auth.Metadata["access_token"] = strings.TrimSpace(tokenResp.AccessToken)
	if strings.TrimSpace(tokenResp.RefreshToken) != "" {
		auth.Metadata["refresh_token"] = strings.TrimSpace(tokenResp.RefreshToken)
	}
	if tokenResp.ExpiresIn > 0 {
		auth.Metadata["expires_in"] = tokenResp.ExpiresIn
		auth.Metadata["timestamp"] = now.UnixMilli()
		auth.Metadata["expired"] = now.Add(time.Duration(tokenResp.ExpiresIn) * time.Second).Format(time.RFC3339)
	}
	auth.Metadata["type"] = "antigravity"

	if manager := d.manager; manager != nil {
		auth.LastRefreshedAt = now
		auth.UpdatedAt = now
		_, installed, err := manager.UpdateRefreshedIfCurrent(d.writeContext(ctx), expected, auth)
		if credentialOwnerChanged(err) || !installed && err == nil {
			return "", errDiagnosticChanged
		}
		if err != nil {
			log.Errorf("failed to persist refreshed antigravity auth %s: %v", auth.ID, err)
		}
	}

	return strings.TrimSpace(tokenResp.AccessToken), nil
}

func antigravityTokenNeedsRefresh(metadata map[string]any) bool {
	// Refresh a bit early to avoid requests racing token expiry.
	const skew = 30 * time.Second

	if metadata == nil {
		return true
	}
	if expStr, ok := metadata["expired"].(string); ok {
		if ts, errParse := time.Parse(time.RFC3339, strings.TrimSpace(expStr)); errParse == nil {
			return !ts.After(time.Now().Add(skew))
		}
	}
	expiresIn := int64Value(metadata["expires_in"])
	timestampMs := int64Value(metadata["timestamp"])
	if expiresIn > 0 && timestampMs > 0 {
		exp := time.UnixMilli(timestampMs).Add(time.Duration(expiresIn) * time.Second)
		return !exp.After(time.Now().Add(skew))
	}
	return true
}

func int64Value(raw any) int64 {
	switch typed := raw.(type) {
	case int:
		return int64(typed)
	case int32:
		return int64(typed)
	case int64:
		return typed
	case uint:
		return int64(typed)
	case uint32:
		return int64(typed)
	case uint64:
		if typed > uint64(^uint64(0)>>1) {
			return 0
		}
		return int64(typed)
	case float32:
		return int64(typed)
	case float64:
		return int64(typed)
	case json.Number:
		if i, errParse := typed.Int64(); errParse == nil {
			return i
		}
	case string:
		if s := strings.TrimSpace(typed); s != "" {
			if i, errParse := json.Number(s).Int64(); errParse == nil {
				return i
			}
		}
	}
	return 0
}

func stringValue(metadata map[string]any, key string) string {
	if len(metadata) == 0 || key == "" {
		return ""
	}
	if v, ok := metadata[key].(string); ok {
		return strings.TrimSpace(v)
	}
	return ""
}

func tokenValueFromMetadata(metadata map[string]any) string {
	if len(metadata) == 0 {
		return ""
	}
	if v, ok := metadata["accessToken"].(string); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	if v, ok := metadata["access_token"].(string); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	if tokenRaw, ok := metadata["token"]; ok && tokenRaw != nil {
		switch typed := tokenRaw.(type) {
		case string:
			if v := strings.TrimSpace(typed); v != "" {
				return v
			}
		case map[string]any:
			if v, ok := typed["access_token"].(string); ok && strings.TrimSpace(v) != "" {
				return strings.TrimSpace(v)
			}
			if v, ok := typed["accessToken"].(string); ok && strings.TrimSpace(v) != "" {
				return strings.TrimSpace(v)
			}
		case map[string]string:
			if v := strings.TrimSpace(typed["access_token"]); v != "" {
				return v
			}
			if v := strings.TrimSpace(typed["accessToken"]); v != "" {
				return v
			}
		}
	}
	if v, ok := metadata["token"].(string); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	if v, ok := metadata["id_token"].(string); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	if v, ok := metadata["cookie"].(string); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return ""
}

func (d *credentialDiagnostics) authByIndex(authIndex string) *coreauth.Auth {
	authIndex = strings.TrimSpace(authIndex)
	manager := d.manager
	if authIndex == "" || manager == nil {
		return nil
	}
	auth, _ := manager.GetByAuthIndex(authIndex)
	return auth
}

func (h *Handler) apiCallTransport(auth *coreauth.Auth) http.RoundTripper {
	return apiCallTransportFor(h.currentConfig(), auth)
}

func apiCallTransportFor(cfg *config.Config, auth *coreauth.Auth) http.RoundTripper {
	var proxyCandidates []string
	if auth != nil {
		if proxyStr := auth.EffectiveProxyURL(); proxyStr != "" {
			proxyCandidates = append(proxyCandidates, proxyStr)
		}
		if cfg != nil {
			if proxyStr := strings.TrimSpace(proxyURLFromAPIKeyConfig(cfg, auth)); proxyStr != "" {
				proxyCandidates = append(proxyCandidates, proxyStr)
			}
		}
	}
	if cfg != nil {
		if proxyStr := strings.TrimSpace(cfg.ProxyURL); proxyStr != "" {
			proxyCandidates = append(proxyCandidates, proxyStr)
		}
	}

	for _, proxyStr := range proxyCandidates {
		if transport := buildProxyTransport(proxyStr); transport != nil {
			return transport
		}
	}

	transport, ok := http.DefaultTransport.(*http.Transport)
	if !ok || transport == nil {
		return &http.Transport{Proxy: nil}
	}
	clone := transport.Clone()
	clone.Proxy = nil
	return clone
}

func (h *Handler) reportManagementProxyFailure(ctx context.Context, auth *coreauth.Auth, err error) error {
	manager := h.coreAuthRuntimeManager()
	if manager == nil {
		return err
	}
	return manager.ReportProxyFailure(ctx, auth, err)
}

func writeManagementProxyError(c *gin.Context, err error) bool {
	if c == nil || err == nil {
		return false
	}
	type statusError interface{ StatusCode() int }
	var status statusError
	if !errors.As(err, &status) || status.StatusCode() != http.StatusServiceUnavailable {
		return false
	}
	type skipAuthResultError interface{ SkipAuthResult() bool }
	var skipAuthResult skipAuthResultError
	if !errors.As(err, &skipAuthResult) || !skipAuthResult.SkipAuthResult() {
		return false
	}
	type headerError interface{ Headers() http.Header }
	var responseHeaders headerError
	if errors.As(err, &responseHeaders) {
		if retryAfter := strings.TrimSpace(responseHeaders.Headers().Get("Retry-After")); retryAfter != "" {
			c.Writer.Header().Set("Retry-After", retryAfter)
		}
	}
	body := gin.H{"error": "proxy_unavailable"}
	var unavailable *proxypool.UnavailableError
	if errors.As(err, &unavailable) && unavailable.Pool != "" {
		body["proxy_pool"] = unavailable.Pool
	}
	c.JSON(http.StatusServiceUnavailable, body)
	return true
}

type apiKeyConfigEntry interface {
	GetAPIKey() string
	GetBaseURL() string
}

func resolveAPIKeyConfig[T apiKeyConfigEntry](entries []T, auth *coreauth.Auth) *T {
	if auth == nil || len(entries) == 0 {
		return nil
	}
	attrKey, attrBase := "", ""
	if auth.Attributes != nil {
		attrKey = strings.TrimSpace(auth.Attributes["api_key"])
		attrBase = strings.TrimSpace(auth.Attributes["base_url"])
	}
	for i := range entries {
		entry := &entries[i]
		cfgKey := strings.TrimSpace((*entry).GetAPIKey())
		cfgBase := strings.TrimSpace((*entry).GetBaseURL())
		if attrKey != "" && attrBase != "" {
			if strings.EqualFold(cfgKey, attrKey) && strings.EqualFold(cfgBase, attrBase) {
				return entry
			}
			continue
		}
		if attrKey != "" && strings.EqualFold(cfgKey, attrKey) {
			if cfgBase == "" || strings.EqualFold(cfgBase, attrBase) {
				return entry
			}
		}
		if attrKey == "" && attrBase != "" && strings.EqualFold(cfgBase, attrBase) {
			return entry
		}
	}
	if attrKey != "" {
		for i := range entries {
			entry := &entries[i]
			if strings.EqualFold(strings.TrimSpace((*entry).GetAPIKey()), attrKey) {
				return entry
			}
		}
	}
	return nil
}

func resolveAPIKeyConfigExact[T apiKeyConfigEntry](entries []T, auth *coreauth.Auth) *T {
	if auth == nil || len(entries) == 0 {
		return nil
	}
	attrKey, attrBase := "", ""
	if auth.Attributes != nil {
		attrKey = strings.TrimSpace(auth.Attributes["api_key"])
		attrBase = strings.TrimSpace(auth.Attributes["base_url"])
	}
	for i := range entries {
		entry := &entries[i]
		cfgKey := strings.TrimSpace((*entry).GetAPIKey())
		cfgBase := strings.TrimSpace((*entry).GetBaseURL())
		switch {
		case attrKey != "" && attrBase != "" && cfgKey == attrKey && cfgBase == attrBase:
			return entry
		case attrKey != "" && attrBase == "" && cfgKey == attrKey && cfgBase == "":
			return entry
		case attrKey == "" && attrBase != "" && cfgBase == attrBase:
			return entry
		}
	}
	return nil
}

func proxyURLFromAPIKeyConfig(cfg *config.Config, auth *coreauth.Auth) string {
	if cfg == nil || auth == nil {
		return ""
	}
	authKind, authAccount := auth.AccountInfo()
	if !strings.EqualFold(strings.TrimSpace(authKind), "api_key") {
		return ""
	}

	attrs := auth.Attributes
	compatName := ""
	providerKey := ""
	if len(attrs) > 0 {
		compatName = strings.TrimSpace(attrs["compat_name"])
		providerKey = strings.TrimSpace(attrs["provider_key"])
	}
	if compatName != "" || strings.EqualFold(strings.TrimSpace(auth.Provider), "openai-compatibility") {
		return resolveOpenAICompatAPIKeyProxyURL(cfg, auth, strings.TrimSpace(authAccount), providerKey, compatName)
	}

	switch strings.ToLower(strings.TrimSpace(auth.Provider)) {
	case "gemini":
		if entry := resolveAPIKeyConfig(cfg.GeminiKey, auth); entry != nil {
			return strings.TrimSpace(entry.ProxyURL)
		}
	case "gemini-interactions":
		if entry := resolveAPIKeyConfigExact(cfg.InteractionsKey, auth); entry != nil {
			return strings.TrimSpace(entry.ProxyURL)
		}
	case "claude":
		if entry := resolveAPIKeyConfig(cfg.ClaudeKey, auth); entry != nil {
			return strings.TrimSpace(entry.ProxyURL)
		}
	case "meta":
		if entry := resolveAPIKeyConfigExact(cfg.MetaKey, auth); entry != nil {
			return entry.ProxyURL
		}
	case "xai":
		if entry := resolveAPIKeyConfigExact(cfg.XAIKey, auth); entry != nil {
			return strings.TrimSpace(entry.ProxyURL)
		}
	case "codex":
		if entry := resolveAPIKeyConfig(cfg.CodexKey, auth); entry != nil {
			return strings.TrimSpace(entry.ProxyURL)
		}
	}
	return ""
}

func resolveOpenAICompatAPIKeyProxyURL(cfg *config.Config, auth *coreauth.Auth, apiKey, providerKey, compatName string) string {
	if cfg == nil || auth == nil {
		return ""
	}
	apiKey = strings.TrimSpace(apiKey)
	if apiKey == "" {
		return ""
	}
	candidates := make([]string, 0, 3)
	if v := strings.TrimSpace(compatName); v != "" {
		candidates = append(candidates, v)
	}
	if v := strings.TrimSpace(providerKey); v != "" {
		candidates = append(candidates, v)
	}
	if v := strings.TrimSpace(auth.Provider); v != "" {
		candidates = append(candidates, v)
	}

	for i := range cfg.OpenAICompatibility {
		compat := &cfg.OpenAICompatibility[i]
		if compat.Disabled {
			continue
		}
		for _, candidate := range candidates {
			if candidate != "" && strings.EqualFold(strings.TrimSpace(candidate), compat.Name) {
				for j := range compat.APIKeyEntries {
					entry := &compat.APIKeyEntries[j]
					if strings.EqualFold(strings.TrimSpace(entry.APIKey), apiKey) {
						return strings.TrimSpace(entry.ProxyURL)
					}
				}
				return ""
			}
		}
	}
	return ""
}

func buildProxyTransport(proxyStr string) *http.Transport {
	transport, _, errBuild := proxyutil.BuildHTTPTransport(proxyStr)
	if errBuild != nil {
		log.WithError(errBuild).Debug("build proxy transport failed")
		return nil
	}
	return transport
}
