// Package codex provides authentication and token management for OpenAI's Codex API.
// It handles the OAuth2 flow, including generating authorization URLs, exchanging
// authorization codes for tokens, and refreshing expired tokens. The package also
// defines data structures for storing and managing Codex authentication credentials.
package codex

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

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
	log "github.com/sirupsen/logrus"
)

// OAuth configuration constants for OpenAI Codex
const (
	AuthURL             = "https://auth.openai.com/oauth/authorize"
	TokenURL            = "https://auth.openai.com/oauth/token"
	ClientID            = "app_EMoamEEZ73f0CkXaXp7hrann"
	RedirectURI         = "http://localhost:1455/auth/callback"
	codexRefreshTimeout = 30 * time.Second
)

// CodexAuth handles the OpenAI OAuth2 authentication flow.
// It manages the HTTP client and provides methods for generating authorization URLs,
// exchanging authorization codes for tokens, and refreshing access tokens.
type CodexAuth struct {
	httpClient       *http.Client
	softwareIdentity *SoftwareIdentity
	refreshJournal   RefreshJournal
	invalidProxy     bool
}

// NewCodexAuth creates a new CodexAuth service instance.
// It initializes an HTTP client with proxy settings from the provided configuration.
func NewCodexAuth(cfg *config.Config) *CodexAuth {
	return NewCodexAuthWithProxyURL(cfg, "")
}

// NewCodexAuthWithProxyURL creates a new CodexAuth service instance.
// proxyURL takes precedence over cfg.ProxyURL when non-empty.
func NewCodexAuthWithProxyURL(cfg *config.Config, proxyURL string) *CodexAuth {
	effectiveProxyURL := strings.TrimSpace(proxyURL)
	if effectiveProxyURL == "" && cfg != nil {
		effectiveProxyURL = strings.TrimSpace(cfg.ProxyURL)
	}
	transport, _, errProxy := proxyutil.BuildHTTPTransport(effectiveProxyURL)
	auth := &CodexAuth{httpClient: &http.Client{}, invalidProxy: errProxy != nil}
	if transport != nil {
		auth.httpClient.Transport = transport
	}
	if cfg != nil && strings.TrimSpace(cfg.AuthDir) != "" {
		auth.refreshJournal = &FileRefreshJournal{Dir: strings.TrimSpace(cfg.AuthDir)}
	}
	if cfg == nil || cfg.Codex.ResolvedEnforceSoftwareIdentity() {
		userAgent := ""
		if cfg != nil {
			userAgent = cfg.CodexHeaderDefaults.UserAgent
		}
		identity := ResolveSoftwareIdentity(userAgent)
		auth.softwareIdentity = &identity
	}
	return auth
}

// GenerateAuthURL creates the OAuth authorization URL with PKCE (Proof Key for Code Exchange).
// It constructs the URL with the necessary parameters, including the client ID,
// response type, redirect URI, scopes, and PKCE challenge.
func (o *CodexAuth) GenerateAuthURL(state string, pkceCodes *PKCECodes) (string, error) {
	if pkceCodes == nil {
		return "", fmt.Errorf("PKCE codes are required")
	}

	params := url.Values{
		"client_id":                  {ClientID},
		"response_type":              {"code"},
		"redirect_uri":               {RedirectURI},
		"scope":                      {"openid email profile offline_access"},
		"state":                      {state},
		"code_challenge":             {pkceCodes.CodeChallenge},
		"code_challenge_method":      {"S256"},
		"prompt":                     {"login"},
		"id_token_add_organizations": {"true"},
		"codex_cli_simplified_flow":  {"true"},
	}

	authURL := fmt.Sprintf("%s?%s", AuthURL, params.Encode())
	return authURL, nil
}

// ExchangeCodeForTokens exchanges an authorization code for access and refresh tokens.
// It performs an HTTP POST request to the OpenAI token endpoint with the provided
// authorization code and PKCE verifier.
func (o *CodexAuth) ExchangeCodeForTokens(ctx context.Context, code string, pkceCodes *PKCECodes) (*CodexAuthBundle, error) {
	return o.ExchangeCodeForTokensWithRedirect(ctx, code, RedirectURI, pkceCodes)
}

// ExchangeCodeForTokensWithRedirect exchanges an authorization code for tokens using
// a caller-provided redirect URI. This supports alternate auth flows such as device
// login while preserving the existing token parsing and storage behavior.
func (o *CodexAuth) ExchangeCodeForTokensWithRedirect(ctx context.Context, code, redirectURI string, pkceCodes *PKCECodes) (*CodexAuthBundle, error) {
	if pkceCodes == nil || strings.TrimSpace(pkceCodes.CodeVerifier) == "" || strings.TrimSpace(code) == "" {
		return nil, errors.New("authorization code and PKCE verifier are required for token exchange")
	}
	if strings.TrimSpace(redirectURI) == "" {
		return nil, fmt.Errorf("redirect URI is required for token exchange")
	}

	if o == nil || o.httpClient == nil || o.invalidProxy {
		return nil, errors.New("invalid Codex OAuth proxy configuration")
	}

	// Prepare token exchange request
	data := url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {ClientID},
		"code":          {code},
		"redirect_uri":  {strings.TrimSpace(redirectURI)},
		"code_verifier": {pkceCodes.CodeVerifier},
	}

	req, err := http.NewRequestWithContext(ctx, "POST", TokenURL, strings.NewReader(data.Encode()))
	if err != nil {
		return nil, fmt.Errorf("failed to create token request: %w", err)
	}

	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	o.applySoftwareIdentityHeaders(req)

	// Never forward the single-use code to a redirect destination or include
	// response bodies, redirect URLs or transport diagnostics in login errors.
	req.GetBody = nil
	client := *o.httpClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("token exchange request failed")
	}
	defer func() {
		if errClose := resp.Body.Close(); errClose != nil {
			log.Debug("failed to close Codex login response")
		}
	}()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("token exchange failed with status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxRefreshResponseBytes+1))
	if err != nil || len(body) > maxRefreshResponseBytes {
		return nil, errors.New("failed to read token response")
	}
	now := time.Now().UTC()
	tokens, valid := decodeOAuthTokenResponse(body, now)
	if !valid {
		return nil, errors.New("invalid token exchange response")
	}
	idExpiry, valid := oauthJWTExpiry(tokens.IDToken)
	if !valid || !idExpiry.IsZero() && !idExpiry.After(now) {
		return nil, errors.New("invalid token exchange response")
	}
	if expiry, errParse := time.Parse(time.RFC3339, tokens.Expire); errParse != nil || !expiry.After(now) {
		return nil, errors.New("invalid token exchange response")
	}
	bundle := &CodexAuthBundle{TokenData: *tokens, LastRefresh: tokens.LastRefresh}
	return bundle, nil
}

// RefreshTokens exchanges one grant or adopts the latest saved rotation.
// An owner finishes the exchange even if its initiating caller disconnects.
func (o *CodexAuth) RefreshTokens(ctx context.Context, refreshToken string) (*CodexTokenData, error) {
	refreshToken = strings.TrimSpace(refreshToken)
	if refreshToken == "" {
		return nil, errors.New("refresh token is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return o.refreshOnce(ctx, refreshToken)
}

const maxRefreshResponseBytes = 1 << 20

func (o *CodexAuth) exchangeRefreshGrant(ctx context.Context, grant string) (*CodexTokenData, error) {
	if o.httpClient == nil || o.invalidProxy {
		return nil, &RefreshPreSendError{Stage: "request-create"}
	}
	data := url.Values{
		"client_id":     {ClientID},
		"grant_type":    {"refresh_token"},
		"refresh_token": {grant},
		"scope":         {"openid profile email"},
	}
	req, errReq := http.NewRequestWithContext(ctx, http.MethodPost, TokenURL, strings.NewReader(data.Encode()))
	if errReq != nil {
		return nil, &RefreshPreSendError{Stage: "request-create"}
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	o.applySoftwareIdentityHeaders(req)
	resp, errDo := o.doRefreshRequest(req)
	if errDo != nil {
		return nil, errDo
	}
	defer func() { _ = resp.Body.Close() }()

	body, errRead := io.ReadAll(io.LimitReader(resp.Body, maxRefreshResponseBytes+1))
	if errRead != nil || len(body) > maxRefreshResponseBytes {
		return nil, &RefreshOutcomeUnknownError{Stage: "response-read"}
	}
	if resp.StatusCode != http.StatusOK {
		if code := rejectedRefreshResponse(resp.StatusCode, body); code != "" {
			return nil, &RefreshRejectedError{Code: code, HTTPStatus: resp.StatusCode}
		}
		return nil, &RefreshOutcomeUnknownError{Stage: "response-status"}
	}

	result, valid := decodeOAuthTokenResponse(body, time.Now().UTC())
	if !valid || result.RefreshToken == "" {
		return nil, &RefreshOutcomeUnknownError{Stage: "response-decode"}
	}
	// Seal a complete rotation even when the access deadline has passed.
	// Receipt validation prohibits adoption until a usable successor exists.
	return result, nil
}

func validRefreshTokenField(value string) bool {
	for i := 0; i < len(value); i++ {
		if value[i] <= 0x20 || value[i] >= 0x7f {
			return false
		}
	}
	return value != ""
}

// A status alone, a free-form error description, or a proxy page is not a
// qualified rejection. Never propagate text supplied by the token endpoint.
func rejectedRefreshResponse(status int, body []byte) string {
	if status != http.StatusBadRequest && status != http.StatusUnauthorized && status != http.StatusForbidden {
		return ""
	}
	var response struct {
		Code  string          `json:"code"`
		Error json.RawMessage `json:"error"`
	}
	if json.Unmarshal(body, &response) != nil {
		return ""
	}
	if code := refreshRejectionCode(response.Code); code != "" {
		return code
	}
	var code string
	if json.Unmarshal(response.Error, &code) == nil {
		return refreshRejectionCode(code)
	}
	var detail struct {
		Code string `json:"code"`
	}
	if json.Unmarshal(response.Error, &detail) == nil {
		return refreshRejectionCode(detail.Code)
	}
	return ""
}

func (o *CodexAuth) applySoftwareIdentityHeaders(req *http.Request) {
	if o == nil || o.softwareIdentity == nil || req == nil {
		return
	}
	req.Header.Set("User-Agent", o.softwareIdentity.UserAgent)
	req.Header.Set("Originator", o.softwareIdentity.Originator)
}

// SetSoftwareIdentityUserAgent overrides the software identity used for OAuth
// requests. Callers use this to keep credential-specific model and refresh
// requests on the same outbound identity.
func (o *CodexAuth) SetSoftwareIdentityUserAgent(userAgent string) {
	if o == nil || o.softwareIdentity == nil || !ValidSoftwareIdentityUserAgent(userAgent) {
		return
	}
	identity := ResolveSoftwareIdentity(userAgent)
	o.softwareIdentity = &identity
}

// CreateTokenStorage creates a new CodexTokenStorage from a CodexAuthBundle.
// It populates the storage struct with token data, user information, and timestamps.
func (o *CodexAuth) CreateTokenStorage(bundle *CodexAuthBundle) *CodexTokenStorage {
	storage := &CodexTokenStorage{
		IDToken:      bundle.TokenData.IDToken,
		AccessToken:  bundle.TokenData.AccessToken,
		RefreshToken: bundle.TokenData.RefreshToken,
		AccountID:    bundle.TokenData.AccountID,
		LastRefresh:  bundle.LastRefresh,
		Email:        bundle.TokenData.Email,
		Expire:       bundle.TokenData.Expire,
	}

	return storage
}

// RefreshTokensWithRetry retries only proven pre-send failures.
func (o *CodexAuth) RefreshTokensWithRetry(ctx context.Context, refreshToken string, maxRetries int) (*CodexTokenData, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for attempt := 1; ; attempt++ {
		if errContext := ctx.Err(); errContext != nil {
			return nil, errContext
		}
		data, errRefresh := o.RefreshTokens(ctx, refreshToken)
		if !IsRefreshPreSendError(errRefresh) || attempt >= maxRetries {
			return data, errRefresh
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(attempt) * time.Second):
		}
	}
}

// UpdateTokenStorage updates an existing CodexTokenStorage with new token data.
// This is typically called after a successful token refresh to persist the new credentials.
func (o *CodexAuth) UpdateTokenStorage(storage *CodexTokenStorage, tokenData *CodexTokenData) {
	tokenData.ApplyRefresh(storage)
}

// ApplyRefresh retains optional identity fields when omitted and updates
// injected metadata that would otherwise override rotated storage fields.
func (data *CodexTokenData) ApplyRefresh(storage *CodexTokenStorage) {
	if data == nil || storage == nil {
		return
	}
	storage.AccessToken = data.AccessToken
	storage.RefreshToken = data.RefreshToken
	storage.LastRefresh = data.LastRefresh
	if storage.LastRefresh == "" {
		storage.LastRefresh = time.Now().UTC().Format(time.RFC3339)
	}
	storage.Expire = data.Expire
	if data.IDToken != "" {
		storage.IDToken = data.IDToken
	}
	if data.AccountID != "" {
		storage.AccountID = data.AccountID
	}
	if data.Email != "" {
		storage.Email = data.Email
	}
	if len(storage.Metadata) != 0 {
		storage.Metadata = storage.MetadataSnapshot()
		for key, value := range map[string]string{
			"access_token": storage.AccessToken, "accessToken": storage.AccessToken,
			"refresh_token": storage.RefreshToken, "refreshToken": storage.RefreshToken,
			"id_token": storage.IDToken, "idToken": storage.IDToken,
			"account_id": storage.AccountID, "accountId": storage.AccountID,
			"email": storage.Email, "expired": storage.Expire, "last_refresh": storage.LastRefresh,
		} {
			if _, ok := storage.Metadata[key]; ok && value != "" {
				storage.Metadata[key] = value
			}
		}
	}
}

// CloseIdleConnections drains the login client's private transport, including
// connection attempts detached by net/http. Leave the default transport alone.
func (o *CodexAuth) CloseIdleConnections() {
	if o.httpClient.Transport != nil {
		o.httpClient.CloseIdleConnections()
	}
}
